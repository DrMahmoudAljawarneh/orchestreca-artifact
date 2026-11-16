from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from typing import List, Dict, Any, Optional
from .models import PolicyModel, AuditLogModel
from .evaluator import evaluator
from .conflict_analyzer import ConflictAnalyzer
from .transaction import TransactionContext
from . import temporal_state
from .metrics import metrics
from dashboard.router import broadcast_event
import asyncio
import logging
import os
import time

logger = logging.getLogger(__name__)

_audit_lock = asyncio.Lock()

# Feature ablations.  All default to 0 (full system) so normal operation and
# the regression suite are unaffected.
ABLATE_DURATION = os.getenv("ABLATE_DURATION", "0") == "1"
ABLATE_CONFLICT = os.getenv("ABLATE_CONFLICT", "0") == "1"
ABLATE_AUDIT = os.getenv("ABLATE_AUDIT", "0") == "1"

class PolicyEngineCore:
    _cached_policies: Optional[List[PolicyModel]] = None

    def __init__(self, db: AsyncSession, redis_client=None, use_cache: bool = True):
        self.db = db
        self.redis = redis_client
        self.use_cache = use_cache

    @classmethod
    def invalidate_cache(cls):
        cls._cached_policies = None

    async def _async_audit_log(self, policy_id, event_id, actions, status, details=None):
        from .database import AsyncSessionLocal
        try:
            async with _audit_lock:
                async with AsyncSessionLocal() as session:
                    audit = AuditLogModel(
                        policy_id=policy_id,
                        event_id=event_id,
                        action_executed=actions,
                        status=status,
                        details=details or {}
                    )
                    session.add(audit)
                    await session.commit()
        except Exception as e:
            logger.debug(f"Background audit log skipped or deferred: {e}")

    async def get_active_policies_for_event(self, event_type: str, event_domain: Optional[str] = None) -> List[PolicyModel]:
        if self.use_cache and PolicyEngineCore._cached_policies is not None:
            policies = PolicyEngineCore._cached_policies
        else:
            result = await self.db.execute(
                select(PolicyModel).where(PolicyModel.enabled == True)
            )
            policies = list(result.scalars().all())
            if self.use_cache:
                PolicyEngineCore._cached_policies = policies
        
        matched = []
        for p in policies:
            # Optional domain scope filtering if both policy scope and event domain are specified
            if p.scope and event_domain and event_domain != "default":
                policy_domains = [s.get("domain") for s in p.scope if isinstance(s, dict) and s.get("domain")]
                if policy_domains and event_domain not in policy_domains:
                    continue

            trigger = p.event_trigger
            if trigger and trigger.get("type") == "device_event" and trigger.get("spec", {}).get("type") == event_type:
                matched.append(p)
            elif trigger and trigger.get("type") == event_type:
                matched.append(p)
        
        return sorted(matched, key=lambda x: (-int(x.priority if x.priority is not None else 0), str(x.id or "")))

    async def process_event(self, event: dict) -> Dict[str, Any]:
        t_entry = time.perf_counter_ns()
        event_type = event.get("type")
        event_domain = event.get("domain")
        logger.info(f"Processing event: {event_type}")
        
        # Broadcast raw event
        await broadcast_event("DeviceEvent", {
            "source": event.get("source", "Unknown"),
            "status": "info",
            "message": f"Received telemetry: {event.get('payload')}"
        })
        
        policies = await self.get_active_policies_for_event(event_type, event_domain)
        t_lookup = time.perf_counter_ns()
        logger.info(f"Found {len(policies)} matching policies")
        
        state = {
            "event": event,
            "payload": event.get("payload", {})
        }
        state.update(event.get("payload", {}))
        
        results = []
        triggered_candidates: List[PolicyModel] = []
        admitted_plan: List[Any] = []
        suppressed_records: List[Dict[str, Any]] = []
        device_id = event.get("source", "Unknown")
        epoch_ts = event.get("epoch_ts")
        current_time = float(epoch_ts) if epoch_ts is not None else time.time()

        # Pass 1: In-memory Kleene 3-valued condition tree evaluation + collect Redis batch ops
        eval_decisions: List[Any] = []
        batch_ops: List[ Any ] = []
        use_redis_temporal = (not ABLATE_DURATION) and (self.redis is not None) and hasattr(self.redis, "get")

        for policy in policies:
            conditions = policy.conditions
            redis_key = f"policy_state:{policy.id}:{device_id}"
            cond_eval = evaluator.evaluate_conditions_tri(conditions, state)

            if cond_eval is None:
                eval_decisions.append((policy, redis_key, "UNKNOWN", None))
            elif cond_eval is True:
                duration_sec = max([c.get("duration_sec") or 0 for c in conditions], default=0)
                if duration_sec > 0 and use_redis_temporal:
                    op_idx = len(batch_ops)
                    batch_ops.append(("TRY_FIRE", redis_key, current_time, float(duration_sec)))
                    eval_decisions.append((policy, redis_key, "DURATION_TRUE", (op_idx, duration_sec)))
                else:
                    eval_decisions.append((policy, redis_key, "IMMEDIATE_TRUE", None))
            else:
                if use_redis_temporal and hasattr(self.redis, "delete"):
                    op_idx = len(batch_ops)
                    batch_ops.append(("DEL", redis_key, 0.0, 0.0))
                    eval_decisions.append((policy, redis_key, "FALSE_DEL", op_idx))
                else:
                    eval_decisions.append((policy, redis_key, "FALSE_NOOP", None))

        # Pass 2: Execute all Redis temporal state transitions in a single pipelined RTT
        batch_outcomes = (
            await temporal_state.evaluate_temporal_batch(self.redis, batch_ops)
            if batch_ops
            else []
        )

        fired_duration_keys: Dict[str, str] = {}
        for policy, redis_key, kind, meta in eval_decisions:
            if kind == "UNKNOWN":
                logger.debug(f"Policy {policy.name} condition unknown (missing/mistyped key); state unchanged.")
                results.append({"policy_id": policy.id, "status": "unknown_attribute"})
            elif kind == "IMMEDIATE_TRUE":
                triggered_candidates.append(policy)
            elif kind == "DURATION_TRUE":
                op_idx, duration_sec = meta
                outcome = batch_outcomes[op_idx]
                if outcome == "INIT":
                    logger.info(f"Policy {policy.name} condition met, starting {duration_sec}s timer.")
                    results.append({"policy_id": policy.id, "status": "pending_duration"})
                elif outcome == "LATCHED":
                    logger.debug(f"Policy {policy.name} already fired for this episode; awaiting reset.")
                    results.append({"policy_id": policy.id, "status": "already_fired"})
                elif outcome == "PENDING":
                    logger.info(f"Policy {policy.name} condition met, but duration {duration_sec}s not yet reached.")
                    results.append({"policy_id": policy.id, "status": "pending_duration"})
                else:
                    fired_duration_keys[str(policy.id)] = redis_key
                    triggered_candidates.append(policy)
            else:
                logger.debug(f"Policy {policy.name} condition failed.")
                results.append({"policy_id": policy.id, "status": "condition_failed"})

        t_eval = time.perf_counter_ns()

        # Deterministic Priority-Based Runtime Conflict Resolution
        if triggered_candidates:
            if ABLATE_CONFLICT:
                # Ablation: admit every candidate action without ordering or
                # target arbitration.
                admitted_plan = [(p, list(p.actions or [])) for p in triggered_candidates]
            else:
                admitted_plan, suppressed_records = ConflictAnalyzer.resolve_runtime_conflicts(
                    triggered_candidates, atomic_manifest=True
                )

                # If any duration-governed policy transitioned to FIRE on this event
                # but was suppressed by a higher-priority policy, revert its latch
                # so its pending duration episode is not prematurely consumed.
                admitted_ids = {str(p.id) for p, _ in admitted_plan}
                suppressed_fired_keys = [
                    rkey for pid, rkey in fired_duration_keys.items() if pid not in admitted_ids
                ]
                if suppressed_fired_keys:
                    await temporal_state.unlatch_suppressed_batch(self.redis, suppressed_fired_keys)

                for sup in suppressed_records:
                    logger.info(
                        f"Suppressed conflicting action from policy '{sup['suppressed_policy_name']}' "
                        f"(priority {sup['suppressed_priority']}) on target '{sup['target']}' "
                        f"in favor of '{sup['winner_policy_name']}' (priority {sup['winner_priority']})."
                    )
                    results.append({
                        "policy_id": sup["suppressed_policy_id"],
                        "status": "suppressed_conflict",
                        "target": sup["target"],
                        "winner_policy_id": sup["winner_policy_id"]
                    })
                    if not ABLATE_AUDIT:
                        asyncio.create_task(self._async_audit_log(
                            sup["suppressed_policy_id"],
                            event.get("id"),
                            str(sup["suppressed_params"]),
                            "suppressed_conflict",
                            details=sup
                        ))

            t_conflict = time.perf_counter_ns()

            for policy, admitted_actions in admitted_plan:
                logger.info(f"Policy {policy.name} condition met and conflict-resolved. Executing actions.")
                tx = TransactionContext(self.redis)
                success = await tx.execute_actions(admitted_actions, state)

                if not ABLATE_AUDIT:
                    asyncio.create_task(self._async_audit_log(
                        policy.id, event.get("id"), str(admitted_actions), "success" if success else "failure"
                    ))

                await broadcast_event("PolicyTriggered", {
                    "source": device_id,
                    "policy_name": policy.name,
                    "status": "success" if success else "danger",
                    "message": f"Policy '{policy.name}' triggered action: {admitted_actions[0].get('type', 'unknown') if admitted_actions else 'none'}"
                })

                results.append({"policy_id": policy.id, "status": "success" if success else "failure"})
        else:
            t_conflict = time.perf_counter_ns()

        t_dispatch = time.perf_counter_ns()

        metrics.record(
            event_id=event.get("id"),
            probe_id=(event.get("payload") or {}).get("probe_id"),
            n_policies=len(policies),
            n_candidates=len(triggered_candidates),
            n_admitted=sum(len(actions) for _, actions in admitted_plan),
            n_suppressed=len(suppressed_records),
            lookup_ns=t_lookup - t_entry,
            eval_ns=t_eval - t_lookup,
            conflict_ns=t_conflict - t_eval,
            dispatch_ns=t_dispatch - t_conflict,
            total_ns=t_dispatch - t_entry,
        )

        return {"processed": len(policies), "results": results}


