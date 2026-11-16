from typing import List, Dict, Any, Tuple
from .models import PolicyModel

class ConflictAnalyzer:
    """
    Analyzes active policies to detect static conflicts and resolves runtime action conflicts
    deterministically via priority ordering and lexicographical tie-breaking.
    """
    def analyze_conflicts(self, policies: List[PolicyModel]) -> List[Dict[str, Any]]:
        conflicts = []
        
        # O(N^2) static check for overlapping targets with potentially contradictory parameters
        for i in range(len(policies)):
            for j in range(i + 1, len(policies)):
                p1 = policies[i]
                p2 = policies[j]
                
                if p1.type == "obligation" and p2.type == "obligation":
                    targets1 = {a.get('target') for a in p1.actions if a.get('type') == 'device_command'}
                    targets2 = {a.get('target') for a in p2.actions if a.get('type') == 'device_command'}
                    
                    overlap = targets1.intersection(targets2)
                    if overlap:
                        conflicts.append({
                            "type": "obligation_conflict",
                            "severity": "high",
                            "policies": [p1.id, p2.id],
                            "message": f"Policies '{p1.name}' and '{p2.name}' conflict on targets: {overlap}",
                            "resolution_suggestion": "Prioritize one policy by increasing its 'priority' value."
                        })
                        
        return conflicts

    @staticmethod
    def _outranks(pi_a: int, id_a: str, pi_b: int, id_b: str) -> bool:
        return (pi_a > pi_b) or (pi_a == pi_b and id_a < id_b)

    @staticmethod
    def resolve_runtime_conflicts(
        triggered_policies: List[PolicyModel],
        active_holds: Dict[str, Tuple[int, str]] | None = None,
        atomic_manifest: bool = True,
    ) -> Tuple[List[Tuple[PolicyModel, List[Dict[str, Any]]]], List[Dict[str, Any]]]:
        """
        Deterministic runtime conflict resolution across simultaneously triggered policies,
        with optional cross-event resource hold check (active_holds[r] = (priority, policy_id))
        and all-or-nothing multi-action manifest atomicity (atomic_manifest=True).
        
        Total ordering: P_i > P_j iff (priority_i > priority_j) or (priority_i == priority_j and str(id_i) < str(id_j)).
        When atomic_manifest=True, if any action in a policy's manifest A_k conflicts with a higher-ranked
        policy or active hold, the entire manifest A_k is suppressed without claiming any target resources.
        """
        sorted_policies = sorted(
            triggered_policies,
            key=lambda p: (-int(p.priority if p.priority is not None else 0), str(p.id or ""))
        )

        claimed_targets: Dict[str, Dict[str, Any]] = {}
        admitted_plan: List[Tuple[PolicyModel, List[Dict[str, Any]]]] = []
        suppressed_records: List[Dict[str, Any]] = []

        for policy in sorted_policies:
            p_prio = int(policy.priority if policy.priority is not None else 0)
            p_id = str(policy.id or "")
            actions = list(policy.actions or [])

            if atomic_manifest:
                blocking_conflicts: List[Dict[str, Any]] = []
                for action in actions:
                    target = action.get("target")
                    params = action.get("params", {})
                    if not target:
                        continue
                    if active_holds and target in active_holds:
                        h_prio, h_id = active_holds[target]
                        if h_id != p_id and ConflictAnalyzer._outranks(h_prio, h_id, p_prio, p_id):
                            blocking_conflicts.append({
                                "suppressed_policy_id": policy.id,
                                "suppressed_policy_name": policy.name,
                                "suppressed_priority": policy.priority,
                                "target": target,
                                "suppressed_params": params,
                                "winner_policy_id": h_id,
                                "winner_policy_name": f"active_hold:{h_id}",
                                "winner_priority": h_prio,
                            })
                            continue
                    if target in claimed_targets and claimed_targets[target]["winner_policy_id"] != policy.id:
                        winner = claimed_targets[target]
                        blocking_conflicts.append({
                            "suppressed_policy_id": policy.id,
                            "suppressed_policy_name": policy.name,
                            "suppressed_priority": policy.priority,
                            "target": target,
                            "suppressed_params": params,
                            "winner_policy_id": winner["winner_policy_id"],
                            "winner_policy_name": winner["winner_policy_name"],
                            "winner_priority": winner["winner_priority"],
                        })

                if blocking_conflicts:
                    suppressed_records.extend(blocking_conflicts)
                    continue

                for action in actions:
                    target = action.get("target")
                    if target and target not in claimed_targets:
                        claimed_targets[target] = {
                            "winner_policy_id": policy.id,
                            "winner_policy_name": policy.name,
                            "winner_priority": policy.priority,
                            "params": action.get("params", {}),
                        }
                if actions:
                    admitted_plan.append((policy, actions))
                continue

            admitted_actions: List[Dict[str, Any]] = []
            for action in actions:
                target = action.get("target")
                params = action.get("params", {})
                if not target:
                    admitted_actions.append(action)
                    continue

                if active_holds and target in active_holds:
                    h_prio, h_id = active_holds[target]
                    if h_id != p_id and ConflictAnalyzer._outranks(h_prio, h_id, p_prio, p_id):
                        suppressed_records.append({
                            "suppressed_policy_id": policy.id,
                            "suppressed_policy_name": policy.name,
                            "suppressed_priority": policy.priority,
                            "target": target,
                            "suppressed_params": params,
                            "winner_policy_id": h_id,
                            "winner_policy_name": f"active_hold:{h_id}",
                            "winner_priority": h_prio,
                        })
                        continue

                if target not in claimed_targets:
                    claimed_targets[target] = {
                        "winner_policy_id": policy.id,
                        "winner_policy_name": policy.name,
                        "winner_priority": policy.priority,
                        "params": params,
                    }
                    admitted_actions.append(action)
                elif claimed_targets[target]["winner_policy_id"] == policy.id:
                    admitted_actions.append(action)
                else:
                    winner = claimed_targets[target]
                    # Suppress lower-priority or tie-broken action on the same actuator namespace
                    suppressed_records.append({
                        "suppressed_policy_id": policy.id,
                        "suppressed_policy_name": policy.name,
                        "suppressed_priority": policy.priority,
                        "target": target,
                        "suppressed_params": params,
                        "winner_policy_id": winner["winner_policy_id"],
                        "winner_policy_name": winner["winner_policy_name"],
                        "winner_priority": winner["winner_priority"],
                    })

            if admitted_actions:
                admitted_plan.append((policy, admitted_actions))

        return admitted_plan, suppressed_records

