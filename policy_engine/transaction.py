import logging
import json
import os
import asyncio
from typing import List, Dict, Any, Tuple

logger = logging.getLogger(__name__)

# Action dispatch transport.  ``pubsub`` is the default used for the latency
# measurements: commands are fire-and-forget, so an executor disconnected for
# the duration of a broker restart misses them.  ``stream`` writes each action
# to a Redis Stream consumed by the action executor, which acknowledges after
# the MQTT publish succeeds.
ACTION_TRANSPORT = os.getenv("ACTION_TRANSPORT", "pubsub").strip().lower()
ACTION_CHANNEL = os.getenv("ACTION_CHANNEL", "orchestreca_actions")
ACTION_STREAM = os.getenv("ACTION_STREAM", "orchestreca_actions_stream")
ACTION_STREAM_MAXLEN = int(os.getenv("ACTION_STREAM_MAXLEN", "0") or "0")
ACTION_RETRY_SEC = float(os.getenv("ACTION_RETRY_SEC", "30") or "30")

class TransactionContext:
    def __init__(self, redis_client=None):
        self.executed_actions = []
        self.redis = redis_client

    async def execute_actions(self, actions: List[dict], event_context: Dict[str, Any]) -> bool:
        if not self.redis:
            logger.warning("No Redis client available to publish actions. Mocking success.")
            return True

        if not actions:
            return True

        # Preserve the originating probe id so the measurement harness can pair
        # an actuator command with the exact telemetry event that caused it.
        probe_id = (event_context.get("payload") or {}).get("probe_id")

        prepared: List[Tuple[dict, str]] = []
        for action in actions:
            dispatched = action
            if probe_id is not None:
                dispatched = dict(action)
                params = dict(dispatched.get("params") or {})
                params["_probe_id"] = probe_id
                dispatched["params"] = params
            prepared.append((dispatched, json.dumps(dispatched)))

        # Multi-action manifests execute inside an atomic Redis MULTI/EXEC transaction
        # when the client supports pipelines, ensuring all-or-nothing broker enqueue.
        if hasattr(self.redis, "pipeline") and (len(prepared) > 1 or getattr(self.redis, "force_pipeline", False)):
            try:
                kwargs = {}
                if ACTION_TRANSPORT == "stream" and ACTION_STREAM_MAXLEN > 0:
                    kwargs["maxlen"] = ACTION_STREAM_MAXLEN
                    kwargs["approximate"] = True
                attempts = 0
                while True:
                    try:
                        async with self.redis.pipeline(transaction=True) as pipe:
                            for _, payload in prepared:
                                if ACTION_TRANSPORT == "stream":
                                    pipe.xadd(ACTION_STREAM, {"action": payload}, **kwargs)
                                else:
                                    pipe.publish(ACTION_CHANNEL, payload)
                            await pipe.execute()
                        break
                    except Exception as pipe_err:  # noqa: BLE001
                        attempts += 1
                        if ACTION_TRANSPORT != "stream" or attempts * 0.05 > ACTION_RETRY_SEC:
                            raise
                        logger.warning("Transactional XADD batch failed (%s); retrying", pipe_err)
                        await asyncio.sleep(min(0.05 * attempts, 0.5))

                for dispatched, _ in prepared:
                    self.executed_actions.append(dispatched)
                    logger.info(
                        f"Published action (MULTI/EXEC) to orchestrator queue: "
                        f"{dispatched.get('type')} for {dispatched.get('target')}"
                    )
                return True
            except Exception as e:
                logger.error(f"Failed transactional action batch: {e}")
                await self.rollback()
                return False

        for dispatched, payload in prepared:
            try:
                if ACTION_TRANSPORT == "stream":
                    kwargs = {}
                    if ACTION_STREAM_MAXLEN > 0:
                        kwargs["maxlen"] = ACTION_STREAM_MAXLEN
                        kwargs["approximate"] = True
                    # A broker restart makes XADD fail briefly.  Retry instead
                    # of dropping the command: the stream is the durable hop.
                    attempts = 0
                    while True:
                        try:
                            await self.redis.xadd(
                                ACTION_STREAM, {"action": payload}, **kwargs
                            )
                            break
                        except Exception as xadd_error:  # noqa: BLE001 - retry on outage
                            attempts += 1
                            if attempts * 0.05 > ACTION_RETRY_SEC:
                                raise
                            logger.warning(
                                "XADD action failed (%s); retrying", xadd_error
                            )
                            await asyncio.sleep(min(0.05 * attempts, 0.5))
                else:
                    await self.redis.publish(ACTION_CHANNEL, payload)
                self.executed_actions.append(dispatched)
                logger.info(f"Published action to orchestrator queue: {dispatched.get('type')} for {dispatched.get('target')}")
            except Exception as e:
                logger.error(f"Failed to publish action {dispatched}: {e}")
                await self.rollback()
                return False
                
        return True


    async def rollback(self):
        # Rollback in reverse order
        for action in reversed(self.executed_actions):
            logger.info(f"Rolling back action {action.get('type')} on {action.get('target')}")
            # Note: actual rollback requires anti-actions defined in the policy or device logic
        self.executed_actions.clear()
