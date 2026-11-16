import logging
import asyncio
from typing import Dict, Any
from .command_builders.mqtt_builder import MQTTCommandBuilder
from .command_builders.rest_builder import RESTCommandBuilder

logger = logging.getLogger(__name__)

class ActionExecutorService:
    """
    Service responsible for reliably dispatching actions with retries and circuit breaking.
    """
    def __init__(self):
        self.builders = {
            "device_command": MQTTCommandBuilder(),
            "webhook": RESTCommandBuilder()
        }

    async def execute_action(self, action: Dict[str, Any], context: Dict[str, Any]) -> bool:
        action_type = action.get("type")
        builder = self.builders.get(action_type)
        
        if not builder:
            logger.error(f"No command builder found for action type: {action_type}")
            return False

        retry_cfg = action.get("retry", {"max_attempts": 1, "backoff_ms": 1000})
        # Handle cases where retry might be None
        if retry_cfg is None:
            retry_cfg = {"max_attempts": 1, "backoff_ms": 1000}
            
        max_attempts = retry_cfg.get("max_attempts", 1)
        backoff_ms = retry_cfg.get("backoff_ms", 1000)
        timeout_ms = action.get("timeout", 5000)

        for attempt in range(max_attempts):
            try:
                # Add timeout to the execution
                success = await asyncio.wait_for(
                    builder.dispatch(action, context),
                    timeout=timeout_ms / 1000.0
                )
                if success:
                    return True
            except asyncio.TimeoutError:
                logger.warning(f"Action {action_type} timed out on attempt {attempt + 1}")
            except Exception as e:
                logger.warning(f"Action {action_type} failed on attempt {attempt + 1}: {e}")
            
            if attempt < max_attempts - 1:
                await asyncio.sleep(backoff_ms / 1000.0)

        logger.error(f"Action {action_type} failed after {max_attempts} attempts.")
        return False
