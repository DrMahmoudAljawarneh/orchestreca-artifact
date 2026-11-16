import logging
import aiomqtt
import json
from typing import Dict, Any

logger = logging.getLogger(__name__)

class MQTTCommandBuilder:
    def __init__(self, broker_url: str = "localhost"):
        self.broker_url = broker_url

    async def dispatch(self, action: Dict[str, Any], context: Dict[str, Any]) -> bool:
        target = action.get("target", "unknown")
        command = action.get("command", "default_cmd")
        params = action.get("params", {})
        
        topic = f"devices/{target}/commands/{command}"
        payload = json.dumps(params).encode("utf-8")
        
        logger.info(f"Publishing MQTT command to {topic}: {payload}")
        
        try:
            async with aiomqtt.Client(self.broker_url) as client:
                await client.publish(topic, payload)
            return True
        except Exception as e:
            logger.error(f"MQTT publish failed: {e}")
            return False
