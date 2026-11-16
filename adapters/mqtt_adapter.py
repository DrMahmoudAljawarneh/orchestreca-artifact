import asyncio
import logging
import aiomqtt
from .normalizer import EventNormalizer

logger = logging.getLogger(__name__)

class MQTTAdapter:
    def __init__(self, broker_url: str, normalizer: EventNormalizer):
        self.broker_url = broker_url
        self.normalizer = normalizer

    async def listen(self):
        try:
            async with aiomqtt.Client(self.broker_url) as client:
                await client.subscribe("devices/+/events")
                logger.info(f"Connected to MQTT broker at {self.broker_url} and subscribed to events.")
                async for message in client.messages:
                    topic = str(message.topic)
                    device_id = topic.split("/")[1] if "/" in topic else "unknown"
                    
                    metadata = {
                        "device_id": device_id,
                        "domain": "iot",
                        "tenant": "default"
                    }
                    await self.normalizer.normalize_and_forward("mqtt", message.payload, metadata)
        except Exception as e:
            logger.error(f"MQTT Connection failed: {e}. Retrying in 5 seconds...")
            await asyncio.sleep(5)
            await self.listen() # Basic retry
