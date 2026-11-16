import json
import logging
from typing import Any, Dict
import httpx
from datetime import datetime, timezone
import uuid
from redis.asyncio import Redis

logger = logging.getLogger(__name__)

class EventNormalizer:
    def __init__(self, redis_client: Redis, core_api_url: str):
        self.redis = redis_client
        self.core_api_url = core_api_url

    async def normalize_and_forward(self, protocol: str, raw_payload: bytes, metadata: Dict[str, Any]):
        try:
            payload_str = raw_payload.decode("utf-8")
            payload_dict = json.loads(payload_str)
        except Exception as e:
            logger.error(f"Failed to parse raw payload from {protocol}: {e}")
            return

        # Deduplication check: 100ms sliding window using Redis
        dedup_key = f"dedup:{protocol}:{hash(payload_str)}"
        is_duplicate = await self.redis.get(dedup_key)
        if is_duplicate:
            logger.warning(f"Duplicate event detected for {protocol}, ignoring.")
            return
            
        await self.redis.set(dedup_key, "1", px=100) # 100ms TTL
        
        event = {
            "id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": metadata.get("device_id", "unknown"),
            "type": payload_dict.get("type", "unknown_event"),
            "domain": metadata.get("domain", "default"),
            "tenant": metadata.get("tenant", "default"),
            "payload": payload_dict,
            "metadata": {
                "protocol": protocol,
                "raw_message": payload_str
            }
        }
        
        async with httpx.AsyncClient() as client:
            try:
                resp = await client.post(f"{self.core_api_url}/events/process", json=event)
                resp.raise_for_status()
                logger.info(f"Forwarded event from {protocol} to core engine.")
            except Exception as e:
                logger.error(f"Failed to forward event to core: {e}")
