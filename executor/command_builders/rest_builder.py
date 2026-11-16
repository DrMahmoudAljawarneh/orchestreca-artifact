import logging
import httpx
from typing import Dict, Any

logger = logging.getLogger(__name__)

class RESTCommandBuilder:
    async def dispatch(self, action: Dict[str, Any], context: Dict[str, Any]) -> bool:
        url = action.get("target")
        params = action.get("params", {})
        
        logger.info(f"Dispatching webhook to {url} with params {params}")
        
        async with httpx.AsyncClient() as client:
            resp = await client.post(url, json=params)
            resp.raise_for_status()
            return True
