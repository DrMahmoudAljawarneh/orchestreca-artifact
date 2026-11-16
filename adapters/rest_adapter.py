from fastapi import FastAPI, Request, HTTPException
import logging
from .normalizer import EventNormalizer

logger = logging.getLogger(__name__)

def create_rest_adapter(normalizer: EventNormalizer) -> FastAPI:
    app = FastAPI(title="REST Device Adapter")

    @app.post("/webhook/{tenant}/{domain}/{device_id}")
    async def receive_webhook(tenant: str, domain: str, device_id: str, request: Request):
        try:
            body = await request.body()
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid request body")
            
        metadata = {
            "device_id": device_id,
            "domain": domain,
            "tenant": tenant
        }
        
        await normalizer.normalize_and_forward("rest_webhook", body, metadata)
        return {"status": "accepted"}

    return app
