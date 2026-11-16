import logging
import asyncio
from aiocoap import resource, Message, Context, Code
from .normalizer import EventNormalizer

logger = logging.getLogger(__name__)

class CoAPEventResource(resource.Resource):
    def __init__(self, normalizer: EventNormalizer):
        super().__init__()
        self.normalizer = normalizer

    async def render_put(self, request):
        payload = request.payload
        metadata = {
            "device_id": "coap_device", # Extracted from URI in a full implementation
            "domain": "iot",
            "tenant": "default"
        }
        await self.normalizer.normalize_and_forward("coap", payload, metadata)
        return Message(code=Code.CHANGED, payload=b"Accepted")

    async def render_post(self, request):
        return await self.render_put(request)

class CoAPGateway:
    def __init__(self, normalizer: EventNormalizer):
        self.normalizer = normalizer

    async def start(self):
        root = resource.Site()
        root.add_resource(['events'], CoAPEventResource(self.normalizer))
        
        await Context.create_server_context(root, bind=('0.0.0.0', 5683))
        logger.info("CoAP Gateway listening on UDP port 5683")
        
        await asyncio.Future() # Keep running
