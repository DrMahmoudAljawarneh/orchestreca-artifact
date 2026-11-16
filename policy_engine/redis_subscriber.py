"""Event ingestion for the core engine.

Two transports are supported, selected with ``EVENT_TRANSPORT``:

``pubsub`` (default)
    Fire-and-forget Redis Pub/Sub on ``orchestreca_events``.  This is the path
    used for every latency/throughput measurement in the paper: it has no
    broker-side backlog, so a subscriber that is disconnected for 1.2 s misses
    every event published in that window.

``stream``
    A Redis Stream (``orchestreca_events_stream``) read through a consumer
    group.  Entries survive both a subscriber reconnect and a broker restart
    (when AOF is enabled), so reset/trigger events published while the core is
    away are delivered when it returns.  Delivery is at-least-once: an entry is
    acknowledged only after ``process_event`` returns, and unacknowledged
    entries in this consumer's pending list are drained on reconnect.
"""

import asyncio
import json
import logging
import os

import redis.asyncio as redis
from redis.exceptions import ResponseError

from .database import AsyncSessionLocal
from .core import PolicyEngineCore

logger = logging.getLogger(__name__)

USE_POLICY_CACHE = os.getenv("USE_POLICY_CACHE", "1") != "0"

EVENT_TRANSPORT = os.getenv("EVENT_TRANSPORT", "pubsub").strip().lower()
EVENT_CHANNEL = os.getenv("EVENT_CHANNEL", "orchestreca_events")
EVENT_STREAM = os.getenv("EVENT_STREAM", "orchestreca_events_stream")
EVENT_CONSUMER_GROUP = os.getenv("EVENT_CONSUMER_GROUP", "orchestreca_core")
EVENT_CONSUMER_NAME = os.getenv("EVENT_CONSUMER_NAME", "core-1")
EVENT_STREAM_START_ID = os.getenv("EVENT_STREAM_START_ID", "$")
EVENT_BATCH = max(1, int(os.getenv("EVENT_BATCH", "16")))
EVENT_BLOCK_MS = max(1, int(os.getenv("EVENT_BLOCK_MS", "1000")))


class RedisSubscriber:
    def __init__(self, channel: str = None):
        self.redis_url = os.getenv("REDIS_URL") or "redis://localhost:6379"
        self.channel = channel or EVENT_CHANNEL
        self.transport = EVENT_TRANSPORT
        self.stream = EVENT_STREAM
        self.group = EVENT_CONSUMER_GROUP
        self.consumer = EVENT_CONSUMER_NAME
        self.redis = None
        self.pubsub = None
        self._task = None

    async def start(self):
        if self.transport not in ("pubsub", "stream"):
            raise ValueError(
                f"EVENT_TRANSPORT must be 'pubsub' or 'stream', got {self.transport!r}"
            )
        self.redis = redis.from_url(self.redis_url)
        if self.transport == "stream":
            await self._ensure_group()
            self._task = asyncio.create_task(self._listen_stream())
            logger.info(
                "Consuming Redis stream %s via group %s as %s",
                self.stream,
                self.group,
                self.consumer,
            )
        else:
            await self._subscribe_pubsub()
            self._task = asyncio.create_task(self._listen_pubsub())
            logger.info("Subscribed to Redis channel: %s", self.channel)

    # ------------------------------------------------------------------ pub/sub
    async def _subscribe_pubsub(self) -> None:
        self.pubsub = self.redis.pubsub()
        await self.pubsub.subscribe(self.channel)

    async def _resubscribe_pubsub(self) -> None:
        """Recreate the pub/sub handle after a broker restart or connection loss."""
        try:
            if self.pubsub is not None:
                await self.pubsub.aclose()
        except Exception:  # noqa: BLE001 - the old handle may already be dead
            pass
        self.pubsub = self.redis.pubsub()
        await self.pubsub.subscribe(self.channel)
        logger.info("Re-subscribed to Redis channel: %s", self.channel)

    async def _listen_pubsub(self):
        while True:
            try:
                async for message in self.pubsub.listen():
                    if message["type"] == "message":
                        try:
                            raw_data = message["data"].decode("utf-8")
                            event = json.loads(raw_data)
                            logger.info(
                                "Received event from Redis channel: %s - source: %s",
                                event.get("id"),
                                event.get("source"),
                            )
                            await self._process_event(event)
                            logger.info(
                                "Successfully processed event %s through Core Engine.",
                                event.get("id"),
                            )
                        except Exception as e:  # noqa: BLE001 - keep the subscriber alive
                            logger.error(
                                "Failed to parse or process event from Redis: %s",
                                e,
                                exc_info=True,
                            )
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - keep the subscriber alive
                logger.error("Redis subscriber encountered error: %s", e, exc_info=True)
                await asyncio.sleep(1.0)
                try:
                    await self._resubscribe_pubsub()
                except Exception as resub_error:  # noqa: BLE001 - broker may still be down
                    logger.error("Re-subscribe failed: %s", resub_error, exc_info=True)
                    await asyncio.sleep(1.0)

    # ------------------------------------------------------------------- stream
    async def _ensure_group(self) -> None:
        """Create the consumer group if it does not exist.

        ``EVENT_STREAM_START_ID`` defaults to ``$`` so a freshly created group
        only sees events published after it exists.  Use ``0`` to replay an
        existing stream.  An existing group keeps its persisted last-delivered
        id across broker restarts, which is what makes failover lossless.
        """
        try:
            await self.redis.xgroup_create(
                self.stream, self.group, id=EVENT_STREAM_START_ID, mkstream=True
            )
            logger.info(
                "Created consumer group %s on %s at id=%s",
                self.group,
                self.stream,
                EVENT_STREAM_START_ID,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def _listen_stream(self):
        needs_pending = True
        while True:
            try:
                if needs_pending:
                    await self._drain_pending()
                    needs_pending = False
                response = await self.redis.xreadgroup(
                    self.group,
                    self.consumer,
                    {self.stream: ">"},
                    count=EVENT_BATCH,
                    block=EVENT_BLOCK_MS,
                )
                if not response:
                    continue
                for _, messages in response:
                    await self._handle_messages(messages)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - keep the subscriber alive
                logger.error(
                    "Redis stream consumer encountered error: %s", e, exc_info=True
                )
                needs_pending = True
                await asyncio.sleep(1.0)
                try:
                    self.redis = redis.from_url(self.redis_url)
                    await self._ensure_group()
                except Exception as reconnect_error:  # noqa: BLE001 - broker may be down
                    logger.error(
                        "Stream re-subscribe failed: %s", reconnect_error, exc_info=True
                    )
                    await asyncio.sleep(1.0)

    async def _drain_pending(self) -> None:
        """Deliver entries read before a disconnect but never acknowledged.

        Pending entries live in this consumer's PEL, so ``XREADGROUP ... >``
        will not return them again.  Draining ``0`` on every reconnect is what
        prevents an at-least-once gap at the subscriber.
        """
        last_first_id = None
        while True:
            response = await self.redis.xreadgroup(
                self.group,
                self.consumer,
                {self.stream: "0"},
                count=EVENT_BATCH,
            )
            if not response:
                return
            messages = response[0][1]
            if not messages:
                return
            first_id = messages[0][0]
            if first_id == last_first_id:
                # No acknowledgement progress (e.g. a poison entry); leave the
                # rest of the pending list for the next reconnect instead of
                # spinning on it.
                logger.error("Pending stream entry %s did not advance; deferring", first_id)
                return
            last_first_id = first_id
            await self._handle_messages(messages)
            if len(messages) < EVENT_BATCH:
                return

    @staticmethod
    def _decode_fields(fields):
        decoded = {}
        for key, value in fields.items():
            if isinstance(key, bytes):
                key = key.decode("utf-8")
            if isinstance(value, bytes):
                value = value.decode("utf-8")
            decoded[key] = value
        return decoded

    async def _handle_messages(self, messages) -> None:
        for message_id, fields in messages:
            decoded = self._decode_fields(fields)
            raw = decoded.get("event")
            if raw is None:
                logger.error("Stream entry %s has no 'event' field", message_id)
                await self.redis.xack(self.stream, self.group, message_id)
                continue
            try:
                event = json.loads(raw)
                logger.info(
                    "Received event from Redis stream: %s - source: %s",
                    event.get("id"),
                    event.get("source"),
                )
                await self._process_event(event)
                logger.info(
                    "Successfully processed event %s through Core Engine.",
                    event.get("id"),
                )
            except Exception as e:  # noqa: BLE001 - leave the entry pending for retry
                logger.error(
                    "Failed to parse or process stream entry %s: %s",
                    message_id,
                    e,
                    exc_info=True,
                )
                continue
            await self.redis.xack(self.stream, self.group, message_id)

    async def _process_event(self, event) -> None:
        async with AsyncSessionLocal() as db_session:
            core = PolicyEngineCore(db_session, self.redis, use_cache=USE_POLICY_CACHE)
            await core.process_event(event)

    # ----------------------------------------------------------------- shutdown
    async def stop(self):
        if self.pubsub:
            await self.pubsub.unsubscribe(self.channel)
            await self.pubsub.close()
        if self.redis:
            await self.redis.aclose()
        if self._task:
            self._task.cancel()
        logger.info("Redis subscriber stopped.")


subscriber = RedisSubscriber()
