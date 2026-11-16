"""Encoding of the per-(device, policy) temporal state.

A key holds either a bare timestamp (timer running, action not yet emitted) or
``fired:<timestamp>`` (action emitted for the current continuous episode).
The prefix is a latch: once set, later events cannot emit again until the
condition fails and the key is deleted.

Bare timestamps are still accepted, so keys written by earlier versions of the
engine (or restored from an old AOF log) remain readable.
"""

from __future__ import annotations

from typing import Any, List, Optional, Sequence, Tuple

FIRED_PREFIX = "fired:"


def decode(raw: Any) -> Tuple[Optional[float], bool]:
    """Return ``(first_met, fired)`` for a raw Redis value."""
    if raw is None:
        return None, False

    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", "replace")
    value = str(raw)

    fired = value.startswith(FIRED_PREFIX)
    if fired:
        value = value[len(FIRED_PREFIX):]

    try:
        return float(value), fired
    except (TypeError, ValueError):
        # Corrupt or foreign value: treat the pair as unarmed rather than
        # crashing the evaluation hot path. The next matching event re-arms it.
        return None, False


def encode(first_met: float, fired: bool) -> str:
    value = str(first_met)
    return f"{FIRED_PREFIX}{value}" if fired else value


TRY_FIRE_LUA = """
local v = redis.call('GET', KEYS[1])
if not v then redis.call('SET', KEYS[1], ARGV[1]); return 'INIT' end
if string.sub(v, 1, 6) == 'fired:' then return 'LATCHED' end
local tau0 = tonumber(v)
if not tau0 then redis.call('SET', KEYS[1], ARGV[1]); return 'INIT' end
if tonumber(ARGV[1]) - tau0 < tonumber(ARGV[2]) then return 'PENDING' end
redis.call('SET', KEYS[1], 'fired:' .. v)
return 'FIRE'
"""

UNLATCH_LUA = """
local v = redis.call('GET', KEYS[1])
if v and string.sub(v, 1, 6) == 'fired:' then
    redis.call('SET', KEYS[1], string.sub(v, 7))
    return 'UNLATCHED'
end
return 'NOOP'
"""


async def try_fire(redis_client: Any, key: str, now_ts: float, duration_sec: float) -> str:
    """Execute the atomic state-transition step (INIT, PENDING, LATCHED, FIRE).

    Uses Redis Lua ``EVAL`` when available on the client, and falls back to the
    in-memory get/set path for unit-test mocks that do not implement ``eval``.
    """
    if hasattr(redis_client, "eval"):
        res = await redis_client.eval(TRY_FIRE_LUA, 1, key, str(now_ts), str(duration_sec))
        if isinstance(res, (bytes, bytearray)):
            res = res.decode("utf-8", "replace")
        return str(res)

    first_met, fired = decode(await redis_client.get(key))
    if first_met is None:
        await redis_client.set(key, encode(now_ts, False))
        return "INIT"
    if fired:
        return "LATCHED"
    if (now_ts - first_met) < duration_sec:
        return "PENDING"
    await redis_client.set(key, encode(first_met, True))
    return "FIRE"


async def unlatch(redis_client: Any, key: str) -> str:
    """Revert ``fired:<tau_0>`` back to ``<tau_0>`` if a newly-fired policy is suppressed."""
    if hasattr(redis_client, "eval"):
        res = await redis_client.eval(UNLATCH_LUA, 1, key)
        if isinstance(res, (bytes, bytearray)):
            res = res.decode("utf-8", "replace")
        return str(res)

    first_met, fired = decode(await redis_client.get(key))
    if first_met is not None and fired:
        await redis_client.set(key, encode(first_met, False))
        return "UNLATCHED"
    return "NOOP"


async def evaluate_temporal_batch(
    redis_client: Any,
    ops: Sequence[Tuple[str, str, float, float]],
) -> List[str]:
    """Execute a batch of temporal state transitions in a single pipelined RTT.

    Each element of ``ops`` is ``(op_type, key, now_ts, duration_sec)`` where
    ``op_type`` is either ``"TRY_FIRE"`` or ``"DEL"``.
    """
    if not ops:
        return []

    if hasattr(redis_client, "pipeline") and hasattr(redis_client, "eval"):
        async with redis_client.pipeline(transaction=False) as pipe:
            for op_type, key, now_ts, duration_sec in ops:
                if op_type == "DEL":
                    pipe.delete(key)
                else:
                    pipe.eval(TRY_FIRE_LUA, 1, key, str(now_ts), str(duration_sec))
            raw_results = await pipe.execute()
        outcomes: List[str] = []
        for (op_type, _, _, _), res in zip(ops, raw_results):
            if op_type == "DEL":
                outcomes.append("DELETED")
            else:
                if isinstance(res, (bytes, bytearray)):
                    res = res.decode("utf-8", "replace")
                outcomes.append(str(res))
        return outcomes

    outcomes = []
    for op_type, key, now_ts, duration_sec in ops:
        if op_type == "DEL":
            if hasattr(redis_client, "delete"):
                await redis_client.delete(key)
            outcomes.append("DELETED")
        else:
            outcomes.append(await try_fire(redis_client, key, now_ts, duration_sec))
    return outcomes


async def unlatch_suppressed_batch(redis_client: Any, keys: Sequence[str]) -> None:
    """Revert ``fired:<tau_0>`` to ``<tau_0>`` for all suppressed duration policies in one RTT."""
    if not keys or not redis_client:
        return
    if hasattr(redis_client, "pipeline") and hasattr(redis_client, "eval"):
        async with redis_client.pipeline(transaction=False) as pipe:
            for key in keys:
                pipe.eval(UNLATCH_LUA, 1, key)
            await pipe.execute()
        return
    for key in keys:
        await unlatch(redis_client, key)


