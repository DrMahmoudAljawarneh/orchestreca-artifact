"""Regression tests for the duration latch.

Once a duration-bound policy has emitted its action, further events that keep
the condition satisfied must not emit it again. Only a condition failure
re-arms the policy. These tests are plain ``asyncio.run`` scenarios so they do
not depend on the pytest-asyncio plugin.
"""

import asyncio

from policy_engine.core import PolicyEngineCore
from policy_engine.models import PolicyModel
from policy_engine.schema import OperatorEnum


class FakeRedis:
    """Minimal async Redis surface used by the evaluation path."""

    def __init__(self, store=None):
        self.store = dict(store or {})
        self.published = []

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value):
        self.store[key] = value
        return True

    async def delete(self, key):
        self.store.pop(key, None)
        return 1

    async def publish(self, channel, payload):
        self.published.append(payload)
        return 1


class LatchEngine(PolicyEngineCore):
    async def _async_audit_log(self, *args, **kwargs):
        # Audit persistence is orthogonal to trigger semantics.
        return None


def make_policy(duration_sec=5, policy_id="pol_heat_01"):
    return PolicyModel(
        id=policy_id,
        name="sustained_heat",
        type="obligation",
        priority=50,
        enabled=True,
        scope=[],
        event_trigger={"type": "device_event", "spec": {"type": "telemetry"}},
        conditions=[{
            "operator": OperatorEnum.AND,
            "duration_sec": duration_sec,
            "predicates": [
                {"target": "temperature", "operator": OperatorEnum.GT, "value": 24.0}
            ],
        }],
        actions=[{
            "type": "device_command",
            "target": "hvac.damper_main",
            "params": {"command": "open"},
        }],
    )


def make_event(timestamp, temperature=30.0):
    return {
        "id": f"evt_{timestamp}",
        "type": "telemetry",
        "source": "sensor.zone1",
        "epoch_ts": timestamp,
        "payload": {"temperature": temperature},
    }


async def run_events(policy, events, store=None):
    redis = FakeRedis(store)
    engine = LatchEngine(db=None, redis_client=redis, use_cache=True)
    PolicyEngineCore._cached_policies = [policy]
    outcomes = []
    try:
        for event in events:
            response = await engine.process_event(event)
            outcomes.append(response["results"][0]["status"])
    finally:
        PolicyEngineCore._cached_policies = None
    return redis, outcomes


def test_duration_policy_emits_once_per_continuous_episode():
    events = [
        make_event(100),            # timer starts
        make_event(102),            # still pending
        make_event(105),            # elapsed 5 s -> emit and latch
        make_event(106),            # sustained: must not re-emit
        make_event(110),            # sustained: must not re-emit
        make_event(112),            # sustained: must not re-emit
        make_event(115, 19.0),      # condition fails -> reset and re-arm
        make_event(116),            # new episode starts
        make_event(121),            # elapsed 5 s -> emit again
    ]
    redis, outcomes = asyncio.run(run_events(make_policy(5), events))

    assert len(redis.published) == 2, redis.published
    assert outcomes.count("success") == 2
    assert outcomes.count("already_fired") == 3
    assert outcomes[6] == "condition_failed"


def test_latch_survives_a_long_sustained_violation():
    # Thirty seconds of continuous violation against a 5 s policy: exactly one
    # command, regardless of event rate.
    events = [make_event(100 + offset) for offset in range(0, 31, 1)]
    redis, outcomes = asyncio.run(run_events(make_policy(5), events))

    assert len(redis.published) == 1, redis.published
    assert outcomes.count("success") == 1
    # Events 100-104 start/accumulate the timer; 105 emits; every later event is latched.
    assert outcomes.count("pending_duration") == 5
    assert outcomes.count("already_fired") == 25


def test_zero_duration_policy_remains_stateless():
    events = [make_event(200), make_event(201), make_event(202)]
    redis, _ = asyncio.run(run_events(make_policy(0), events))

    assert len(redis.published) == 3


def test_epoch_zero_is_a_valid_timestamp():
    events = [make_event(0), make_event(2), make_event(5)]
    redis, outcomes = asyncio.run(run_events(make_policy(5), events))

    assert outcomes == ["pending_duration", "pending_duration", "success"]
    assert len(redis.published) == 1


def test_legacy_bare_timestamp_is_read_then_latched():
    key = "policy_state:pol_heat_01:sensor.zone1"
    store = {key: b"100.0"}  # redis-py returns bytes by default
    redis, outcomes = asyncio.run(
        run_events(make_policy(5), [make_event(105), make_event(106)], store)
    )

    assert outcomes == ["success", "already_fired"]
    assert len(redis.published) == 1
    assert str(redis.store[key]).startswith("fired:")


def test_missing_attribute_leaves_timer_unchanged_kleene_three_valued():
    # Partial payload (e.g. heartbeat without "temperature") evaluates to Unknown
    # and must neither start nor reset an active duration timer (Review C8).
    heartbeat = {
        "id": "evt_hb",
        "type": "telemetry",
        "source": "sensor.zone1",
        "epoch_ts": 103,
        "payload": {"battery_pct": 95},
    }
    events = [
        make_event(100, 30.0),      # timer starts at t=100
        heartbeat,                  # t=103: missing "temperature" -> Unknown (no reset!)
        make_event(105, 30.0),      # t=105: elapsed 5 s -> fires!
        heartbeat,                  # t=106: missing "temperature" -> Unknown (latch preserved!)
        make_event(107, 30.0),      # t=107: still latched -> must not re-fire
    ]
    redis, outcomes = asyncio.run(run_events(make_policy(5), events))

    assert outcomes == [
        "pending_duration",
        "unknown_attribute",
        "success",
        "unknown_attribute",
        "already_fired",
    ]
    assert len(redis.published) == 1


def test_suppressed_duration_policy_is_unlatched_and_fires_once_conflict_clears():
    # Duration policy (priority 50, duration 5s) + immediate override policy (priority 90)
    # targeting the same actuator "hvac.damper_main".
    # At t=100, temperature=30 starts the 5s timer.
    # At t=105, temperature=30 AND smoke=True: both trigger, priority 90 wins,
    # priority 50 is suppressed and must NOT remain permanently latched!
    # At t=106, temperature=30 AND smoke=False: priority 50 can now fire!
    dur_policy = make_policy(5, policy_id="pol_dur_50")
    override_policy = PolicyModel(
        id="pol_override_90",
        name="smoke_override",
        type="obligation",
        priority=90,
        enabled=True,
        scope=[],
        event_trigger={"type": "device_event", "spec": {"type": "telemetry"}},
        conditions=[{
            "operator": OperatorEnum.AND,
            "duration_sec": 0,
            "predicates": [
                {"target": "smoke", "operator": OperatorEnum.EQ, "value": True}
            ],
        }],
        actions=[{
            "type": "device_command",
            "target": "hvac.damper_main",
            "params": {"command": "close_emergency"},
        }],
    )

    events = [
        {"id": "e1", "type": "telemetry", "source": "sensor.zone1", "epoch_ts": 100, "payload": {"temperature": 30.0, "smoke": False}},
        {"id": "e2", "type": "telemetry", "source": "sensor.zone1", "epoch_ts": 105, "payload": {"temperature": 30.0, "smoke": True}},
        {"id": "e3", "type": "telemetry", "source": "sensor.zone1", "epoch_ts": 106, "payload": {"temperature": 30.0, "smoke": False}},
        {"id": "e4", "type": "telemetry", "source": "sensor.zone1", "epoch_ts": 107, "payload": {"temperature": 30.0, "smoke": False}},
    ]

    async def _run():
        redis = FakeRedis()
        engine = LatchEngine(db=None, redis_client=redis, use_cache=True)
        PolicyEngineCore._cached_policies = [override_policy, dur_policy]
        res_list = []
        try:
            for ev in events:
                res_list.append(await engine.process_event(ev))
        finally:
            PolicyEngineCore._cached_policies = None
        return redis, res_list

    redis, res_list = asyncio.run(_run())
    # e1: dur_policy pending_duration
    # e2: override_policy success, dur_policy suppressed_conflict (and unlatched!)
    # e3: override_policy condition_failed, dur_policy fires (success) and latches!
    # e4: dur_policy already_fired
    e3_statuses = {r["policy_id"]: r["status"] for r in res_list[2]["results"]}
    e4_statuses = {r["policy_id"]: r["status"] for r in res_list[3]["results"]}
    assert e3_statuses["pol_dur_50"] == "success"
    assert e4_statuses["pol_dur_50"] == "already_fired"
    assert len(redis.published) == 2


