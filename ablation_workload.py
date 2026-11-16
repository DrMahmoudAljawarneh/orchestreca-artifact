"""Shared definition of the measurement workload.

Both the seeding script (inside the core container) and the host-side harness
import this module so the policy set and the telemetry pattern cannot drift.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List

# Scaled temporal window.  At 100 events/s a hot run of 6 events spans 50 ms,
# comfortably above Delta t, so each run produces exactly one emission.
DELTA_T_SEC = 0.05
CYCLE_HOT = 20
CYCLE_COLD = 3

SENSOR_TOPIC = "smart_building/sensor_benchmark"
COMMAND_PREFIX = "smart_building/commands/"
PRIMARY_TARGET = "bench_hvac"
CONFLICT_TARGET = "bench_valve"

HOT_VALUE = 105.0
COLD_VALUE = 20.0

EVENT_TRIGGER = {
    "type": "device_event",
    "spec": {"type": "mqtt_device_event"},
}
SCOPE = [{"domain": "smart_building"}]
CONDITION = {
    "operator": "AND",
    "duration_sec": DELTA_T_SEC,
    "predicates": [{"target": "temperature", "operator": ">", "value": 100}],
}
IMMEDIATE_CONDITION = {
    "operator": "AND",
    "duration_sec": 0,
    "predicates": [{"target": "temperature", "operator": ">", "value": 100}],
}


def _policy(
    name: str,
    priority: int,
    target: str,
    command: str,
    duration_sec: float,
) -> Dict[str, Any]:
    condition = dict(CONDITION if duration_sec > 0 else IMMEDIATE_CONDITION)
    condition["duration_sec"] = duration_sec
    condition["predicates"] = [dict(CONDITION["predicates"][0])]
    return {
        "name": name,
        "description": "Ablation workload policy",
        "type": "obligation",
        "priority": priority,
        "enabled": True,
        "scope": [dict(SCOPE[0])],
        "event_trigger": EVENT_TRIGGER,
        "conditions": [condition],
        "actions": [
            {
                "type": "device_command",
                "target": target,
                "params": {"command": command},
            }
        ],
    }


def build_policies() -> List[Dict[str, Any]]:
    policies = [
        _policy("bench_hvac_duration", 100, "bench_hvac", "cool", DELTA_T_SEC),
        _policy("bench_zone_1_duration", 95, "bench_zone_1", "cool", DELTA_T_SEC),
        _policy("bench_zone_2_duration", 90, "bench_zone_2", "cool", DELTA_T_SEC),
        _policy("bench_zone_3_duration", 85, "bench_zone_3", "cool", DELTA_T_SEC),
        _policy("bench_zone_4_duration", 80, "bench_zone_4", "cool", DELTA_T_SEC),
        _policy("bench_damper_duration", 75, "bench_damper", "open", DELTA_T_SEC),
        _policy("bench_valve_high", 70, "bench_valve", "open", 0),
        _policy("bench_valve_low", 60, "bench_valve", "close", 0),
    ]
    return policies


def workload_value(index: int) -> float:
    """Deterministic hot/cold pattern: CYCLE_HOT hot events then CYCLE_COLD cold."""
    return HOT_VALUE if (index % (CYCLE_HOT + CYCLE_COLD)) < CYCLE_HOT else COLD_VALUE


def make_payload(index: int, probe: str, target_bytes: int = 148) -> str:
    """Serialize a telemetry payload of exactly ``target_bytes`` bytes.

    The paper documents a 148-byte normalized telemetry payload; padding keeps
    the measurement consistent with that claim without changing the fields the
    engine evaluates.
    """
    payload: Dict[str, Any] = {
        "temperature": workload_value(index),
        "probe_id": probe,
    }
    raw = json.dumps(payload, separators=(",", ":"))
    overhead = len(',"pad":""')
    pad = max(0, target_bytes - len(raw) - overhead)
    payload["pad"] = "x" * pad
    encoded = json.dumps(payload, separators=(",", ":"))
    if len(encoded) != target_bytes:
        raise ValueError(f"payload is {len(encoded)} bytes, expected {target_bytes}")
    return encoded


def cycle_start(index: int) -> int:
    cycle_len = CYCLE_HOT + CYCLE_COLD
    return index - (index % cycle_len)


def is_run_start(index: int) -> bool:
    return index % (CYCLE_HOT + CYCLE_COLD) == 0


def expected_primary_fires(n_events: int, rate_hz: float) -> int:
    """Expected primary emissions for the duration policy.

    A run fires once at the first hot event for which the elapsed processing
    window reaches Delta t.  Under paced injection that is the
    ``ceil(Delta t / interval) + 1``-th hot event; shorter partial runs do not
    fire.
    """
    if n_events <= 0 or rate_hz <= 0:
        return 0
    import math

    interval = 1.0 / rate_hz
    needed_hot = min(CYCLE_HOT, math.ceil(DELTA_T_SEC / interval) + 1)
    cycle_len = CYCLE_HOT + CYCLE_COLD
    total = 0
    for start in range(0, n_events, cycle_len):
        hot_sent = min(CYCLE_HOT, n_events - start)
        if hot_sent >= needed_hot:
            total += 1
    return total
