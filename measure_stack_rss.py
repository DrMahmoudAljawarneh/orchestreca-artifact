"""Whole-stack working-set measurement around a 50 RPS burst.

Mirrors ``measure_utilization`` in experiment_ablation.py but samples every
service container instead of only the core engine, so the published
"full-stack RSS" figure can be checked on the current deployment: 359.1 MiB
mean / 384.0 MiB peak as shipped, of which 281.7 MiB is the executor running
under ``ts-node``.

Writes ``stack_utilization_results.json``.  Requires the same environment as
``experiment_ablation.py``.
"""
import asyncio
import json
import statistics as st
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))

import experiment_ablation as E
import ablation_workload as W

SERVICES = {
    "mosquitto": "mosquitto",
    "adapter": "go_mqtt_adapter",
    "redis": "redis",
    "core": "core_engine",
    "executor": "action_executor",
}


def cid_for(fragment: str) -> str:
    import subprocess

    out = subprocess.run(
        ["podman", "ps", "-q", "--filter", f"name={fragment}"],
        capture_output=True,
        text=True,
    ).stdout.strip()
    return out.splitlines()[0] if out else ""


async def main() -> None:
    E.compose(
        "up",
        "-d",
        "--force-recreate",
        "redis",
        "mosquitto",
        "go_mqtt_adapter",
        "action_executor",
        "core_engine",
    )
    snap = E.wait_core({})
    print("core config:", snap.get("config"))

    recorder = E.CommandRecorder(W.COMMAND_PREFIX + "#")
    recorder.start()
    publisher = E.TelemetryPublisher().start()
    samplers = {}
    for label, fragment in SERVICES.items():
        cid = cid_for(fragment)
        if not cid:
            print(f"missing container for {label}")
            continue
        sampler = E.ResourceSampler(cid)
        samplers[label] = sampler

    try:
        await E.inject(publisher.client, 200, 50.0, tag="stack-warm", sensor_topic=W.SENSOR_TOPIC)
        await E.wait_quiescence(recorder, idle=1.0, timeout=30)
        E.reset_measurement_state()
        recorder.clear()
        for sampler in samplers.values():
            sampler.start()
        injection_start = time.time()
        await E.inject(publisher.client, 1000, 50.0, tag="stack", sensor_topic=W.SENSOR_TOPIC)
        injection_end = time.time()
        await E.wait_quiescence(recorder, idle=2.0, timeout=60)
        time.sleep(2.0)
        results = {label: sampler.stop() for label, sampler in samplers.items()}
    finally:
        publisher.stop()
        recorder.stop()

    summary = {}
    total_by_wall = {}
    for label, samples in results.items():
        during = [s for s in samples if injection_start <= s["wall"] <= injection_end]
        rss = [s["rss_mib"] for s in during if s.get("rss_mib") is not None]
        anon = [s["anon_mib"] for s in during if s.get("anon_mib") is not None]
        summary[label] = {
            "rss_mean_mib": st.mean(rss) if rss else None,
            "rss_peak_mib": max(rss) if rss else None,
            "anon_mean_mib": st.mean(anon) if anon else None,
            "n": len(during),
        }
        for s in during:
            total_by_wall.setdefault(round(s["wall"] * 2) / 2, []).append(s["rss_mib"])
    totals = [sum(v) for v in total_by_wall.values() if None not in v and len(v) == len(summary)]
    payload = {
        "rate_hz": 50,
        "n_events": 1000,
        "window_seconds": injection_end - injection_start,
        "injection_start": injection_start,
        "injection_end": injection_end,
        "containers": summary,
        "stack_rss_mean_mib": st.mean(totals) if totals else None,
        "stack_rss_peak_mib": max(totals) if totals else None,
        "commands": len(recorder.snapshot()),
    }
    print(json.dumps(payload, indent=2))
    with open(BASE / "stack_utilization_results.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)


if __name__ == "__main__":
    asyncio.run(main())
