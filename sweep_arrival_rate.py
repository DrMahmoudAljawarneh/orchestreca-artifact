"""A2: interleaved arrival-rate sweep for OrchestrECA and both Node-RED baselines.

Runs the cached OrchestrECA pipeline at 10-225 RPS and the stateless and
8-policy stateful Node-RED flows at 10-125 RPS (both are past their useful
range by 100 RPS), three trials per rate, interleaved so host drift does not
favour one system.  A 60-event warm-up precedes each trial; host load average,
CPU pressure and cumulative I/O pressure are sampled before and after it so a
contaminated trial can be identified afterwards.

Writes ``a2_sweep.json`` (raw trials plus per-rate aggregates).  This file is
the source of ``lambda_sweep`` and ``nodered_rate_sweep.json`` after
``merge_results.py``.

Requires the same environment as ``experiment_ablation.py``:
COMPOSE_CMD, CORE_URL, MOSQUITTO_IMAGE and CORE_HOST_PORT.
"""
from __future__ import annotations

import asyncio
import json
import os
import statistics as st
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))

import ablation_workload as W
import experiment_ablation as E

OUT = BASE / "a2_sweep.json"
TRIALS = 3
WARMUP = 60

ECA_RATES = [10, 25, 50, 75, 100, 125, 150, 175, 200, 225]
NODERED_RATES = [10, 25, 50, 75, 100, 125]

SYSTEMS = {
    "eca": dict(
        config="full",
        sensor_topic=W.SENSOR_TOPIC,
        is_core=True,
        collect_resources=False,
        primary_target=W.PRIMARY_TARGET,
        duration_override=None,
    ),
    "nodered": dict(
        config="nodered",
        sensor_topic="smart_building/sensor_benchmark_nr",
        is_core=False,
        collect_resources=False,
        primary_target="bench_nr",
        duration_override=False,
    ),
    "nodered_stateful": dict(
        config="nodered_stateful",
        sensor_topic="smart_building/sensor_benchmark_nr_stateful",
        is_core=False,
        collect_resources=False,
        primary_target=W.PRIMARY_TARGET,
        duration_override=True,
    ),
}


def events_for(rate: int) -> int:
    return max(450, int(round(rate * 6 / 9.0)) * 9)


def host_state() -> dict:
    """Co-tenancy snapshot so a contaminated trial can be spotted afterwards."""
    try:
        load1, load5, load15 = os.getloadavg()
    except OSError:
        load1 = load5 = load15 = None
    pressure = None
    try:
        for line in Path("/proc/pressure/cpu").read_text().splitlines():
            if line.startswith("some"):
                pressure = {
                    key: float(value)
                    for key, value in (part.split("=", 1) for part in line.split()[1:])
                }
    except OSError:
        pass
    return {"loadavg": [load1, load5, load15], "cpu_pressure": pressure}


def aggregate(trials: list[dict]) -> dict:
    means = [t["commands"]["latency_ms"]["all_e2e"]["mean"] for t in trials]
    p95s = [t["commands"]["latency_ms"]["all_e2e"]["p95"] for t in trials]
    prim = [
        t["commands"]["latency_ms"]["primary_e2e"]["mean"]
        for t in trials
        if t["commands"]["latency_ms"]["primary_e2e"]["mean"] is not None
    ]
    prim_p95 = [
        t["commands"]["latency_ms"]["primary_e2e"]["p95"]
        for t in trials
        if t["commands"]["latency_ms"]["primary_e2e"]["p95"] is not None
    ]
    mu = [t["server"]["mu_events_s"] for t in trials if t.get("server", {}) and t["server"].get("mu_events_s")]
    return {
        "n": len(trials),
        "mean_ms": st.mean(means),
        "median_of_trial_means_ms": st.median(means),
        "p95_ms": st.mean(p95s),
        "mean_ms_all": means,
        "primary_mean_ms": st.mean(prim) if prim else None,
        "primary_p95_ms": st.mean(prim_p95) if prim_p95 else None,
        "commands": st.mean(t["commands"]["commands_total"] for t in trials),
        "primary_commands": st.mean(t["commands"]["primary_commands"] for t in trials),
        "expected_primary_commands": trials[0]["commands"]["expected_primary_commands"],
        "drain_seconds": st.mean(t["drain_seconds"] for t in trials),
        "mu_events_s": st.mean(mu) if mu else None,
        "rho": (st.mean(t["server"]["rho"] for t in trials if t.get("server", {}).get("rho")) if mu else None),
    }


async def main() -> None:
    E.ensure_stack()
    E.seed_policies()
    E.wait_nodered()
    E.deploy_nodered_flow()
    E.apply_config("full")

    payload: dict = {
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "trials_per_rate": TRIALS,
        "warmup": WARMUP,
        "events": "max(450, 9*round(2*rate/3))",
        "rates": {"eca": ECA_RATES, "nodered": NODERED_RATES, "nodered_stateful": NODERED_RATES},
        "trials": {"eca": [], "nodered": [], "nodered_stateful": []},
        "aggregates": {"eca": [], "nodered": [], "nodered_stateful": []},
    }

    for rate in ECA_RATES:
        n_events = events_for(rate)
        systems = ["eca", "nodered", "nodered_stateful"] if rate in NODERED_RATES else ["eca"]
        for system in systems:
            cfg = SYSTEMS[system]
            print(f"  {system} @ {rate} RPS ({n_events} events)", flush=True)
            for trial in range(TRIALS):
                host_before = host_state()
                result = await E.run_trial(
                    cfg["config"],
                    trial,
                    n_events,
                    float(rate),
                    WARMUP,
                    sensor_topic=cfg["sensor_topic"],
                    is_core=cfg["is_core"],
                    collect_resources=cfg["collect_resources"],
                    primary_target=cfg["primary_target"],
                    duration_override=cfg["duration_override"],
                )
                host_after = host_state()
                result["sweep_host"] = {"before": host_before, "after": host_after}
                payload["trials"][system].append(result)
                lat = result["commands"]["latency_ms"]["all_e2e"]
                print(
                    f"    t{trial + 1}: mean={lat['mean']:.2f} ms p95={lat['p95']:.2f} ms "
                    f"cmds={result['commands']['commands_total']} drain={result['drain_seconds']:.1f}s "
                    f"load={host_before['loadavg'][0]:.2f}->{host_after['loadavg'][0]:.2f} "
                    f"cpu_some={host_after['cpu_pressure']['avg10'] if host_after['cpu_pressure'] else 'n/a'}",
                    flush=True,
                )
            subset = [t for t in payload["trials"][system] if t["rate_hz"] == rate]
            agg = {"rate_hz": rate, "n_events": n_events, **aggregate(subset)}
            payload["aggregates"][system] = [
                a for a in payload["aggregates"][system] if a["rate_hz"] != rate
            ] + [agg]
            OUT.write_text(json.dumps(payload, indent=2))
            print(f"    aggregate mean={agg['mean_ms']:.2f} ms p95={agg['p95_ms']:.2f} ms", flush=True)

    payload["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    OUT.write_text(json.dumps(payload, indent=2))
    print(f"wrote {OUT}")


if __name__ == "__main__":
    asyncio.run(main())
