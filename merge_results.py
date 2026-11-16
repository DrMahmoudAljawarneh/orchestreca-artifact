"""Merge the post-instrumentation-fix re-measurement into ablation_results.json.

Run after ``experiment_ablation.py`` (headline and uncached sessions),
``sweep_arrival_rate.py`` and the A1 utilization run.  Paths are relative to
this file, so run it from anywhere:  ``python merge_results.py``.

Sources (all measured with the dedicated telemetry publisher):
  * ``ablation_results_headline_clean.json`` -- full/stream/no_duration at
    N=15, no_conflict/no_audit/minimal at N=5, plus both Node-RED baselines.
    A plain ``ablation_results_headline.json`` is accepted as a fallback, so an
    external reproducer can use the output name it prefers.
  * ``ablation_results_uncached_clean.json`` -- uncached at N=5, separate
    session because its super-saturated trials hold the stack for a long drain.
    ``ablation_results_uncached.json`` is accepted as a fallback.
  * ``a2_sweep.json`` -- 3 trials per rate for OrchestrECA and both Node-RED
    flows; becomes ``lambda_sweep`` and ``nodered_rate_sweep.json``.
  * ``utilization_results.json`` -- A1 CPU/RSS re-measurement at 50 RPS.

The previous merged file is copied to ``ablation_results_prev.json``.
"""
from __future__ import annotations

import json
from pathlib import Path

BASE = Path(__file__).resolve().parent
HEADLINE_CANDIDATES = (
    "ablation_results_headline_clean.json",
    "ablation_results_headline.json",
)
UNCACHED_CANDIDATES = (
    "ablation_results_uncached_clean.json",
    "ablation_results_uncached.json",
)
SWEEP = "a2_sweep.json"
UTILIZATION = "utilization_results.json"


def load(name: str) -> dict:
    return json.loads((BASE / name).read_text())


def load_first(candidates: tuple[str, ...], label: str) -> tuple[dict, str]:
    for name in candidates:
        if (BASE / name).exists():
            return load(name), name
    expected = " or ".join(str(BASE / name) for name in candidates)
    raise SystemExit(f"missing {label}: expected {expected}")


def main() -> None:
    current = BASE / "ablation_results.json"
    if current.exists():
        previous = load("ablation_results.json")
        (BASE / "ablation_results_prev.json").write_text(json.dumps(previous, indent=2))

    headline, headline_name = load_first(HEADLINE_CANDIDATES, "headline session")
    uncached, uncached_name = load_first(UNCACHED_CANDIDATES, "uncached session")
    a2 = load(SWEEP)
    utilization = load(UTILIZATION)

    for payload, name in ((headline, headline_name), (uncached, uncached_name)):
        if not payload.get("complete"):
            raise SystemExit(f"{name} is incomplete; refusing to merge")

    merged = {
        "complete": True,
        "meta": dict(headline.get("meta", {})),
        "trials": headline["trials"] + uncached["trials"],
        "nodered": headline.get("nodered", []),
        "nodered_stateful": headline.get("nodered_stateful", []),
        "lambda_sweep": [],
        "utilization": utilization,
    }

    meta = merged["meta"]
    meta["configs"] = sorted({trial["config"] for trial in merged["trials"]})
    meta["headline_run_at"] = headline.get("meta", {}).get("started_at")
    meta["uncached_run_at"] = uncached.get("meta", {}).get("started_at")
    meta["a2_sweep_at"] = a2.get("started_at")
    meta["headline_source"] = headline_name
    meta["uncached_source"] = uncached_name
    meta["measurement_note"] = (
        "All measurements use separate telemetry-publisher and command-recorder "
        "MQTT clients (the pre-fix shared client inflated E2E latency by up to "
        "one inter-arrival interval). full/stream/no_duration at N=15 and "
        "no_conflict/no_audit/minimal at N=5 are from the headline session; "
        "uncached is a separate N=5 session; lambda_sweep is 3 trials per rate; "
        "utilization is the A1 re-measurement at 50 RPS."
    )

    eca = sorted(a2["aggregates"]["eca"], key=lambda item: item["rate_hz"])
    merged["lambda_sweep"] = [
        {
            "config": "full",
            "rate_hz": row["rate_hz"],
            "actual_rate_hz": row["rate_hz"],
            "n_events": row["n_events"],
            "sweep_rate_hz": row["rate_hz"],
            "trials_averaged": row["n"],
            "trial_mean_ms": row["mean_ms_all"],
            "trial_median_ms": row["median_of_trial_means_ms"],
            "drain_seconds": row["drain_seconds"],
            "commands": {
                "latency_ms": {
                    "all_e2e": {"mean": row["mean_ms"], "p95": row["p95_ms"]},
                    "primary_e2e": {
                        "mean": row["primary_mean_ms"],
                        "p95": row["primary_p95_ms"],
                    },
                },
                "commands_total": row["commands"],
                "primary_commands": row["primary_commands"],
                "expected_primary_commands": row["expected_primary_commands"],
            },
            "server": {"mu_events_s": row["mu_events_s"], "rho": row["rho"]},
        }
        for row in eca
    ]

    def rows(system: str) -> list[dict]:
        return [
            {
                "rate_hz": row["rate_hz"],
                "n_events": row["n_events"],
                "mean_ms": row["mean_ms"],
                "median_ms": row.get("median_of_trial_means_ms"),
                "p95_ms": row["p95_ms"],
                "primary_mean_ms": row["primary_mean_ms"],
                "primary_p95_ms": row["primary_p95_ms"],
                "mean_ms_all": row["mean_ms_all"],
                "drain_seconds": row["drain_seconds"],
                "trials": row["n"],
            }
            for row in sorted(a2["aggregates"][system], key=lambda item: item["rate_hz"])
        ]

    merged["nodered_sweep"] = rows("nodered")
    merged["nodered_sweep_stateful"] = rows("nodered_stateful")

    current.write_text(json.dumps(merged, indent=2))

    nodered = {
        "note": (
            "A2 arrival-rate sweep on the current build with the dedicated "
            "telemetry publisher: 3 trials per rate, 60-event warm-up, same "
            "stack as the headline run."
        ),
        "measurements": rows("nodered"),
        "measurements_stateful": rows("nodered_stateful"),
    }
    (BASE / "nodered_rate_sweep.json").write_text(json.dumps(nodered, indent=2))

    print("configs:", meta["configs"])
    print("trials:", len(merged["trials"]))
    print("nodered trials:", len(merged["nodered"]), "stateful:", len(merged["nodered_stateful"]))
    print("sweep rates:", [row["rate_hz"] for row in eca])


if __name__ == "__main__":
    main()
