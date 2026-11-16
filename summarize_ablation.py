#!/usr/bin/env python3
"""Aggregate ``ablation_results.json`` into paper-ready numbers.

    python summarize_ablation.py [--results ablation_results.json]

Writes ``ablation_summary.json`` and prints a compact table.
"""

from __future__ import annotations

import argparse
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional

BASE = Path(__file__).resolve().parent
PHASES = ["lookup_ns", "eval_ns", "conflict_ns", "dispatch_ns", "total_ns"]


def mean(values: List[Optional[float]]) -> Optional[float]:
    clean = [v for v in values if v is not None]
    return statistics.mean(clean) if clean else None


def stdev(values: List[Optional[float]]) -> Optional[float]:
    clean = [v for v in values if v is not None]
    return statistics.stdev(clean) if len(clean) > 1 else (0.0 if clean else None)


def fmt(value: Optional[float], digits: int = 3) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


def aggregate(trials: List[Dict[str, Any]], is_core: bool) -> Dict[str, Any]:
    e2e_means = [t["commands"]["latency_ms"]["primary_e2e"]["mean"] for t in trials]
    primary_means = [value for value in e2e_means if value is not None]
    out: Dict[str, Any] = {
        "trials": len(trials),
        "primary_mean_ms": mean(e2e_means),
        "primary_mean_stdev_ms": stdev(e2e_means),
        "primary_median_ms": statistics.median(primary_means) if primary_means else None,
        "primary_min_ms": min(primary_means) if primary_means else None,
        "primary_max_ms": max(primary_means) if primary_means else None,
        "primary_p95_ms": mean([t["commands"]["latency_ms"]["primary_e2e"]["p95"] for t in trials]),
        "primary_completion": mean([t["commands"]["primary_completion"] for t in trials]),
        "primary_completion_within_10s": mean([t["commands"]["primary_completion_within_10s"] for t in trials]),
        "commands_total": mean([t["commands"]["commands_total"] for t in trials]),
        "commands_per_event": mean([t["commands"]["commands_per_event"] for t in trials]),
        "duplicate_primary_probes": sum(t["commands"]["duplicate_primary_probes"] for t in trials),
        "actual_rate_hz": mean([t.get("actual_rate_hz") for t in trials]),
    }
    if is_core:
        for phase in PHASES:
            out[f"{phase}_mean_ms"] = mean(
                [t["server"][phase]["mean_ms"] for t in trials if t.get("server")]
            )
        out["mu_events_s"] = mean([t["server"]["mu_events_s"] for t in trials if t.get("server")])
        out["rho"] = mean([t["server"]["rho"] for t in trials if t.get("server")])
        out["suppressed_total"] = mean(
            [t["server"]["suppressed"]["total"] for t in trials if t.get("server")]
        )
        out["cpu_pct_mean"] = mean(
            [
                t["resources"]["during"]["cpu_pct"]["mean"]
                for t in trials
                if t.get("resources") and t["resources"]["during"]["cpu_pct"]["mean"] is not None
            ]
        )
        out["rss_mib_mean"] = mean(
            [
                t["resources"]["during"]["rss_mib"]["mean"]
                for t in trials
                if t.get("resources") and t["resources"]["during"]["rss_mib"]["mean"] is not None
            ]
        )
    median = out["primary_median_ms"]
    if median and median > 0:
        out["outlier_trials"] = [
            t["trial"]
            for t in trials
            if (t["commands"]["latency_ms"]["primary_e2e"]["mean"] or 0) > 3 * median
        ]
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=BASE / "ablation_results.json")
    parser.add_argument("--out", type=Path, default=BASE / "ablation_summary.json")
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="summarize a run that crashed before writing complete=true",
    )
    args = parser.parse_args()
    data = json.loads(args.results.read_text())
    if not data.get("complete") and not args.allow_partial:
        raise SystemExit(
            f"{args.results} is incomplete (the run did not reach the end); "
            "partial trials are not safe to report. Rerun the harness, or pass "
            "--allow-partial for a diagnostic table."
        )

    groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for trial in data.get("trials", []):
        groups[trial["config"]].append(trial)

    summary: Dict[str, Any] = {
        "configs": {},
        "nodered": None,
        "nodered_stateful": None,
        "overheads": {},
        "lambda_sweep": [],
    }
    order = ["full", "stream", "no_duration", "no_conflict", "no_audit", "minimal", "uncached"]
    for config in order:
        if config in groups:
            summary["configs"][config] = aggregate(groups[config], is_core=True)

    if data.get("nodered"):
        summary["nodered"] = aggregate(data["nodered"], is_core=False)
    if data.get("nodered_stateful"):
        summary["nodered_stateful"] = aggregate(data["nodered_stateful"], is_core=False)

    utilization = data.get("utilization")
    if not utilization or not any(
        s.get("rss_mib") is not None for s in utilization.get("samples") or []
    ):
        fallback = args.results.parent / "utilization_results.json"
        if fallback.exists():
            utilization = json.loads(fallback.read_text())
    if utilization:
        samples = utilization.get("samples") or []
        injection_start = utilization.get("injection_start")
        injection_end = utilization.get("injection_end")
        during = [
            s
            for s in samples
            if injection_start is not None
            and injection_end is not None
            and injection_start <= s["wall"] <= injection_end
        ]
        rss_during = [s["rss_mib"] for s in during if s.get("rss_mib") is not None]
        summary["utilization"] = {
            "rate_hz": utilization.get("rate_hz"),
            "n_events": utilization.get("n_events"),
            "samples": len(samples),
            "cpu_pct_mean": mean([s["cpu_pct"] for s in during]),
            "cpu_pct_peak": max((s["cpu_pct"] for s in during), default=None),
            "rss_mib_mean": mean(rss_during),
            "rss_mib_peak": max(rss_during) if rss_during else None,
            "rss_mib_idle": samples[0].get("rss_mib") if samples else None,
        }

    full = summary["configs"].get("full")
    if full:
        no_duration = summary["configs"].get("no_duration")
        no_audit = summary["configs"].get("no_audit")
        minimal = summary["configs"].get("minimal")
        if no_duration:
            summary["overheads"]["duration_state_eval_ms"] = (
                (full["eval_ns_mean_ms"] or 0) - (no_duration["eval_ns_mean_ms"] or 0)
            )
        summary["overheads"]["conflict_arbitration_ms"] = full["conflict_ns_mean_ms"]
        if no_audit:
            summary["overheads"]["audit_total_ms"] = (
                (full["total_ns_mean_ms"] or 0) - (no_audit["total_ns_mean_ms"] or 0)
            )
            summary["overheads"]["note_audit"] = (
                "audit writes run in a background asyncio task, so this delta is not a "
                "request-path cost; a negative value is run-to-run noise"
            )
        if minimal:
            summary["overheads"]["full_vs_minimal_total_ms"] = (
                (full["total_ns_mean_ms"] or 0) - (minimal["total_ns_mean_ms"] or 0)
            )
            summary["overheads"]["note"] = (
                "minimal admits more actuator commands because conflict arbitration is off; "
                "use the phase decomposition for attribution"
            )

    for trial in data.get("lambda_sweep", []):
        summary["lambda_sweep"].append(
            {
                "rate_hz": trial.get("actual_rate_hz") or trial["rate_hz"],
                "n_events": trial["n_events"],
                "e2e_mean_ms": trial["commands"]["latency_ms"]["all_e2e"]["mean"],
                "e2e_p95_ms": trial["commands"]["latency_ms"]["all_e2e"]["p95"],
                "mu_events_s": trial["server"]["mu_events_s"],
                "rho": trial["server"]["rho"],
            }
        )

    args.out.write_text(json.dumps(summary, indent=2))
    print(f"wrote {args.out}\n")

    header = f"{'config':<12} {'n':>3} {'E2E mean':>9} {'median':>8} {'range':>15} {'P95 ms':>9} {'compl':>6} {'cmd/ev':>7} {'eval ms':>8} {'conf ms':>8} {'disp ms':>8} {'mu/s':>6} {'rho':>6}"
    print(header)
    print("-" * len(header))
    for config in order:
        stats = summary["configs"].get(config)
        if not stats:
            continue
        print(
            f"{config:<12} {stats['trials']:>3} "
            f"{fmt(stats['primary_mean_ms']):>9} {fmt(stats['primary_median_ms']):>8} "
            f"{fmt(stats['primary_min_ms'], 1):>7}-{fmt(stats['primary_max_ms'], 1):<8} "
            f"{fmt(stats['primary_p95_ms']):>9} "
            f"{fmt(stats['primary_completion'], 2):>6} {fmt(stats['commands_per_event'], 2):>7} "
            f"{fmt(stats.get('eval_ns_mean_ms')):>8} {fmt(stats.get('conflict_ns_mean_ms')):>8} "
            f"{fmt(stats.get('dispatch_ns_mean_ms')):>8} {fmt(stats.get('mu_events_s'), 0):>6} "
            f"{fmt(stats.get('rho'), 2):>6}"
        )

    for nr_key in ("nodered", "nodered_stateful"):
        nr = summary.get(nr_key)
        if nr:
            print(
                f"{nr_key:<16} {nr['trials']:>3} "
                f"{fmt(nr['primary_mean_ms']):>9} {fmt(nr['primary_median_ms']):>8} "
                f"{fmt(nr['primary_min_ms'], 1):>7}-{fmt(nr['primary_max_ms'], 1):<8} "
                f"{fmt(nr['primary_p95_ms']):>9} "
                f"{fmt(nr['primary_completion'], 2):>6} {fmt(nr['commands_per_event'], 2):>7}"
            )

    utilization = summary.get("utilization")
    if utilization:
        print(
            f"\nutilization ({utilization['n_events']} events at {utilization['rate_hz']} RPS, "
            f"{utilization['samples']} samples): "
            f"CPU mean {fmt(utilization['cpu_pct_mean'], 1)}%, peak {fmt(utilization['cpu_pct_peak'], 1)}%; "
            f"RSS idle {fmt(utilization['rss_mib_idle'], 1)} MiB, "
            f"mean {fmt(utilization['rss_mib_mean'], 1)} MiB, peak {fmt(utilization['rss_mib_peak'], 1)} MiB"
        )

    print("\noverheads (ms/event):")
    for key, value in summary["overheads"].items():
        if isinstance(value, (int, float)):
            print(f"  {key:<32} {value:.3f}")

    if summary["lambda_sweep"]:
        print("\nlambda sweep:")
        for row in summary["lambda_sweep"]:
            print(
                f"  {row['rate_hz']:>6.1f} RPS  n={row['n_events']:>4}  "
                f"mean={fmt(row['e2e_mean_ms']):>8} ms  p95={fmt(row['e2e_p95_ms']):>8} ms  "
                f"mu={fmt(row['mu_events_s'], 0):>5}/s  rho={fmt(row['rho'], 2)}"
            )


if __name__ == "__main__":
    main()
