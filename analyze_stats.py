#!/usr/bin/env python3
"""Trial-level statistics for the OrchestrECA evaluation.

Reads ``ablation_results.json`` (produced by ``experiment_ablation.py``) and
reports, for each configuration and for the Node-RED baseline:

  * the per-trial E2E means,
  * the mean of trial means with a 95% Student-t confidence interval,
  * the sample standard deviation, and
  * a two-sided Mann-Whitney U test against the ``full`` configuration.

The script deliberately treats the trial, not the event, as the unit of
analysis.  With N=5 trials the intervals are wide; raise ``--trials`` in
``experiment_ablation.py`` and rerun to tighten them.

Usage:
    python3 analyze_stats.py
    python3 analyze_stats.py --input ablation_results.json --json stats.json
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path
from typing import Dict, List

try:
    from scipy.stats import mannwhitneyu, ttest_ind
except ImportError:  # pragma: no cover - scipy is optional
    mannwhitneyu = None
    ttest_ind = None

# Two-sided 95% Student-t critical values, keyed by degrees of freedom.
T_CRIT_95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571,
             6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228,
             11: 2.201, 12: 2.179, 13: 2.160, 14: 2.145, 15: 2.131,
             16: 2.120, 17: 2.110, 18: 2.101, 19: 2.093, 20: 2.086,
             25: 2.060, 30: 2.042}


def t_crit(n: int) -> float:
    """Two-sided 95% t critical value for ``n`` samples (df = n - 1)."""
    df = max(n - 1, 1)
    if df in T_CRIT_95:
        return T_CRIT_95[df]
    # nearest lower entry, falling back to the normal approximation
    for k in reversed(sorted(T_CRIT_95)):
        if k <= df:
            return T_CRIT_95[k]
    return 1.96


def summarize(values: List[float]) -> Dict[str, float]:
    n = len(values)
    mean = statistics.mean(values)
    if n > 1:
        sd = statistics.stdev(values)
        half = t_crit(n) * sd / math.sqrt(n)
    else:
        sd = 0.0
        half = float("nan")
    return {
        "n": n,
        "trial_means": [round(v, 3) for v in values],
        "mean_ms": round(mean, 3),
        "median_ms": round(statistics.median(values), 3),
        "sd_ms": round(sd, 3),
        "ci95_low_ms": round(mean - half, 3) if n > 1 else None,
        "ci95_high_ms": round(mean + half, 3) if n > 1 else None,
    }


def collect(data: dict, metric: str) -> Dict[str, List[float]]:
    groups: Dict[str, List[float]] = {}
    for trial in data.get("trials", []):
        value = trial["commands"]["latency_ms"][metric]["mean"]
        if value is None:  # censored trial (e.g. uncached produced no timed command)
            continue
        groups.setdefault(trial["config"], []).append(value)
    for trial in data.get("nodered", []):
        groups.setdefault("nodered", []).append(
            trial["commands"]["latency_ms"][metric]["mean"]
        )
    for trial in data.get("nodered_stateful", []):
        groups.setdefault("nodered_stateful", []).append(
            trial["commands"]["latency_ms"][metric]["mean"]
        )
    return groups


def cohens_d(a: List[float], b: List[float]) -> float | None:
    if len(a) < 2 or len(b) < 2:
        return None
    sa2 = statistics.variance(a)
    sb2 = statistics.variance(b)
    pooled = math.sqrt(((len(a) - 1) * sa2 + (len(b) - 1) * sb2) / (len(a) + len(b) - 2))
    if pooled == 0:
        return 0.0
    return (statistics.mean(a) - statistics.mean(b)) / pooled


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="ablation_results.json")
    parser.add_argument("--json", default="stats_summary.json")
    args = parser.parse_args()

    data = json.loads(Path(args.input).read_text())
    report: Dict[str, dict] = {}
    for metric in ("primary_e2e", "all_e2e"):
        groups = collect(data, metric)
        baseline = groups.get("full", [])
        rows = {}
        for name, values in groups.items():
            row = summarize(values)
            if name != "full" and len(values) > 1 and len(baseline) > 1:
                if mannwhitneyu is not None:
                    stat, p = mannwhitneyu(values, baseline, alternative="two-sided")
                    row["mannwhitney_u_vs_full"] = {
                        "u": float(stat),
                        "p": round(float(p), 4),
                    }
                if ttest_ind is not None:
                    t_res = ttest_ind(baseline, values, equal_var=False)
                    row["welch_t_vs_full"] = {
                        "t": round(float(t_res.statistic), 3),
                        "p": round(float(t_res.pvalue), 4),
                    }
                d_val = cohens_d(baseline, values)
                if d_val is not None:
                    row["cohens_d_vs_full"] = round(d_val, 3)
            rows[name] = row
        report[metric] = rows

    Path(args.json).write_text(json.dumps(report, indent=2) + "\n")

    print(f"Wrote {args.json}\n")
    for metric, rows in report.items():
        print(f"== {metric} (trial-level mean, 95% t-CI) ==")
        print(f"{'config':16s} {'n':>2s} {'mean':>10s} {'median':>10s} {'sd':>9s} {'95% CI':>22s}  t_p      U_p      d")
        for name, row in rows.items():
            ci = ""
            if row["ci95_low_ms"] is not None:
                ci = f"[{row['ci95_low_ms']:.2f}, {row['ci95_high_ms']:.2f}]"
            p_u = row.get("mannwhitney_u_vs_full", {}).get("p", "-")
            p_t = row.get("welch_t_vs_full", {}).get("p", "-")
            d_v = row.get("cohens_d_vs_full", "-")
            print(f"{name:16s} {row['n']:>2d} {row['mean_ms']:>10.3f} {row['median_ms']:>10.3f} "
                  f"{row['sd_ms']:>9.3f} {ci:>22s}  {str(p_t):<8s} {str(p_u):<8s} {d_v}")
        print()


if __name__ == "__main__":
    main()
