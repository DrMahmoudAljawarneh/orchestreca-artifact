#!/usr/bin/env python3
"""Render the measurement figures from ``ablation_results.json``.

    python plot_ablation.py [--results ablation_results.json] [--outdir .]

Writes ``ablation_overhead``, ``comparison_latency``, ``fig2_utilization`` and
``fig4_latency`` (PDF + PNG) into ``--outdir`` (the repository root by default).
"""

from __future__ import annotations

import argparse
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["DejaVu Sans", "Arial", "Helvetica"],
    "font.size": 7.5,
    "axes.titlesize": 8.0,
    "axes.labelsize": 7.5,
    "xtick.labelsize": 7.0,
    "ytick.labelsize": 7.0,
    "legend.fontsize": 7.0,
    "axes.linewidth": 0.6,
    "lines.linewidth": 1.1,
    "lines.markersize": 3.5,
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
})

BASE = Path(__file__).resolve().parent
PHASES = ["lookup_ns", "eval_ns", "conflict_ns", "dispatch_ns"]
PHASE_LABELS = {
    "lookup_ns": "policy lookup",
    "eval_ns": "evaluation + temporal state",
    "conflict_ns": "conflict arbitration",
    "dispatch_ns": "action dispatch",
}
COLORS = {
    "full": "#1d3557",
    "stream": "#264653",
    "no_duration": "#457b9d",
    "no_conflict": "#2a9d8f",
    "no_audit": "#e9c46a",
    "minimal": "#f4a261",
    "uncached": "#e63946",
    "nodered": "#6c757d",
    "nodered_stateful": "#9b5de5",
}


def load(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text())


def mean_or_none(values: List[Optional[float]]) -> Optional[float]:
    clean = [v for v in values if v is not None]
    return statistics.mean(clean) if clean else None


def stdev_or_zero(values: List[Optional[float]]) -> float:
    clean = [v for v in values if v is not None]
    return statistics.stdev(clean) if len(clean) > 1 else 0.0


def grouped_trials(data: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for trial in data.get("trials", []):
        groups[trial["config"]].append(trial)
    return groups


def primary_stats(trials: List[Dict[str, Any]]) -> Dict[str, Optional[float]]:
    means = [t["commands"]["latency_ms"]["primary_e2e"]["mean"] for t in trials]
    p95s = [t["commands"]["latency_ms"]["primary_e2e"]["p95"] for t in trials]
    return {
        "mean": mean_or_none(means),
        "mean_stdev": stdev_or_zero(means),
        "p95": mean_or_none(p95s),
        "trials": len(trials),
    }


def phase_stats(trials: List[Dict[str, Any]]) -> Dict[str, Optional[float]]:
    out: Dict[str, Optional[float]] = {}
    for phase in PHASES:
        out[phase] = mean_or_none([t["server"][phase]["mean_ms"] for t in trials if t.get("server")])
    out["total_ns"] = mean_or_none([t["server"]["total_ns"]["mean_ms"] for t in trials if t.get("server")])
    return out


def plot_ablation(data: Dict[str, Any], outdir: Path) -> None:
    groups = grouped_trials(data)
    order = [c for c in ["full", "no_duration", "no_conflict", "no_audit", "minimal", "uncached"] if c in groups]
    if not order:
        return

    fig, (ax_phase, ax_e2e) = plt.subplots(1, 2, figsize=(12, 4.6), dpi=300)

    x = range(len(order))
    bottom = [0.0] * len(order)
    for phase in PHASES:
        values = [phase_stats(groups[c]).get(phase) or 0.0 for c in order]
        ax_phase.bar(
            x,
            values,
            bottom=bottom,
            label=PHASE_LABELS[phase],
            color={"lookup_ns": "#8ecae6", "eval_ns": "#219ebc", "conflict_ns": "#023047", "dispatch_ns": "#ffb703"}[phase],
            edgecolor="white",
            linewidth=0.6,
        )
        bottom = [b + v for b, v in zip(bottom, values)]

    ax_phase.set_xticks(list(x))
    ax_phase.set_xticklabels(order, rotation=20, ha="right", fontsize=8)
    ax_phase.set_ylabel("Mean server processing time (ms/event)")
    ax_phase.set_title("(a) Per-event cost decomposition", fontsize=10, fontweight="bold")
    ax_phase.grid(axis="y", linestyle="--", alpha=0.35)
    ax_phase.legend(fontsize=7, frameon=True, loc="upper left")

    means = []
    errors = []
    for config in order:
        stats = primary_stats(groups[config])
        means.append(stats["mean"] or 0.0)
        errors.append(stats["mean_stdev"] or 0.0)
    ax_e2e.bar(
        x,
        means,
        yerr=errors,
        capsize=3,
        color=[COLORS.get(c, "#333333") for c in order],
        alpha=0.85,
        edgecolor="white",
    )
    for index, value in enumerate(means):
        ax_e2e.text(index, value, f"{value:.2f}", ha="center", va="bottom", fontsize=7)

    nodered = data.get("nodered", [])
    if nodered:
        nr_mean = mean_or_none([t["commands"]["latency_ms"]["primary_e2e"]["mean"] for t in nodered])
        if nr_mean is not None:
            ax_e2e.axhline(nr_mean, color=COLORS["nodered"], linestyle="--", linewidth=1.2, label=f"Node-RED ({nr_mean:.2f} ms)")
            ax_e2e.legend(fontsize=7, frameon=True)

    ax_e2e.set_xticks(list(x))
    ax_e2e.set_xticklabels(order, rotation=20, ha="right", fontsize=8)
    ax_e2e.set_ylabel("Primary actuator E2E latency (ms)")
    ax_e2e.set_title("(b) Measured end-to-end latency", fontsize=10, fontweight="bold")
    ax_e2e.grid(axis="y", linestyle="--", alpha=0.35)

    fig.tight_layout()
    target = outdir / "ablation_overhead.png"
    fig.savefig(target, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"wrote {target}")


def plot_comparison(data: Dict[str, Any], outdir: Path) -> None:
    groups = grouped_trials(data)
    fig, (ax_trace, ax_queue) = plt.subplots(1, 2, figsize=(7.16, 2.6), dpi=300)

    # -- (a) per-command trace at 100 RPS --------------------------------
    # Primary-policy traces contain one point per episode (44), whereas the
    # stateless Node-RED trace contains one per command (871).  Plotting the
    # command percentile puts both on a common axis.  Use the trial whose
    # mean is closest to the median across trials as the representative one.
    def representative_trace(trials: List[Dict[str, Any]]) -> List[float]:
        candidates = []
        for trial in trials:
            trace = trial["commands"].get("latency_trace_primary_ms") or []
            if trace:
                candidates.append(trace)
        if not candidates:
            return []
        means = [statistics.mean(trace) for trace in candidates]
        target = statistics.median(means)
        return min(candidates, key=lambda trace: abs(statistics.mean(trace) - target))

    plotted = False
    series = [
        ("uncached", groups.get("uncached", []), "OrchestrECA (uncached DB)"),
        ("full", groups.get("full", []), "OrchestrECA (cached)"),
        ("stream", groups.get("stream", []), "OrchestrECA (durable stream)"),
    ]
    for config, trials, label in series:
        trace = representative_trace(trials)
        if not trace:
            continue
        xs = [100.0 * i / max(len(trace) - 1, 1) for i in range(len(trace))]
        ax_trace.plot(
            xs,
            trace,
            marker=".",
            linestyle="none",
            markersize=3.5,
            alpha=0.7,
            color=COLORS.get(config, "#333333"),
            label=label,
        )
        plotted = True

    nodered = data.get("nodered", [])
    trace = representative_trace(nodered)
    if trace:
        xs = [100.0 * i / max(len(trace) - 1, 1) for i in range(len(trace))]
        ax_trace.plot(
            xs,
            trace,
            marker=".",
            linestyle="none",
            markersize=2.8,
            alpha=0.45,
            color=COLORS["nodered"],
            label="Node-RED (stateless)",
        )
        plotted = True

    nodered_stateful = data.get("nodered_stateful", [])
    trace_st = representative_trace(nodered_stateful)
    if trace_st:
        xs = [100.0 * i / max(len(trace_st) - 1, 1) for i in range(len(trace_st))]
        ax_trace.plot(
            xs,
            trace_st,
            marker="x",
            linestyle="none",
            markersize=3.2,
            alpha=0.75,
            color=COLORS["nodered_stateful"],
            label="Node-RED (stateful 8-pol)",
        )
        plotted = True

    ax_trace.set_xlabel("Command percentile within 100 RPS run (%)")
    ax_trace.set_ylabel("E2E latency (ms, log scale)")
    ax_trace.set_xlim(-2, 102)
    ax_trace.set_yscale("log")
    ax_trace.set_title("(a) Per-command latency at 100 RPS (median trial)", fontsize=8.0, fontweight="bold")
    ax_trace.grid(True, which="both", linestyle=":", linewidth=0.5, alpha=0.5)
    if plotted:
        # The uncached curve owns the top of the panel and the other series
        # occupy the bottom decade; park the legend in the empty band between
        # them so it covers no data.
        ax_trace.legend(
            fontsize=6.2,
            frameon=True,
            framealpha=0.95,
            edgecolor="0.7",
            loc="upper right",
            bbox_to_anchor=(0.995, 0.87),
            ncol=1,
            handlelength=1.3,
            handletextpad=0.5,
            labelspacing=0.3,
            borderpad=0.4,
            markerscale=1.5,
        )

    # -- (b) mean median vs arrival rate, all engines --------------------
    sweep = data.get("lambda_sweep", [])
    if sweep:
        rates = [t.get("actual_rate_hz") or t["rate_hz"] for t in sweep]
        means = [t["commands"]["latency_ms"]["all_e2e"]["mean"] for t in sweep]
        p95s = [t["commands"]["latency_ms"]["all_e2e"]["p95"] for t in sweep]
        medians = [t.get("trial_median_ms") for t in sweep]
        ax_queue.plot(
            rates,
            means,
            marker="o",
            markersize=3.8,
            linewidth=1.2,
            color=COLORS["full"],
            label="OrchestrECA mean",
        )
        if all(m is not None for m in medians):
            ax_queue.plot(
                rates,
                medians,
                marker="o",
                markersize=3.0,
                markerfacecolor="none",
                linewidth=0.9,
                linestyle=":",
                color=COLORS["full"],
                label="OrchestrECA median",
            )
        ax_queue.plot(
            rates,
            p95s,
            marker="s",
            markersize=2.8,
            linewidth=0.8,
            linestyle="--",
            color=COLORS["full"],
            alpha=0.45,
            label="OrchestrECA P95",
        )

        # Node-RED's knee is visible in the sweep; OrchestrECA saturates
        # beyond the tested range, so the annotation says so rather than
        # extrapolating a knee.
        ax_queue.axvspan(75, 100, color=COLORS["nodered"], alpha=0.07, linewidth=0)

        nodered_sweep = data.get("nodered_sweep", [])
        if nodered_sweep:
            nr_rates = [m["rate_hz"] for m in nodered_sweep]
            nr_means = [m["mean_ms"] for m in nodered_sweep]
            ax_queue.plot(
                nr_rates,
                nr_means,
                marker="^",
                markersize=3.8,
                linewidth=1.1,
                color=COLORS["nodered"],
                label="Node-RED mean",
            )
            # Keep the label right of the legend and above the P95 spike.
            ax_queue.annotate(
                "Node-RED knee\n(75-100 RPS)",
                xy=(100, 12.9),
                xytext=(108, 78),
                fontsize=6.4,
                color=COLORS["nodered"],
                ha="left",
                va="bottom",
                linespacing=1.15,
                arrowprops=dict(arrowstyle="->", color=COLORS["nodered"], lw=0.7),
            )

        nodered_stateful_sweep = data.get("nodered_sweep_stateful", [])
        if nodered_stateful_sweep:
            nrs_rates = [m["rate_hz"] for m in nodered_stateful_sweep]
            nrs_means = [m["mean_ms"] for m in nodered_stateful_sweep]
            ax_queue.plot(
                nrs_rates,
                nrs_means,
                marker="D",
                markersize=3.2,
                linewidth=1.0,
                color=COLORS["nodered_stateful"],
                label="Node-RED 8-pol mean",
            )
        # One 150 RPS trial absorbed a host I/O stall (P95 161 ms) and lifts
        # that rate's mean; the median line shows the underlying trend.
        ax_queue.annotate(
            "one stalled trial",
            xy=(150, 9.17),
            xytext=(170, 4.6),
            fontsize=6.0,
            color=COLORS["full"],
            arrowprops=dict(arrowstyle="->", color=COLORS["full"], lw=0.7),
        )
        ax_queue.annotate(
            "OrchestrECA: no knee\nup to 225 RPS ($\\rho \\leq 0.28$)",
            xy=(225, 3.47),
            xytext=(128, 1.75),
            fontsize=7.0,
            color=COLORS["full"],
            arrowprops=dict(arrowstyle="->", color=COLORS["full"], lw=0.8),
        )

        ax_queue.set_xlim(0, 240)
        ax_queue.set_ylim(1.5, 130)
        ax_queue.set_yscale("log")
        ax_queue.set_xlabel("Arrival rate (events/s)")
        ax_queue.set_ylabel("All-command E2E latency (ms, log scale)")
        ax_queue.legend(fontsize=6.0, frameon=True, loc="upper left", handlelength=1.8)
    else:
        ax_queue.text(0.5, 0.5, "no lambda sweep in results", ha="center", va="center", transform=ax_queue.transAxes)
    ax_queue.set_title("(b) Latency vs. arrival rate (3 runs/rate)", fontsize=8.0, fontweight="bold")
    ax_queue.grid(True, which="both", linestyle=":", linewidth=0.5, alpha=0.5)

    fig.tight_layout()
    target_png = outdir / "comparison_latency.png"
    target_pdf = outdir / "fig4_latency.pdf"
    fig.savefig(target_png, dpi=300, bbox_inches="tight")
    fig.savefig(target_pdf, bbox_inches="tight")
    plt.close(fig)
    print(f"wrote {target_png} and {target_pdf}")


def _has_rss(utilization: Optional[Dict[str, Any]]) -> bool:
    if not utilization:
        return False
    return any(s.get("rss_mib") is not None for s in utilization.get("samples") or [])


def plot_utilization(data: Dict[str, Any], outdir: Path) -> None:
    utilization = data.get("utilization")
    if not utilization:
        return
    samples = utilization.get("samples") or []
    if not samples:
        return
    start = utilization["injection_start"]
    injection_end = utilization["injection_end"]
    times = [s["wall"] - start for s in samples]
    cpu = [s["cpu_pct"] for s in samples]
    rss = [s["rss_mib"] for s in samples]
    have_rss = any(v is not None for v in rss)

    fig, ax_cpu = plt.subplots(figsize=(3.5, 2.0), dpi=300)
    ax_cpu.plot(times, cpu, color="#e63946", linewidth=1.1, label="CPU %")
    ax_cpu.set_xlabel("Time relative to injection start (s)", fontsize=7.5)
    ax_cpu.set_ylabel("Container CPU (%)", color="#e63946", fontsize=7.5)
    ax_cpu.tick_params(axis="y", labelcolor="#e63946", labelsize=7.0)
    ax_cpu.tick_params(axis="x", labelsize=7.0)
    ax_cpu.grid(True, linestyle=":", linewidth=0.5, alpha=0.5)
    ax_cpu.axvspan(0, injection_end - start, color="#457b9d", alpha=0.12, label="50 RPS window")

    lines = ax_cpu.get_lines()
    labels = [line.get_label() for line in lines]
    if have_rss:
        ax_rss = ax_cpu.twinx()
        ax_rss.plot(times, rss, color="#1d3557", linewidth=1.1, label="RSS (MiB)")
        ax_rss.set_ylabel("Container RSS (MiB)", color="#1d3557", fontsize=7.5)
        ax_rss.tick_params(axis="y", labelcolor="#1d3557", labelsize=7.0)
        lines += ax_rss.get_lines()
        labels += [line.get_label() for line in ax_rss.get_lines()]

    # Both series are already colour-keyed to their y-axes, so keep the legend
    # out of the data area entirely rather than over the RSS spikes.
    ax_cpu.legend(
        lines,
        labels,
        fontsize=6.8,
        frameon=False,
        ncol=2,
        loc="lower left",
        bbox_to_anchor=(0.0, 1.005),
        handlelength=1.7,
        handletextpad=0.5,
        columnspacing=1.6,
        borderaxespad=0.0,
    )
    fig.tight_layout()
    target_png = outdir / "utilization.png"
    target_pdf = outdir / "fig2_utilization.pdf"
    fig.savefig(target_png, dpi=300, bbox_inches="tight")
    fig.savefig(target_pdf, bbox_inches="tight")
    plt.close(fig)
    print(f"wrote {target_png} and {target_pdf}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=BASE / "ablation_results.json")
    parser.add_argument("--outdir", type=Path, default=BASE)
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="plot a run that crashed before writing complete=true",
    )
    args = parser.parse_args()
    args.outdir.mkdir(parents=True, exist_ok=True)
    data = load(args.results)
    if not data.get("complete") and not args.allow_partial:
        raise SystemExit(
            f"{args.results} is incomplete (the run did not reach the end); "
            "refusing to regenerate paper figures from partial data. Rerun the "
            "harness, or pass --allow-partial."
        )
    nodered_sweep = args.results.parent / "nodered_rate_sweep.json"
    if nodered_sweep.exists():
        sweep_data = load(nodered_sweep)
        data["nodered_sweep"] = sweep_data.get("measurements", [])
        data["nodered_sweep_stateful"] = sweep_data.get("measurements_stateful", [])
        print(f"using Node-RED rate sweep from {nodered_sweep}")
    if not _has_rss(data.get("utilization")):
        # The first instrumented run had a broken ``docker stats`` parser and
        # stored null RSS values.  Prefer a dedicated re-measurement if present.
        fallback = args.results.parent / "utilization_results.json"
        if fallback.exists():
            data["utilization"] = load(fallback)
            print(f"using utilization re-measurement from {fallback}")
    plot_ablation(data, args.outdir)
    plot_comparison(data, args.outdir)
    plot_utilization(data, args.outdir)


if __name__ == "__main__":
    main()
