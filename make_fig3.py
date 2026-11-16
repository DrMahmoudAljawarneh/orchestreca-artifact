#!/usr/bin/env python3
"""
Regenerate Fig. 3 (OrchestrECA per-event evaluation scalability) from benchmark data,
and print the numbers that the abstract, Table I, Sec. IV-D and the caption must quote.
"""
import argparse, csv, sys, math
from collections import defaultdict
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

COLORS = {1: "#1f2d4d", 5: "#2a9d8f", 10: "#e63946"}
MARKERS = {1: "o", 5: "s", 10: "^"}


def load(path):
    rows = [r for r in csv.DictReader(l for l in open(path) if l.strip() and not l.lstrip().startswith("#"))]
    if not rows:
        sys.exit("empty CSV")
    cols = set(rows[0].keys())
    data = defaultdict(dict)  # Vmax -> N -> (mean, sd, n)
    if {"time_ms", "N", "Vmax"} <= cols:
        acc = defaultdict(list)
        for r in rows:
            acc[(int(r["Vmax"]), int(r["N"]))].append(float(r["time_ms"]))
        for (v, n), xs in acc.items():
            xs = np.array(xs)
            data[v][n] = (xs.mean(), xs.std(ddof=1) if len(xs) > 1 else float("nan"), len(xs))
    elif {"mean_ms", "N", "Vmax"} <= cols:
        for r in rows:
            sd = r.get("sd_ms", "")
            data[int(r["Vmax"])][int(r["N"])] = (float(r["mean_ms"]), float(sd) if sd not in ("", None) else float("nan"), None)
    else:
        sys.exit("CSV must have columns N,Vmax,trial,time_ms or N,Vmax,mean_ms[,sd_ms]")
    return data


def ols(x, y):
    b, a = np.polyfit(x, y, 1)
    yhat = a + b * x
    r2 = 1 - ((y - yhat) ** 2).sum() / ((y - y.mean()) ** 2).sum()
    return a, b, r2


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("csv")
    ap.add_argument("--out", default="fig3_scalability")
    ap.add_argument("--preview", default=None, help="watermark text (use for non-measurement data)")
    args = ap.parse_args()
    data = load(args.csv)

    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 7.5, "axes.titlesize": 8,
                         "axes.labelsize": 7.5, "legend.fontsize": 7, "xtick.labelsize": 7,
                         "ytick.labelsize": 7, "axes.linewidth": 0.6, "pdf.fonttype": 42})
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(3.43, 3.98), sharex=True,
                                   gridspec_kw={"height_ratios": [1.35, 1], "hspace": 0.12})
    report = []
    max_per = 0.0
    max_time = 0.0
    for v in sorted(data):
        Ns = np.array(sorted(data[v]))
        m = np.array([data[v][n][0] for n in Ns])
        sd = np.array([data[v][n][1] for n in Ns])
        a, b, r2 = ols(Ns, m)
        c = COLORS.get(v, None)
        max_time = max(max_time, float(np.max(m + np.nan_to_num(sd))))
        ax1.errorbar(Ns, m, yerr=np.nan_to_num(sd), fmt=MARKERS.get(v, "o") + "-", color=c, ms=3.2, lw=1.1,
                     capsize=2, elinewidth=0.8,
                     label=fr"$V_{{\max}}={v}$: {b*1e3:.2f} $\mu$s/policy, $R^2$={r2:.3f}")
        xx = np.linspace(0, Ns.max(), 50)
        ax1.plot(xx, np.maximum(0.0, a + b * xx), "--", color=c, lw=0.7, alpha=0.8)
        per = m / Ns * 1e3  # us per policy
        per_sd = np.nan_to_num(sd) / Ns * 1e3
        max_per = max(max_per, float(np.max(per + per_sd)))
        ax2.errorbar(Ns, per, yerr=per_sd, fmt=MARKERS.get(v, "o") + "-", color=c, ms=3.2, lw=1.1,
                     capsize=2, elinewidth=0.8)
        a5, b5, r25 = ols(Ns[:-1], m[:-1]) if len(Ns) > 3 else (a, b, r2)
        pred_max = a5 + b5 * Ns[-1]
        report.append((v, Ns, m, sd, a, b, r2, b5, r25, pred_max))

    ax1.set_ylabel(r"Eval. time $T(N)$ (ms)")
    ax1.set_ylim(0, max_time * 1.33)
    ax1.grid(True, ls=":", lw=0.5, alpha=0.7)
    ax1.legend(loc="upper left", frameon=True, framealpha=0.95, handlelength=2.2)
    ax1.text(0.99, 0.03, "(a)", transform=ax1.transAxes, ha="right", va="bottom", fontweight="bold")
    ax2.set_ylabel(r"$T(N)/N$ ($\mu$s/policy)")
    ax2.set_xlabel(r"Number of active policies $N$")
    ax2.set_ylim(0, max_per * 1.22)
    ax2.grid(True, ls=":", lw=0.5, alpha=0.7)
    ax2.text(0.99, 0.94, "(b)  flat = linear in N", transform=ax2.transAxes, ha="right", va="top", fontweight="bold")
    ax2.set_xlim(-20, max(max(d) for d in data.values()) * 1.03)
    if args.preview:
        for ax in (ax1, ax2):
            ax.text(0.5, 0.5, args.preview, transform=ax.transAxes, ha="center", va="center",
                    fontsize=9, color="red", alpha=0.25, rotation=18, fontweight="bold", wrap=True)
    # Tight crop with a small pad gives the paper's 473 x 523 px column at 150 dpi.
    fig.savefig(args.out + ".pdf", bbox_inches="tight", pad_inches=0.03)
    fig.savefig(args.out + ".png", dpi=300, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)

    # Numbers for the abstract, Table I, Section IV-D and the figure caption.
    print("\n=== numbers to quote (abstract, Table I, Sec. IV-D, Fig. 3) ===")
    for v, Ns, m, sd, a, b, r2, b5, r25, pred in report:
        sdtxt = "" if math.isnan(float(sd[-1])) else f" +/- {sd[-1]:.3f}"
        print(f"Vmax={v:>2}: T(N={Ns[0]})={m[0]:.3f} ms; "
              f"T(N={Ns[-1]})={m[-1]:.3f}{sdtxt} ms; slope={b*1e3:.2f} us/policy; "
              f"intercept={a:.3f} ms; R^2={r2:.4f}")
        ratio = m[-1] / pred if pred > 0 else float("nan")
        flag = "LINEAR" if r2 >= 0.99 and 0.85 <= ratio <= 1.15 else "NOT LINEAR at the largest N"
        print(f"          fit on N<{Ns[-1]}: slope={b5*1e3:.2f} us/policy, R^2={r25:.4f}; "
              f"extrapolated T({Ns[-1]})={pred:.3f} ms vs measured {m[-1]:.3f} ms "
              f"(x{ratio:.2f}) -> {flag}")


if __name__ == "__main__":
    main()
