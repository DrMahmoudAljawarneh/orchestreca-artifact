# Reproducing the OrchestrECA evaluation

This document describes how the measurements behind the paper were produced,
using the scripts and data in this repository. Every command below was run on
the build that the committed result files come from (commit hash in the paper's
Software and Data Availability section).

Two companion documents cover the same campaign from other angles:

* `MEASUREMENT.md` — the measurement log: what each session measured, the
  instrumentation-isolation fix, and the reporting caveats.
* `README.md` — what the system is and how to run it as an application.

---

## 1. Testbed

The numbers in the paper are from a single x86-64 gateway host, not a
Raspberry Pi:

| Component | Value |
|---|---|
| CPU | Intel Core i7-8700 @ 3.20 GHz (12 logical CPUs) |
| RAM | 24 GiB |
| OS | Linux, kernel recorded per run in `meta.kernel` |
| Container runtime | Podman 5.7.0 with podman-compose 1.6.0 |
| Core / Node-RED limits | 2 vCPU and 512 MiB each (`docker-compose.yml`) |
| OrchestrECA images | `redis:7-alpine`, Mosquitto 2, `nodered/node-red:3.1`, plus locally built Go adapter, Python core, Node.js executor |

Containers use host networking only through published ports; there is no
orchestration layer and no resource autoscaling. Docker Compose works too
(`COMPOSE_CMD="docker compose"`), but the committed runs used Podman.

Host Python packages for the harness and the analysis scripts are listed in
`requirements-analysis.txt` (the application's own dependencies live in
`requirements.txt`). The committed runs used Python 3.14, `paho-mqtt` 2.2.0,
`matplotlib` 3.11.2, `numpy` 2.5.5, and `scipy` 1.18.1.

## 2. Prepare the stack

```bash
git clone https://github.com/DrMahmoudAljawarneh/orchestreca.git
cd orchestreca

python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-analysis.txt

# Optional: only needed on hosts whose AppArmor profile denies the stock
# Mosquitto binary access to its own config file (see MEASUREMENT.md).
podman build -t localhost/orchestreca_mosquitto:local deploy/mosquitto

export COMPOSE_CMD="podman compose"
export MOSQUITTO_IMAGE="localhost/orchestreca_mosquitto:local"
export CORE_HOST_PORT=8010
export CORE_URL="http://127.0.0.1:8010"

podman compose build core_engine go_mqtt_adapter action_executor
podman compose up -d
```

`CORE_HOST_PORT` only has to match `CORE_URL`; 8010 was used because 8000 was
occupied on the measurement host. Omit `MOSQUITTO_IMAGE` to use the compose
default `eclipse-mosquitto:2`. Node-RED must be reachable at
`http://127.0.0.1:1880`.

The harness seeds the policy set itself (`seed_ablation.py`) and deploys both
Node-RED flows over HTTP; do not seed or import flows manually.

The workload is deterministic: 1,000 MQTT events at 100 events/s with a
100-event warm-up, a scaled `Δt = 50 ms` duration window with 20 hot events per
run, and two policies contending for the same valve resource. Each trial is
independent; the harness resets audit state and the temporal latch between
trials.

## 3. Measurement sessions

Run the four sessions in separate processes. They are separated because the
headline session must not compete with a super-saturated drain, and because the
arrival-rate sweep replaces the core configuration between rates.

| Session | Command | Output | Wall clock |
|---|---|---|---|
| Headline (`N=15`/`N=5`) | below | `ablation_results_headline_clean.json`, `measurements/*.json` | ≈35 min |
| Uncached SQLite (`N=5`) | below | `ablation_results_uncached_clean.json`, `measurements/uncached-*.json` | ≈3 min |
| Arrival-rate sweep (3 trials/rate) | below | `a2_sweep.json`, `measurements/full-t99-*.json` | ≈25 min |
| Core CPU/RSS | below | `utilization_results.json` | ≈1 min |

Headline session — `full`, `stream` and `no_duration` at `N=15`,
`no_conflict`, `no_audit` and `minimal` at `N=5`, plus both Node-RED arms at
`N=15`:

```bash
python3 experiment_ablation.py \
  --configs full,stream,no_duration,no_conflict,no_audit,minimal \
  --headline-trials 15 --trials 5 \
  --no-lambda-sweep --no-utilization \
  --out ablation_results_headline_clean.json
```

The Node-RED baselines run unconditionally after the OrchestrECA
configurations, so this session also writes the 30 Node-RED trials that the
paper's Table VII and Figure 4 use.

Uncached SQLite arm, separate because its super-saturated trials hold the stack
for a long drain:

```bash
python3 experiment_ablation.py \
  --configs uncached --trials 5 \
  --no-lambda-sweep --no-utilization \
  --out ablation_results_uncached_clean.json
```

The harness still runs its 30 Node-RED trials in this session; `merge_results.py`
uses the headline session's Node-RED data, so these repeats are discarded.
Budget for them when estimating runtime.

Arrival-rate sweep — 3 interleaved trials per rate, 10–225 RPS for OrchestrECA
and 10–125 RPS for both Node-RED flows, 60-event warm-up:

```bash
python3 sweep_arrival_rate.py
```

Core CPU/RSS at 50 events/s for 1,000 events (`≈40 s`):

```bash
python3 experiment_ablation.py --utilization-only
```

Each raw per-event record is archived as
`measurements/<config>-t<trial>-r<rate>.json`; these are the files the paper
cites. Inspect them if you want per-event phase timings rather than per-trial
summaries.

## 4. Merge and analyse

`merge_results.py` combines the two OrchestrECA sessions with the sweep and the
utilization run, and derives `lambda_sweep` and `nodered_rate_sweep.json`:

```bash
python3 merge_results.py
```

It refuses to merge a session that did not finish (`complete` is false), and
copies the previous merged file to `ablation_results_prev.json`. The `*_clean`
names are the committed defaults; a plain `ablation_results_headline.json` /
`ablation_results_uncached.json` is accepted as a fallback, so reruns can use
other output names.

Trial-level statistics (mean of trial means, 95% Student-t CI, SD,
Mann–Whitney U and Welch tests, Cohen's d):

```bash
python3 analyze_stats.py --input ablation_results.json --json stats_summary.json
python3 summarize_ablation.py
```

Figures:

```bash
python3 plot_ablation.py --results ablation_results.json --outdir .
python3 make_fig3.py measurements/scalability_trials.csv --out fig3_scalability
```

`plot_ablation.py` writes `ablation_overhead`, `comparison_latency`,
`fig2_utilization` and `fig4_latency` as PDF + PNG. `make_fig3.py` writes
`fig3_scalability.pdf` and `.png` and prints the values quoted in the paper.
Both scripts reproduce the committed figures.

## 5. Footprint probes

Two probes back the memory numbers. Run them only when no measurement session
is active; the executor probe replaces the live executor container for its
duration and restores it on exit.

Whole five-container working set around a 50 events/s burst:

```bash
python3 measure_stack_rss.py
```

Writes `stack_utilization_results.json` (mean/peak RSS and anonymous memory per
container, plus the full-stack total).

Executor entrypoint comparison:

```bash
python3 measure_executor_memory.py tsnode     # as shipped (npm start)
python3 measure_executor_memory.py compiled   # node dist/index.js
```

Writes `executor_mem_breakdown_tsnode.json` and
`executor_mem_breakdown_compiled.json`. The as-shipped entrypoint keeps the
TypeScript compiler resident; the difference between the two files is the
compiler, not the measurement method (both use the same cgroup sampler).

The Redis-restart event-loss probe is `gap_check.py`:

```bash
python3 gap_check.py --transport stream --out gap_stream.json
python3 gap_check.py --transport pubsub --out gap_pubsub.json
```

`gap_results.json` contains the three-trial results quoted in the paper
(`stream_with_producer_retry`: 1,000/1,000 events for all three trials;
`pubsub`: 691–999 of 1,000).

## 6. Which file backs which paper item

| Paper item | Data file | Producer |
|---|---|---|
| Fig. 2 (core CPU/RSS) | `utilization_results.json` | `experiment_ablation.py --utilization-only` |
| Fig. 3 (scalability) | `measurements/scalability_trials.csv`; summary in `q1_benchmark_results.json` | `run_q1_evaluation.py`, plotted by `make_fig3.py` |
| Fig. 4 (latency CDF/queueing) | `ablation_results.json` (`trials`, `lambda_sweep`, `nodered_sweep`) | `merge_results.py` → `plot_ablation.py` |
| Table I / abstract (evaluation time, pipelining speedup) | `q1_benchmark_results.json` (`scalability`, `redis_pipelining`) | `run_q1_evaluation.py` |
| Tables VI–VII and ablation text | `ablation_results.json` + `stats_summary.json` + `ablation_summary.json` | `analyze_stats.py`, `summarize_ablation.py` |
| Core RSS 62.7–72.8 MiB | `utilization_results.json` | cgroup samples at 0.5 s |
| Full stack ≈359 MiB | `stack_utilization_results.json` | `measure_stack_rss.py` |
| Executor 281.7 / 35.4 MiB | `executor_mem_breakdown_tsnode.json`, `executor_mem_breakdown_compiled.json` | `measure_executor_memory.py` |
| Stream mode 1,000/1,000 across a broker restart | `gap_results.json` | `gap_check.py` |

`q1_benchmark_results.json` is the summary written by `run_q1_evaluation.py`.
That script also regenerates the legacy aggregate figures (`scalability.png`,
`comparison_latency.png`, `utilization.png`) and `architecture.png`; the paper
uses the figures from `make_fig3.py` and `plot_ablation.py`.

## 7. Provenance and caveats

* **Instrumentation fix.** All committed results use a dedicated MQTT client
  for the telemetry publisher and another for the command recorder. Earlier
  runs shared one client, which delayed subscription callbacks and inflated
  end-to-end latency by up to one inter-arrival interval. Pre-fix files
  (`*_shared_client.json`, `*_hostcontended.json`,
  `ablation_results_prev.json`, `ablation_results_a3.json`) are intentionally
  not part of the published artifact.
* **Mean versus median.** The `full` mean is pulled up by two of fifteen trials
  that absorbed 2.5–3.1 s of host I/O pressure (trial means 25.0 and 36.0 ms
  against a 4.7 ms median). Report the median of trial means and the
  rank-based Mann–Whitney test; the covariate is recorded per trial under
  `host.io_pressure`.
* **Service rate is load-dependent.** ≈500 events/s at 100 RPS and ≈811
  events/s at 225 RPS for the cached pipeline; 40–47 events/s for the uncached
  SQLite configuration. There is one `μ_eff` per configuration, not one for the
  system.
* **No saturation at 225 RPS.** The cached pipeline reaches `ρ ≈ 0.28` at the
  highest tested rate, so the paper's headroom claim is a statement about the
  tested range, not an overload demonstration.
* **Node-RED is saturated at 100 RPS** for both flows, and the stateless flow
  is faster below 75 RPS. Do not read the 100 RPS comparison as an
  OrchestrECA-versus-Node-RED claim at low load.
* **`ts-node` footprint.** The shipped executor image runs `npm start`
  (`ts-node src/index.ts`), which keeps the compiler resident. The 359 MiB
  five-container figure describes the shipped deployment; ≈113 MiB is the
  intrinsic cost with the executor started from the compiled bundle.
* **Stream mode is at-least-once**, not exactly-once. A crash between the side
  effect and the acknowledgement can duplicate a command. The restart probe
  restarts Redis, not the core or the executor.
* **x86-64 only.** No ARM SBC measurement is claimed.
* **Uncached configuration is censored.** Two of five trials delivered 39 and 0
  of 1,135 commands and one was still draining at the 30 s timeout; quote the
  median of trial means, not the mean.

## 8. Troubleshooting

* `Connection refused` from the harness usually means the container runtime
  stopped, not that the engine failed. Run `$COMPOSE_CMD ps`, restart the
  runtime, then `$COMPOSE_CMD up -d`.
* If the core reports a corrupt SQLite database, stop `core_engine`, delete
  `data/orchestreca.db*`, start it again, and rerun (the harness reseeds). Do
  not delete rows from the host while the container writes the same file.
* On hosts where the stock Mosquitto image cannot read its config under
  AppArmor, build `deploy/mosquitto` and export `MOSQUITTO_IMAGE` as shown in
  Section 2.
* If a session is interrupted, delete its partial output before rerunning;
  `merge_results.py` and `plot_ablation.py` refuse files without
  `complete: true`.
