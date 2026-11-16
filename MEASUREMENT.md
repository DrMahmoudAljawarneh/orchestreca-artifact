# Real measurement and ablation

This directory now contains a real, deployed-stack measurement harness for the
performance claims in Section IV.  It replaces the previous
`run_q1_evaluation.py` comparison/utilization simulation for the purposes of
the paper's end-to-end numbers.

> **Status:** re-measured end to end on 2026-11-16 on the current pipelined
> build, after the injector/recorder client fix described below.  The
> authoritative files are `ablation_results_headline_clean.json` (N=15 for
> `full`/`stream`/stateless and 8-policy Node-RED, N=5 for the component
> ablations), `ablation_results_uncached_clean.json` (N=5), `a2_sweep.json`
> (arrival-rate sweep, 3 trials/rate), `utilization_results.json` (core CPU/RSS)
> and `stack_utilization_results.json` (per-container RSS).  Every earlier file
> in this directory predates the fix and is provenance only.
>
> Headline at 100 RPS, `full` (pub/sub), N=15: 44 duration-governed primary
> actuations with **mean 9.00 ms / median of trial means 4.71 ms / P95 27.37 ms
> (s.d. 9.25 ms)**; 1,135 emitted commands with mean 9.24 / median 4.62 /
> P95 34.29 ms.  Durable stream mode: 5.81 / 4.32 / 14.18 ms primary and
> 8.25 / 4.76 / 34.51 ms all-command.  Stateless Node-RED 12.39 ms and 8-policy
> stateful Node-RED 11.21 ms primary (12.43 ms all-command), both with s.d.
> <= 0.20 ms.  Mann-Whitney (primary) is the headline test: p = 0.0007 against
> both Node-RED arms; Welch is secondary and, with the two stalled `full`
> trials in the pooled variance, does not reach significance.  Uncached SQLite:
> median of trial means 6,294 ms, mu ~= 40-47 ev/s, rho ~= 2.1-2.5, 2/5 trials
> censored.  Core container 62.7-72.8 MiB RSS; full 5-container stack 359.1 MiB
> mean / 384.0 MiB peak as shipped, of which 281.7 MiB is the executor running
> under `ts-node`.  Starting the same image as `node dist/index.js` gives
> 35.4 MiB mean / 37.0 MiB peak under the same 50 RPS burst (31.0 MiB anon), so
> the intrinsic five-container cost is about 113 MiB.

## What is measured

* End-to-end latency from the sensor MQTT publish to the actuator command
  receipt, using `time.perf_counter_ns()` in one host process.
* Per-event server phases inside the core: policy lookup, condition evaluation
  plus temporal-state access, conflict arbitration, and action dispatch.
* Primary-policy completion and exactly-once behaviour (duplicate primary
  commands per probe id).
* Command volume, split by target.  The full configuration emits 1,135
  commands per 1,000-event run: 871 immediate `bench_valve` commands, 44
  `bench_hvac` commands (the duration-governed primary actuations), and 44
  each to four zones and a damper.  Node-RED forwards 871 commands on the same
  workload.
* Container CPU and RSS sampled from the container cgroup (CPU percent on the
  0-200% scale from `cpu.stat`, RSS as `memory.current` minus
  `memory.stat:inactive_file`), for the core and for every service container.
* Stateless and 8-policy stateful Node-RED baselines on the same workload.
* Host state before and after every trial (load average, CPU pressure,
  cumulative I/O pressure), plus the injector's own pacing lateness.

Every actuator command carries `_probe_id`, copied from the originating
telemetry payload by `TransactionContext.execute_actions`, so commands can be
paired with the exact event that caused them even when the duration window
delays emission.

## Instrumentation isolation

The telemetry publisher and the command recorder use **separate MQTT clients**
(`TelemetryPublisher` in `experiment_ablation.py`).  This is a correctness
requirement, not a style choice.

Before 2026-11-16 both roles shared `recorder.client`.  A paho client that both
publishes telemetry and subscribes to `smart_building/commands/#` serialises
outgoing `PUBLISH` frames behind inbound command callbacks.  Under load this
inserts up to one pacing interval into a subset of measured command latencies,
so the instrument reports a delay the system did not produce.  An A/B on the
same build and host (1,000 events, 3 trials per arm) measured:

| Rate | Shared client, all-cmd | Dedicated publisher, all-cmd | Shared, primary | Dedicated, primary |
|---|---|---|---|---|
| 50 RPS | 18.5-20.7 ms | 5.1 ms | 4.4-5.7 ms | 4.5 ms |
| 100 RPS | 12.22-12.82 ms | 3.78-4.30 ms | 10.37-11.44 ms | 4.18-4.45 ms |

The effect is rate-dependent because it is bounded by the inter-arrival
interval; it is worst around 25-50 RPS, where the 40 ms valve-command spacing
coincides with the serialisation window.  Every result recorded before the fix
(`ablation_results_shared_client.json`, `a2_sweep_shared_client.json`,
`ablation_results_a3_shared_client.json`) carries this inflation and is kept
only as provenance.  Re-run with the fixed harness before quoting a number.

The fix does not change command counts, server-side phase timings, or
suppression counts; it changes only the E2E distributions.

## Requirements

* A container runtime with a Compose front end.  This workspace uses Podman:

```bash
export COMPOSE_CMD="podman compose"
export CORE_URL="http://127.0.0.1:8010"
export MOSQUITTO_IMAGE="localhost/orchestreca_mosquitto:local"
export CORE_HOST_PORT=8010
```

* Host Python with `paho-mqtt`, `matplotlib`, and `numpy`.  In this workspace:

```bash
python3 -c "import paho.mqtt.client, matplotlib"
```

* `analyze_stats.py` additionally needs `scipy`; the workspace venv does not
  have it, so run that script with the system `python3`.

## Run

The harness builds nothing; build once after changing containerfiles or
`requirements.txt`:

```bash
cd orchestreca
podman compose build core_engine go_mqtt_adapter action_executor
```

Then run all configurations:

```bash
python3 experiment_ablation.py
```

The default run is 6 OrchestrECA configurations plus Node-RED, 1,000 events at
100 RPS, 100 warm-up events, 5 trials, a 10-point lambda sweep, and a 50 RPS
utilization run.  Expect roughly 15-20 minutes on the documented host.

Useful partial runs:

```bash
# one configuration, short smoke
python3 experiment_ablation.py \
  --configs full --events 100 --rate 100 --trials 1 --warmup 20 \
  --no-lambda-sweep --no-utilization

# no Node-RED?  The baseline currently runs unconditionally; use a short
# --events/--trials value if you only need to validate the core path.
```

The harness seeds the policy set itself by running `seed_ablation.py` inside
the core container, so do not seed manually beforehand.

## Configurations

| Name | `ABLATE_DURATION` | `ABLATE_CONFLICT` | `ABLATE_AUDIT` | Cache |
|---|---:|---:|---:|---|
| `full` | 0 | 0 | 0 | on |
| `no_duration` | 1 | 0 | 0 | on |
| `no_conflict` | 0 | 1 | 0 | on |
| `no_audit` | 0 | 0 | 1 | on |
| `minimal` | 1 | 1 | 1 | on |
| `uncached` | 0 | 0 | 0 | off |

`ABLATE_DURATION=1` skips both the Redis temporal-state read/write and the
`Δ t` wait, so duration-bound policies fire immediately.  `ABLATE_CONFLICT=1`
admits every candidate action without priority ordering or target arbitration.
`ABLATE_AUDIT=1` skips the asynchronous SQLite audit task.  The flags are read
in `policy_engine/core.py`; `USE_POLICY_CACHE=0` is read in
`policy_engine/redis_subscriber.py`.

## Database reset

The harness clears `audit_logs` through `POST /audit/reset`, which runs inside
the core process and serialises with the background audit writer.  Do **not**
delete rows from `data/orchestreca.db` on the host: doing that while the
container writes the same file over a Docker bind mount can corrupt the
database (`database disk image is malformed`).  If a database is already
corrupt, stop `core_engine`, delete `data/orchestreca.db*`, restart, and reseed.

## Output

* `ablation_results_headline_clean.json` -- authoritative per-trial summaries
  for `full`, `stream`, and both Node-RED arms ($N=15$) plus the
  `no_duration`, `no_conflict`, `no_audit` and `minimal` ablations ($N=5$):
  latency distributions, command counts, server phase timings, host state.
* `ablation_results_uncached_clean.json` -- the uncached SQLite arm ($N=5$).
* `a2_sweep.json` -- arrival-rate sweep, 3 trials per rate, 10-225 RPS for
  OrchestrECA and 10-125 RPS for both Node-RED flows, interleaved.
* `utilization_results.json` -- core CPU/RSS around a 50 RPS run.
* `stack_utilization_results.json` -- per-container RSS/CPU for the whole stack.
* `stats_summary.json` -- means, medians, CIs, Mann-Whitney/Welch $p$ and
  Cohen's $d$, written by `analyze_stats.py`.
* `measurements/<config>-t<trial>-r<rate>.json` -- raw per-event server records
  (written by the harness; git-ignored).
* `ablation_summary.json` -- aggregated table values, written by
  `summarize_ablation.py`.
* `ablation_overhead.{png,pdf}` -- stacked per-event phase cost and primary E2E
  latency per configuration.
* `comparison_latency.{png,pdf}` -- (a) per-command latency at 100 RPS on a log
  scale, plotted against command percentile so the primary-policy episodes and
  the 871 Node-RED commands share an axis; (b) measured mean (and median)
  latency versus arrival rate for OrchestrECA and both Node-RED flows, with the
  empirical knees annotated.  No constant-mu M/M/1 curve is drawn.
* `fig2_utilization.{pdf,png}` -- CPU/RSS time series around the 50 RPS run
  (Figure 2 of the paper).
* `fig4_latency.{pdf,png}` -- latency CDF and queueing panels (Figure 4).
* `fig3_scalability.{pdf,png}` -- written by `make_fig3.py` from
  `measurements/scalability_trials.csv` (Figure 3).

Regenerate figures without rerunning:

```bash
python3 plot_ablation.py
```

Print and persist the aggregate table:

```bash
python3 summarize_ablation.py
```

Re-measure only the CPU/RSS segment (about 40 s):

```bash
python3 experiment_ablation.py --utilization-only
```

## If the run stops early

Check `${COMPOSE_CMD:-podman compose} ps` first.  A `Connection refused` from
the harness usually means the container runtime stopped (the Docker Desktop
rootless backend has crashed this way on the measurement host with
`fatal error: unlock of unlocked lock`), not that the engine hit a bug.  After
restarting it:

```bash
$COMPOSE_CMD up -d
$COMPOSE_CMD exec -T core_engine python -c \
  "import sqlite3; print(sqlite3.connect('/app/data/orchestreca.db').execute('PRAGMA integrity_check').fetchone()[0])"
```

If integrity is not `ok`, stop `core_engine`, delete `data/orchestreca.db*`,
start it again, and rerun the harness (it seeds itself).  Delete any
`ablation_results.json` from the aborted run before restarting; the analysis
scripts will otherwise refuse it as incomplete.

## Two latency metrics

The harness reports two end-to-end distributions and the paper quotes both:

* **Primary E2E** (`latency_ms.primary_e2e`) -- only the commands emitted by
  the duration-governed policy under test (`bench_hvac`, 44 per run).  This is
  the statistic that isolates the mechanism the paper is about.
* **All-command E2E** (`latency_ms.all_e2e`) -- every command observed on
  `smart_building/commands/#` (1,135 per run).  This is the like-for-like
  comparison against Node-RED, which forwards 871 commands and has no
  duration state.

Do not compare a primary statistic against Node-RED's all-command statistic.
The headline comparison is all-command against all-command ($9.24$ vs $12.39$
ms stateless and $12.43$ ms 8-policy stateful, N=15, Mann-Whitney $p=0.0007$);
the primary statistic is the duration-governed claim and is quoted against the
8-policy flow's primary mean ($9.00$ vs $11.21$ ms).  On the current build the
two OrchestrECA statistics differ mainly in their tails, not their medians
(4.71 vs 4.62 ms), because the duration policies add no per-command cost once
fired.

The latency, utilization, and arrival-rate runs use `N = 8` active policies at
`V_max = 1`.  The 1,000-policy / `V_max = 10` scalability point costs 5.949 ms
per event, so the 100 RPS result is not claimed across the whole scaling
envelope.

## Security and recovery probes

Two probes were run after the main ablation to bound claims that the benchmark
does not support.  They are not part of `ablation_results.json`; their outputs
are recorded here and in Section V (Security \& Fault Mitigation).

### Unauthenticated publisher (ad-hoc probe, not shipped)

The default `mosquitto.conf` is `listener 1883` plus
`allow_anonymous true`.  The probe connects a fresh MQTT client and publishes
60 schema-valid high-temperature readings at 20/s.  Result: 1 duration-governed
HVAC command and 60 valve commands, plus 126 audit rows, from a client that
never authenticated.  This is why the paper describes the DMZ as an isolation
and parsing boundary, not an authentication boundary.  Broker ACLs or mutual
TLS are deployment requirements.

### Event loss across a Redis restart (`orchestreca/gap_check.py`)

Publishes 1,000 hot readings at 100 RPS with unique probe IDs while
`podman-compose restart redis` runs at t = 4 s, then reports three views:
the stream (`XLEN`, consumer-group lag, pending count), the core's
`/metrics/events` processed count, and the probe IDs that produced an actuator
command.  `COMPOSE_CMD` selects the compose front end (default
`podman-compose`).

An earlier ad-hoc probe observed **880/1,000**
commands, with 120 lost in a contiguous `gap2_0401`-`gap2_0520` window (1.2 s).
The adapter logged 1,000 successful publishes and 0 errors, and the core
re-subscribed 1.31 s after the restart, so the loss was the pub/sub gap.
AOF preserved the 1,000 stored temporal keys; it cannot preserve in-flight
events.

The revised probe was run against the podman stack in three configurations,
three trials each (1,000 events per trial):

| Configuration | Core events processed | Probe commands | Notes |
|---|---|---|---|
| pub/sub (default) | 1000, 999, 999 | 691, 999, 999 | loss depends on reconnect timing; worst case 309 lost |
| stream consumer, no producer retry | 1000, 998, 993 | 1000, 998, 993 | XADD while Redis was down lost 0/2/7 events |
| stream + bounded producer retry (30 s) | 1000, 1000, 1000 | 1000, 1000, 1000 | lag 0, pending 0 after every trial |

All trials used the same eight-policy workload (duration policies plus the
immediate valve policy).  The implementation is opt-in:
`EVENT_TRANSPORT=stream` makes the Go adapter `XADD` to
`orchestreca_events_stream`, and the core consumes it through the
`orchestreca_core` consumer group with `XACK` only after evaluation and a
pending-list drain on reconnect.  `ACTION_TRANSPORT=stream` applies the same
pattern to `orchestreca_actions_stream` and the TypeScript executor.  Both
producers retry during a broker outage (`EVENT_STREAM_RETRY_SEC` and
`ACTION_RETRY_SEC`, default 30 s); without that retry the stream consumer is
lossless but the producer still drops events at `XADD`.

The default remains pub/sub, so the latency/throughput numbers in the paper are
for that path unless stated otherwise.  The stream-mode overhead was measured on
the current build: primary E2E 5.81 ms mean / 4.32 ms median against 9.00 / 4.71
ms for pub/sub (Welch p = 0.23, Mann-Whitney p = 0.14), so the durable path is
not measurably slower.

Environment note: this host enforces an AppArmor profile attached to
`/usr/sbin/mosquitto`, which denies the stock broker read access to its config
file.  The stack therefore ran with
`MOSQUITTO_IMAGE=localhost/orchestreca_mosquitto:local`, built from
`deploy/mosquitto/Dockerfile` (which only renames the broker binary).  The
compose default is still `eclipse-mosquitto:2`; the workaround is not required
on hosts without that profile.


## Reporting notes

* Configurations were run interleaved in one session, but differences of a few
  tenths of a millisecond are still within host drift.  The duration-state
  comparison (1.234 ms of `eval_ns`) is far above that; the audit difference is
  not, and audit writes happen in a background task anyway.
* Report the median of the per-trial means alongside the mean, and treat the
  rank-based Mann-Whitney test as primary.  Two of the fifteen `full` trials
  absorbed 2.5-3.1 s of cumulative I/O pressure (trial means 25.0 and 36.0 ms
  against a 4.7 ms median), as did one `stream` trial and two `no_conflict`
  trials.  The covariate is recorded per trial (`host.io_pressure.total`), so
  the stall can be shown rather than assumed; the clean subset (n=13) gives
  `full` 5.70 ms primary / 5.48 ms all-command, versus stateless Node-RED at
  Welch p = 4.7e-8, d = -4.88.
* Disclose the deployed footprint honestly.  The 359 MiB five-container figure
  is what the shipped images actually use, because `npm start` runs
  `ts-node src/index.ts`; the 35 MiB executor figure requires starting
  `node dist/index.js` from the compiled bundle.  Both were measured with the
  same cgroup sampler (`executor_mem_breakdown_{compiled,tsnode}.json`); the
  ts-node arm measured 231.6 MiB under load and 292.7 MiB idle in the same
  harness, confirming that the gap is the compiler, not the method.
* The stateless Node-RED flow is flat at 2.11-2.37 ms from 10 to 75 RPS and then
  jumps to 12.33 ms at 100 RPS, so it is at its own capacity at 100 RPS.  The
  cached OrchestrECA pipeline shows no such knee up to 225 RPS (3.00-3.47 ms at
  200-225 RPS, rho <= 0.28).  Quote 50 RPS as the unsaturated comparison for
  Node-RED and 100 RPS as the headline; do not describe 100 RPS as near
  OrchestrECA's own limit, because it is not.
* The 8-policy stateful Node-RED flow is not monotone across the sweep: 2.58 ms
  at 10 RPS, 19.4 at 25, 18.7 at 50, 14.9 at 75, 11.4 at 125.  Its first-emitted
  command per event stays at 2.5 ms through 50 RPS while the rest are delayed,
  which points at the publish path rather than at policy evaluation.  Report the
  mean and the median and claim no knee for that flow.
* State the command totals whenever the comparison is quoted.  Node-RED emitted
  871 commands and OrchestrECA 1,135 on the same 1,000 events, because
  OrchestrECA actuates multiple targets per episode.  Compare all-command to
  all-command, and keep the primary statistic for the duration-governed claim.
* The measured service rate is load-dependent (about 500 ev/s for the cached
  pipeline at 100 RPS and 40-47 ev/s for the uncached SQLite configuration), so
  a constant-$\mu$ M/M/1 curve does not track the measurements near
  saturation.  Report $\mu_{\mathrm{eff}}$ per configuration rather than one
  number for the system.
* For the uncached configuration, quote the median: the three of five trials
  that completed the workload give $\mu \approx 40$-$47$ ev/s
  ($\rho \approx 2.1$-$2.5$), and the observed median of trial means is
  6,294 ms against a fluid-approximation prediction of 5.8 s.  Two trials
  delivered 39 and 0 commands inside the window and one was still draining at
  the 30 s timeout, so the 15,145 ms mean is not a steady-state estimate.
* Censoring is not a number: report "censored", not a latency, for trials that
  did not finish the workload.
* `primary_completion_within_10s` is computed over the 44 duration-governed
  primary commands only. It is not the all-event/all-command ratio $\eta_T$
  from the paper. The measured drain implies roughly 41 ev/s overall, so about
  41% of the 1,000 events complete inside the 10 s window. Do not describe
  99.4%/100% as the completion rate without the "primary actuation" qualifier.
  On the current build 13/15 `full` and 13/15 `stream` trials completed 44/44;
  the ten misses are hot cycles that never reached the 50 ms $\Delta t$ because
  a host I/O stall compressed the 20 readings into less than one window, so the
  following cold event reset the timer. All 1,000 events were received and no
  probe ID was duplicated.
* The opt-in stream mode is **at-least-once**, not exactly-once. The consumer
  acknowledges after processing and the executor acknowledges after publishing,
  so a crash between the side effect and the acknowledgement can duplicate a
  command. The restart probe restarts Redis, not the core or executor, so it
  does not exercise that path.
* Temporal continuity is **sampled**: Proposition 1 is over the observed event
  sequence. A silent sensor that reconnects after $\Delta t$ can advance an
  existing timer because no TTL is set on the state keys. The TTL rule is a
  proposed extension, not an implemented property.

## Reading the ablation

* **Duration-state cost** is `eval_ns` in `full` minus `eval_ns` in
  `no_duration`.  This is the clean comparison: both configurations evaluate
  the same conditions, but only `full` performs the per-policy Redis
  `GET`/`SET` and the latch transition.
* **Arbitration cost** is `conflict_ns` in `full`; `no_conflict` skips the
  sort/map entirely.  Note that `no_conflict` can emit more actuator commands
  (it admits both `bench_valve` policies), so its `dispatch_ns` and E2E latency
  are not a clean measure of arbitration cost.  Report the suppression count
  alongside it.
* **Audit cost** is best read as `total_ns` (or E2E) in `full` minus
  `no_audit`.  Both have identical duration and conflict behavior, so the
  command volume is the same.
* **Total stateful overhead** is `full` minus `minimal`, but `minimal` also
  admits more commands because conflict arbitration is off.  Decompose with
  the phase timings rather than attributing the whole delta to one feature.

The workload uses a scaled `Δ t = 50 ms` with 20 hot events per run so that
each run emits exactly once at every tested arrival rate.  The 10 s temporal
correctness trace in Section IV-B is independent of this latency workload.

## Files

* `ablation_workload.py` -- policy set and deterministic hot/cold pattern.
* `seed_ablation.py` -- resets policies/audit and inserts the workload.
* `experiment_ablation.py` -- MQTT harness, config switching, metrics pull.
* `plot_ablation.py` -- figures from `ablation_results.json`.
* `policy_engine/metrics.py` -- bounded in-process phase recorder, exposed at
  `GET /metrics/events`.
