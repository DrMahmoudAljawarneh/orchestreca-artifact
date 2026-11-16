# OrchestrECA

> **Evaluation artifact.** This repository accompanies the OrchestrECA paper and
> contains the full system source plus every measurement behind its figures and
> tables. `REPRODUCING.md` gives the testbed, the exact commands, and the map
> from each figure/table to its data file.

**OrchestrECA** is an ultra-lightweight, stateful Event-Condition-Action (ECA) orchestration framework built specifically for Edge and IoT environments. It enables real-time, deterministic, and durable policy execution at the network edge: the Python core container occupies 62.7-72.8 MiB during sustained evaluation, and the full five-container stack occupies about 359 MiB as shipped (about 113 MiB with the Node.js executor started from its compiled bundle).

By decentralizing decision-making away from the cloud, OrchestrECA keeps per-event policy evaluation in the sub-millisecond range at the policy counts we measure and delivers a 4.71 ms median end-to-end latency for duration-governed actuations at 100 events/s, while supporting complex state tracking, temporal durational rules, and deterministic priority-based conflict resolution.

---

## 🚀 Features

- **State-Aware Logic:** Natively handles stateful operations such as duration tracking (e.g., "trigger if temperature > 80C for 10 seconds") using asynchronous backpressure queues.
- **Ultra-Low Latency:** Optimized Python-based core evaluator sustaining roughly 500-800 events/second per core on an x86-64 gateway, with $O(1)$ state lookups and a 4.71 ms median end-to-end latency for duration-governed actuations.
- **Protocol-Agnostic Ingestion:** Normalizes MQTT, CoAP, and REST telemetry into one JSON envelope, so Zigbee, BLE, and Z-Wave sensors can be bridged into the same pipeline.
- **Deterministic Conflict Resolution:** Priority-based suppression of contradictory actions prevents race conditions and rogue sensor spam (essential for SCADA, zero-trust, and critical environments).
- **Resilient & Recoverable:** Utilizes Redis Append Only Files (AOF) for state recovery and SQLite for permanent audit logging.
- **Micro-Footprint:** Built for resource-constrained gateways such as the Raspberry Pi 4 without the overhead of KubeEdge or EdgeX Foundry. The measurements in this repository are x86-64; ARM validation is future work.

## 🏗️ Architecture

1. **Protocol Adapters (Golang):** Normalizes incoming raw telemetry (MQTT, REST) into standardized JSON payloads.
2. **Stream Ingestion (Redis):** Acts as the asynchronous backbone to decouple ingestion from evaluation, absorbing volatile traffic spikes.
3. **Core Evaluator (Python):** The high-speed ECA engine that evaluates normalized telemetry against stored policies.
4. **Interactive Dashboard (React):** A graphical interface to monitor node health, policy execution, and system throughput.

## 🛠️ Installation & Quickstart

### Prerequisites
- Podman (or Docker) with Compose
- Python 3.10+
- Go 1.20+
- Node.js 18+

The whole stack is defined in `docker-compose.yml`. Podman is used below;
replace `podman compose` with `docker compose` if that is what you have.

### 1. Start the stack
```bash
podman compose up -d --build
```
This starts Redis (with AOF), Mosquitto, the Go MQTT adapter, the Python core
engine, the Node.js action executor, and a Node-RED container used as the
evaluation baseline. The core API listens on port 8000
(`CORE_HOST_PORT` changes the host side).

### 2. Seed policies
```bash
podman compose exec -T core_engine python seed_policy.py
```

### 3. Run natively (optional, without containers)
```bash
pip install -r requirements.txt
cd policy_engine && python core.py          # core evaluator
cd adapters/go_mqtt && go run main.go       # MQTT adapter
cd action_executor && npm install && npm start
cd frontend && npm install && npm run dev   # React dashboard
```

## 🧪 Running Simulations and Benchmarks

We provide simulation scripts to validate cross-domain capabilities (Smart Home, Manufacturing, Agriculture) and strict scalability limits.

- **Cross-Domain Simulation:** `python simulate_environments.py`
- **Throughput Benchmarks:** `python benchmark_scalability.py`

### Reproducing the paper's measurements

The evaluation artifact is self-contained: `REPRODUCING.md` gives the testbed,
the exact commands, and the mapping from every paper figure and table to the
file that backs it, while `MEASUREMENT.md` records the measurement log and its
caveats.

The measurements use a real five-container deployment driven over MQTT:
1,000 events at 100 events/s with a 100-event warm-up, a 50 ms duration
window, and two policies contending for the same valve resource. Six
OrchestrECA configurations (plus stateless and 8-policy stateful Node-RED
baselines) are run trial by trial, and every raw per-event record is archived
under `measurements/`.

| Artifact | Contents |
|---|---|
| `experiment_ablation.py` | End-to-end harness: config switching, warm-up, injection, per-event phase metrics, Node-RED deployment |
| `sweep_arrival_rate.py` | Interleaved 10-225 events/s arrival-rate sweep for OrchestrECA and both Node-RED flows |
| `ablation_workload.py`, `seed_ablation.py` | Deterministic policy set and hot/cold sensor pattern |
| `measure_stack_rss.py`, `measure_executor_memory.py` | Per-container working set and executor entrypoint comparison |
| `gap_check.py` | Event-loss probe across a Redis restart (pub/sub vs. Redis Streams) |
| `merge_results.py`, `analyze_stats.py`, `summarize_ablation.py` | Merge sessions, trial-level CIs and rank tests, aggregate tables |
| `plot_ablation.py`, `make_fig3.py` | Figures 2-4 of the paper |
| `ablation_results.json` | Merged per-trial results, arrival-rate sweep, and utilization segment |
| `measurements/*.json`, `measurements/scalability_trials.csv` | Raw per-event server records and raw scalability trials |
| `utilization_results.json`, `stack_utilization_results.json` | Core and full-stack CPU/RSS samples |
| `nodered_rate_sweep.json`, `stats_summary.json`, `ablation_summary.json` | Node-RED sweep and derived statistics |
| `gap_results.json` | Broker-restart event-loss results |

Quick start on the committed data (no rerun):

```bash
python3 merge_results.py        # rebuild ablation_results.json from the sessions
python3 analyze_stats.py        # stats_summary.json
python3 plot_ablation.py --outdir .
python3 make_fig3.py measurements/scalability_trials.csv --out fig3_scalability
```

A full re-measurement takes about an hour on the documented testbed; see
`REPRODUCING.md`.

## 📖 Citation

If you use OrchestrECA in your research, please cite our upcoming paper:
*(Citation details will be updated upon IEEE publication)*

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
