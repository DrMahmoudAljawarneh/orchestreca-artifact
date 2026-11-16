# OrchestrECA: Execution & Research Integration Guide

Welcome to the **OrchestrECA** execution and integration guide. This document provides step-by-step instructions on how to boot up the entire framework locally, how to monitor it, and how to extend it for your future academic research.

---

## 🏗️ 1. System Architecture Overview
Before running the system, it is crucial to understand the 4 pillars of the OrchestrECA environment:
1. **Redis Server:** The asynchronous messaging backbone.
2. **Python Core Engine:** The stateful ECA (Event-Condition-Action) evaluator.
3. **Golang Adapters:** The protocol gateways (e.g., MQTT) that normalize raw IoT telemetry into the standard JSON schema.
4. **React Dashboard:** The visual monitoring interface.

---

## 🚀 2. How to Run the System (Locally)

### Step 2.1: Start Redis
The Python engine and Golang adapters communicate via Redis streams. You must have Redis running first.
If you have Docker installed, simply run:
```bash
docker run -p 6379:6379 -d redis:alpine
```
*(Alternatively, you can install Redis natively on Windows/Linux and start the `redis-server` service).*

### Step 2.2: Start the Python Core Evaluator
The Core Evaluator processes incoming normalized telemetry against your defined policies.
Open a terminal in the repository root and run:
```bash
cd policy_engine
# Install dependencies (only needed once)
pip install -r requirements.txt

# Seed the database with the default manufacturing, smart home, and agriculture policies
python seed_policy.py

# Start the Core Engine (Listens to Redis and executes actions)
python core.py
```

### Step 2.3: Start the Golang MQTT Adapter
The Go adapter acts as a bridge. It listens for raw MQTT messages from your physical devices (or simulators), normalizes them to the JSON schema, and pushes them to Redis for the Python engine to evaluate.
Open a **new** terminal in the repository root:
```bash
cd adapters/go_mqtt

# Run the Go adapter
go run main.go
```

### Step 2.4: Start the React Dashboard
The dashboard provides real-time visualization of node health, policy execution, and system throughput.
Open a **third** terminal in the repository root:
```bash
cd dashboard

# Install Node modules (only needed once)
npm install

# Start the development server
npm run dev
```
Navigate to `http://localhost:5173` in your web browser to view the interface.

---

## 🔬 3. How to Simulate Data
If you don't have physical IoT devices connected, you can use the built-in simulator to generate fake telemetry and watch the system react in real-time.
Open a terminal in the repository root:
```bash
cd policy_engine
# Runs an infinite loop simulating Smart Home, Manufacturing, and Agriculture sensors
python simulate_environments.py
```
You will immediately see the React Dashboard light up with processed events and executed actions!

---

## 💡 4. How to Use OrchestrECA in Future Research

OrchestrECA was designed to be highly modular. Here is how you can leverage it for future publications and extensions:

### A. Researching New IoT Protocols (e.g., Thread, Matter, LoRaWAN)
**How to do it:** You do not need to touch the Python Core. You simply write a new Golang Adapter in the `adapters/` directory.
1. Write a Go script that listens to a LoRaWAN gateway.
2. Translate the LoRaWAN payload into the OrchestrECA standard JSON schema.
3. Push the JSON string to the `orchestreca_events` Redis stream.
*Research Angle:* "Integrating Low-Power Wide-Area Networks with Stateful Edge Orchestration."

### B. Researching AI/ML Anomaly Detection at the Edge
**How to do it:** You can extend the Python `evaluator.py`.
Currently, OrchestrECA evaluates strict mathematical conditions (`>`, `<`, `==`). You can import a lightweight PyTorch or TensorFlow Lite model into the Python Core Engine.
When a telemetry event arrives, pass it through the AI model. If the model flags an anomaly, trigger an action dynamically.
*Research Angle:* "Neuro-Symbolic Edge Computing: Fusing Deterministic ECA Policies with Deep Learning Anomaly Detection."

### C. Researching Security and Zero-Trust
**How to do it:** Leverage the `conflict_analyzer.py` module.
You can extend the conflict resolution system to block actions requested by unauthorized sensors. By implementing cryptographic signature verification in the JSON schema, you can reject spoofed telemetry before it ever hits the policy engine.
*Research Angle:* "Zero-Trust Data Flow Routing and Priority-Based Conflict Resolution in Edge IoT Networks."

### D. Writing Custom Policies for Specific Use Cases (Healthcare, Smart Grid)
You can apply the engine to entirely new domains simply by defining new YAML policies and loading them into the database.
```yaml
name: "Patient Heart Rate Monitor"
domain: "healthcare"
event_trigger:
  type: "mqtt_device_event"
conditions:
  - target: "bpm"
    operator: ">"
    value: 120
    duration_ms: 5000  # Must be elevated for 5 straight seconds
actions:
  - type: "rest_call"
    params:
      endpoint: "http://hospital-api/alert"
      priority: 1
```
*Research Angle:* "Sub-Millisecond Medical Edge Orchestration for Time-Critical Healthcare."
