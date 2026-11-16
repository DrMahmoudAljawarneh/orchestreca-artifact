#!/usr/bin/env python3
"""Real end-to-end measurement harness for OrchestrECA.

The harness drives the deployed Docker stack over MQTT, records actuator
commands with ``time.perf_counter_ns()``, and pulls per-event phase timings
from the core engine.  It runs the full system and four ablations, an uncached
configuration, and a Node-RED baseline.

Usage (host, with paho-mqtt installed):

    python3 experiment_ablation.py
    python3 experiment_ablation.py --configs full,minimal

The stack must already be running (``$COMPOSE_CMD up -d``); see
``REPRODUCING.md`` for the full measurement campaign.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shlex
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

import paho.mqtt.client as mqtt

import ablation_workload as W

BASE = Path(__file__).resolve().parent
COMPOSE = shlex.split(os.environ.get("COMPOSE_CMD", "docker compose"))
# ``docker``/``podman`` share the cp/stats subcommands used below.
CONTAINER_CLI = "podman" if (COMPOSE and "podman" in COMPOSE[0]) else "docker"
CORE_URL = os.environ.get("CORE_URL", "http://127.0.0.1:8000")
BROKER = "127.0.0.1"
PORT = 1883
NODERED_URL = "http://127.0.0.1:1880"

DEFAULT_EVENTS = 1000
DEFAULT_RATE = 100.0
DEFAULT_TRIALS = 5
DEFAULT_WARMUP = 100

CONFIGS: Dict[str, Dict[str, str]] = {
    "full": {},
    "stream": {
        "EVENT_TRANSPORT": "stream",
        "ACTION_TRANSPORT": "stream",
    },
    "no_duration": {"ABLATE_DURATION": "1"},
    "no_conflict": {"ABLATE_CONFLICT": "1"},
    "no_audit": {"ABLATE_AUDIT": "1"},
    "minimal": {
        "ABLATE_DURATION": "1",
        "ABLATE_CONFLICT": "1",
        "ABLATE_AUDIT": "1",
    },
    "uncached": {"USE_POLICY_CACHE": "0"},
}

HEADLINE_CONFIGS = {"full", "stream", "nodered", "nodered_stateful"}
_CURRENT_TRANSPORT = ("pubsub", "pubsub")


# ---------------------------------------------------------------------------
# process / stack helpers
# ---------------------------------------------------------------------------


def run(cmd: List[str], env: Optional[Dict[str, str]] = None, timeout: int = 900, check: bool = True):
    proc = subprocess.run(
        cmd,
        cwd=str(BASE),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{proc.stdout[-4000:]}\nstderr:\n{proc.stderr[-4000:]}"
        )
    return proc


def compose(*args: str, env: Optional[Dict[str, str]] = None, check: bool = True, timeout: int = 900):
    return run(COMPOSE + list(args), env=env, check=check, timeout=timeout)


def http_json(path: str, method: str = "GET", payload: Optional[dict] = None, timeout: float = 15.0):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(CORE_URL + path, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def wait_core(expected_env: Dict[str, str], timeout: float = 120.0) -> Dict[str, Any]:
    deadline = time.time() + timeout
    last_error: Optional[str] = None
    while time.time() < deadline:
        try:
            http_json("/status", timeout=2)
            snapshot = http_json("/metrics/events", timeout=5)
            config = snapshot.get("config", {})
            checks = {
                "ablate_duration": expected_env.get("ABLATE_DURATION", "0") == "1",
                "ablate_conflict": expected_env.get("ABLATE_CONFLICT", "0") == "1",
                "ablate_audit": expected_env.get("ABLATE_AUDIT", "0") == "1",
                "use_policy_cache": expected_env.get("USE_POLICY_CACHE", "1") != "0",
            }
            if all(bool(config.get(k)) == v for k, v in checks.items()):
                return snapshot
            last_error = f"config mismatch: expected {checks}, got {config}"
        except Exception as exc:  # noqa: BLE001 - startup race
            last_error = str(exc)
        time.sleep(0.5)
    raise RuntimeError(f"core did not become ready: {last_error}")


def wait_sidecars(desired_transport: tuple[str, str], timeout: float = 30.0) -> None:
    _, act_tr = desired_transport
    expected_act = "Consuming actions from stream" if act_tr == "stream" else "Listening for actions on channel"
    deadline = time.time() + timeout
    while time.time() < deadline:
        proc_act = run([CONTAINER_CLI, "logs", "--tail", "30", "orchestreca_action_executor_1"], check=False)
        proc_ing = run([CONTAINER_CLI, "logs", "--tail", "30", "orchestreca_go_mqtt_adapter_1"], check=False)
        act_out = (proc_act.stdout or "") + (proc_act.stderr or "")
        ing_out = (proc_ing.stdout or "") + (proc_ing.stderr or "")
        if expected_act in act_out and "Connected to MQTT Broker" in ing_out:
            return
        time.sleep(0.5)


def apply_config(name: str) -> Dict[str, Any]:
    global _CURRENT_TRANSPORT
    overrides = CONFIGS[name]
    env = os.environ.copy()
    env.update(
        {
            "METRICS_ENABLED": "1",
            "LOG_LEVEL": "WARNING",
            "USE_POLICY_CACHE": "1",
            "EVENT_TRANSPORT": "pubsub",
            "ACTION_TRANSPORT": "pubsub",
        }
    )
    env.update(overrides)
    desired_transport = (env["EVENT_TRANSPORT"], env["ACTION_TRANSPORT"])
    if desired_transport != _CURRENT_TRANSPORT:
        compose(
            "up",
            "-d",
            "--no-deps",
            "--force-recreate",
            "core_engine",
            "go_mqtt_adapter",
            "action_executor",
            env=env,
        )
        _CURRENT_TRANSPORT = desired_transport
        snap = wait_core(env)
        wait_sidecars(desired_transport)
        return snap
    compose("up", "-d", "--no-deps", "--force-recreate", "core_engine", env=env)
    return wait_core(env)


def ensure_stack() -> None:
    # ``--remove-orphans`` is omitted on purpose: podman-compose treats the
    # forced-recreated services as orphans and tears down live containers
    # (Node-RED, adapter, executor) before failing.
    compose("up", "-d")
    # Refresh the single-file bind mounts (and the policy_engine package) before
    # seeding; Docker Desktop can otherwise serve a stale copy of a file that
    # was created or replaced after the container started.
    compose("up", "-d", "--no-deps", "--force-recreate", "core_engine")
    wait_core({})


def seed_policies() -> None:
    container_id = core_container_id()
    run([CONTAINER_CLI, "cp", str(BASE / "ablation_workload.py"), f"{container_id}:/tmp/ablation_workload.py"])
    run([CONTAINER_CLI, "cp", str(BASE / "seed_ablation.py"), f"{container_id}:/tmp/seed_ablation.py"])
    run(
        [
            CONTAINER_CLI,
            "exec",
            container_id,
            "sh",
            "-c",
            "PYTHONPATH=/tmp:/app python /tmp/seed_ablation.py",
        ]
    )
    http_json("/policies/reload", method="POST", payload={})
    policies = http_json("/policies")
    expected = len(W.build_policies())
    if len(policies) != expected:
        raise RuntimeError(f"expected {expected} policies after seeding, found {len(policies)}")


def redis_flush() -> None:
    import redis as _redis_sync
    r = _redis_sync.from_url("redis://127.0.0.1:6379", decode_responses=True)
    keys = list(r.scan_iter("policy_state:*"))
    if keys:
        r.delete(*keys)
    for stream_name in ("orchestreca_events_stream", "orchestreca_actions_stream"):
        try:
            r.xtrim(stream_name, maxlen=0)
        except Exception:  # noqa: BLE001
            pass


def clear_audit() -> None:
    # Reset through the core API.  Touching the SQLite file from the host while
    # the engine is writing over a Docker bind mount can corrupt the database.
    last_error: Optional[str] = None
    for _ in range(40):
        try:
            http_json("/audit/reset", method="POST", payload={}, timeout=30)
            return
        except Exception as exc:  # noqa: BLE001 - transient lock/startup
            last_error = str(exc)
            time.sleep(0.25)
    raise RuntimeError(f"could not clear audit_logs: {last_error}")


def reset_measurement_state() -> None:
    redis_flush()
    clear_audit()
    http_json("/metrics/reset", method="POST", payload={})


# ---------------------------------------------------------------------------
# MQTT recording
# ---------------------------------------------------------------------------


class CommandRecorder:
    def __init__(self, topic_filter: str):
        self.topic_filter = topic_filter
        self.records: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self.last_message_wall = 0.0
        self.connected = threading.Event()
        try:
            self.client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"ablate_{uuid.uuid4().hex[:10]}",
            )
        except AttributeError:  # paho-mqtt 1.x
            self.client = mqtt.Client(client_id=f"ablate_{uuid.uuid4().hex[:10]}")
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        rc = getattr(reason_code, "value", reason_code)
        if rc == 0:
            client.subscribe(self.topic_filter, qos=0)
            self.connected.set()

    def _on_message(self, client, userdata, msg):
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except Exception:  # noqa: BLE001 - malformed command
            payload = {}
        probe = None
        if isinstance(payload, dict):
            probe = payload.get("_probe_id") or payload.get("probe_id")
        if probe is None:
            return
        target = msg.topic.rsplit("/", 1)[-1] if "/" in msg.topic else msg.topic
        with self._lock:
            self.records.append(
                {
                    "probe_id": probe,
                    "topic": msg.topic,
                    "target": target,
                    "recv_ns": time.perf_counter_ns(),
                    "payload": payload,
                }
            )
            self.last_message_wall = time.time()

    def start(self, timeout: float = 15.0) -> None:
        self.client.connect(BROKER, PORT, 60)
        self.client.loop_start()
        if not self.connected.wait(timeout):
            raise RuntimeError("MQTT recorder did not connect")

    def stop(self) -> None:
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:  # noqa: BLE001
            pass

    def clear(self) -> None:
        with self._lock:
            self.records.clear()
            self.last_message_wall = 0.0

    def snapshot(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self.records)


class ResourceSampler(threading.Thread):
    """Sample a container's cgroup directly.

    ``docker stats``/``podman stats`` report cgroup memory *usage*, which
    includes page cache, and spawn a process per sample.  Reading the cgroup
    files gives the same two quantities the paper reports without that
    overhead: CPU percent on the ``0--200%`` scale (one core = 100%) from
    ``cpu.stat``, and RSS as the memory working set
    (``memory.current - memory.stat:inactive_file``), which is the definition
    ``docker stats`` used for the earlier runs.  The anonymous component
    (``memory.stat:anon``) is recorded alongside it so the two views cannot be
    confused when the numbers are reported.
    """

    def __init__(self, container_id: str, interval: float = 0.5):
        super().__init__(daemon=True)
        self.container_id = container_id
        self.interval = interval
        self._stop_event = threading.Event()
        self.samples: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self._cgroup: Optional[Path] = None
        self._last_cpu_usec: Optional[int] = None
        self._last_wall: Optional[float] = None

    @staticmethod
    def _parse_mem(value: str) -> Optional[float]:
        # ``docker stats`` formats memory as e.g. ``48.5MiB / 512MiB`` with no
        # space between the number and the unit.
        match = re.match(r"\s*([\d.]+)\s*([A-Za-z]+)", value)
        if not match:
            return None
        try:
            number = float(match.group(1))
        except ValueError:
            return None
        unit = match.group(2).lower()
        if unit.startswith("gib") or unit.startswith("gb"):
            return number * 1024.0
        if unit.startswith("kib") or unit.startswith("kb"):
            return number / 1024.0
        if unit.startswith("b"):
            return number / (1024.0 * 1024.0)
        return number

    @staticmethod
    def _read_kv(path: Path) -> Dict[str, int]:
        values: Dict[str, int] = {}
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            return values
        for line in text.splitlines():
            parts = line.split()
            if len(parts) != 2:
                continue
            try:
                values[parts[0]] = int(parts[1])
            except ValueError:
                continue
        return values

    def _resolve_cgroup(self) -> Optional[Path]:
        try:
            proc = subprocess.run(
                [CONTAINER_CLI, "inspect", "-f", "{{.State.Pid}}", self.container_id],
                capture_output=True,
                text=True,
                timeout=10,
            )
        except Exception:  # noqa: BLE001
            return None
        pid = proc.stdout.strip()
        if proc.returncode != 0 or not pid or pid == "0":
            return None
        try:
            with open(f"/proc/{pid}/cgroup", "r", encoding="utf-8") as handle:
                line = handle.readline().strip()
        except OSError:
            return None
        parts = line.split(":")
        if len(parts) < 3:
            return None
        path = Path("/sys/fs/cgroup") / parts[2].lstrip("/")
        return path if path.is_dir() else None

    def _sample_cgroup(self) -> Optional[Dict[str, Any]]:
        if self._cgroup is None or not self._cgroup.is_dir():
            self._cgroup = self._resolve_cgroup()
            if self._cgroup is None:
                return None
        cpu_usec = self._read_kv(self._cgroup / "cpu.stat").get("usage_usec")
        memory = self._read_kv(self._cgroup / "memory.stat")
        try:
            current = int((self._cgroup / "memory.current").read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            current = None
        wall = time.time()
        sample: Dict[str, Any] = {"wall": wall, "cpu_pct": None, "rss_mib": None, "anon_mib": None}
        if cpu_usec is not None:
            if self._last_cpu_usec is not None and self._last_wall is not None and wall > self._last_wall:
                busy_s = (cpu_usec - self._last_cpu_usec) / 1e6
                sample["cpu_pct"] = max(0.0, busy_s / (wall - self._last_wall) * 100.0)
            self._last_cpu_usec = cpu_usec
            self._last_wall = wall
        if current is not None:
            sample["rss_mib"] = (current - memory.get("inactive_file", 0)) / (1024.0 * 1024.0)
            if "anon" in memory:
                sample["anon_mib"] = memory["anon"] / (1024.0 * 1024.0)
        return sample

    def _sample_cli(self) -> Optional[Dict[str, Any]]:
        # Fallback for hosts where the container cgroup is not readable.
        try:
            proc = subprocess.run(
                [
                    CONTAINER_CLI,
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.CPUPerc}}|{{.MemUsage}}",
                    self.container_id,
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
        except Exception:  # noqa: BLE001
            return None
        if proc.returncode != 0:
            return None
        try:
            cpu_text, mem_text = proc.stdout.strip().split("|", 1)
            cpu = float(cpu_text.replace("%", "").strip())
        except ValueError:
            return None
        return {
            "wall": time.time(),
            "cpu_pct": cpu,
            "rss_mib": self._parse_mem(mem_text.split("/")[0]),
            "anon_mib": None,
        }

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                sample = self._sample_cgroup()
                if sample is None:
                    sample = self._sample_cli()
                if sample is not None and sample.get("cpu_pct") is not None:
                    with self._lock:
                        self.samples.append(sample)
            except Exception:  # noqa: BLE001 - sampling must not kill the trial
                pass
            self._stop_event.wait(self.interval)

    def stop(self) -> List[Dict[str, Any]]:
        self._stop_event.set()
        self.join(timeout=15)
        with self._lock:
            return list(self.samples)


def core_container_id() -> str:
    proc = run([CONTAINER_CLI, "ps", "-q", "--filter", "name=core_engine"], check=False)
    container_id = proc.stdout.strip().splitlines()[0] if proc.stdout.strip() else ""
    if not container_id:
        proc = compose("ps", "-q", "core_engine", check=False)
        container_id = proc.stdout.strip().splitlines()[0] if proc.stdout.strip() else ""
    if not container_id:
        raise RuntimeError("core_engine container is not running")
    return container_id


# ---------------------------------------------------------------------------
# injection and analysis
# ---------------------------------------------------------------------------


class TelemetryPublisher:
    """Dedicated MQTT client used only to publish benchmark telemetry.

    Telemetry must not share a client with the command recorder.  A paho client
    that both publishes telemetry and subscribes to ``smart_building/commands/#``
    serialises outgoing PUBLISH frames behind inbound command callbacks, which
    inserts up to one pacing interval into a subset of measured command
    latencies.  That delay is an instrumentation artifact, so the harness keeps
    the measuring subscriber and the injecting publisher on separate sockets.
    """

    def __init__(self) -> None:
        client_id = f"telemetry_{uuid.uuid4().hex[:8]}"
        try:
            self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
        except AttributeError:  # paho-mqtt 1.x
            self.client = mqtt.Client(client_id=client_id)

    def start(self) -> "TelemetryPublisher":
        self.client.connect(BROKER, PORT, 60)
        self.client.loop_start()
        return self

    def stop(self) -> None:
        self.client.loop_stop()
        self.client.disconnect()


def host_state() -> Dict[str, Any]:
    """Co-tenancy snapshot so a contaminated trial can be spotted afterwards."""
    try:
        load1, load5, load15 = os.getloadavg()
    except OSError:
        load1 = load5 = load15 = None

    def pressure_of(path: str) -> Optional[Dict[str, float]]:
        try:
            for line in Path(path).read_text().splitlines():
                if line.startswith("some"):
                    return {
                        key: float(value)
                        for key, value in (part.split("=", 1) for part in line.split()[1:])
                    }
        except OSError:
            pass
        return None

    return {
        "loadavg": [load1, load5, load15],
        "cpu_pressure": pressure_of("/proc/pressure/cpu"),
        "io_pressure": pressure_of("/proc/pressure/io"),
    }


async def inject(
    client: mqtt.Client,
    n_events: int,
    rate: float,
    tag: str,
    sensor_topic: str,
    pacing: Optional[Dict[str, float]] = None,
) -> Dict[str, int]:
    """Publish ``n_events`` telemetry packets at ``rate``.

    ``pacing`` (optional) receives the distribution of scheduling lateness: how
    far behind its target slot the injector actually published.  A large tail
    means the *client* was descheduled and the workload arrived as a burst,
    which compresses the adapter timestamps and breaks duration episodes.  That
    is an invalid trial, not an engine result.
    """
    sends: Dict[str, int] = {}
    late_ms: List[float] = []
    start = time.perf_counter()
    for index in range(n_events):
        target_time = start + index / rate
        delay = target_time - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)
        now = time.perf_counter()
        late_ms.append(max(0.0, (now - target_time) * 1000.0))
        probe = f"{tag}-{index}"
        sends[probe] = time.perf_counter_ns()
        client.publish(sensor_topic, W.make_payload(index, probe), qos=0)
    if pacing is not None and late_ms:
        ordered = sorted(late_ms)
        pacing.update(
            {
                "p50_ms": ordered[len(ordered) // 2],
                "p95_ms": ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))],
                "max_ms": ordered[-1],
                "total_sleep_debt_ms": sum(late_ms),
            }
        )
    return sends


async def wait_quiescence(recorder: CommandRecorder, idle: float = 2.0, timeout: float = 90.0) -> float:
    injection_end = time.time()
    deadline = injection_end + timeout
    while time.time() < deadline:
        await asyncio.sleep(0.2)
        last = max(recorder.last_message_wall, injection_end)
        if time.time() - last >= idle:
            return time.time() - injection_end
    return time.time() - injection_end


def percentile(values: List[float], q: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    idx = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return float(ordered[idx])


def summarize(values: List[float]) -> Dict[str, Optional[float]]:
    if not values:
        return {
            "count": 0,
            "mean": None,
            "median": None,
            "stdev": None,
            "p95": None,
            "p99": None,
            "min": None,
            "max": None,
        }
    return {
        "count": len(values),
        "mean": statistics.mean(values),
        "median": statistics.median(values),
        "stdev": statistics.stdev(values) if len(values) > 1 else 0.0,
        "p95": percentile(values, 0.95),
        "p99": percentile(values, 0.99),
        "min": min(values),
        "max": max(values),
    }


def parse_probe_index(probe: str) -> Optional[int]:
    try:
        return int(probe.rsplit("-", 1)[1])
    except Exception:  # noqa: BLE001
        return None


def analyze_commands(
    records: List[Dict[str, Any]],
    sends: Dict[str, int],
    n_events: int,
    rate: float,
    duration_enabled: bool = True,
    primary_target: str = W.PRIMARY_TARGET,
) -> Dict[str, Any]:
    matched = [r for r in records if r["probe_id"] in sends]
    latencies = [(r["recv_ns"] - sends[r["probe_id"]]) / 1e6 for r in matched]
    primary = [r for r in matched if r["target"] == primary_target]
    primary_latencies = [(r["recv_ns"] - sends[r["probe_id"]]) / 1e6 for r in primary]

    by_target: Dict[str, int] = {}
    for record in matched:
        by_target[record["target"]] = by_target.get(record["target"], 0) + 1

    # Latency from the first hot event of the run that produced the command.
    episode_latencies: List[float] = []
    for record in primary:
        index = parse_probe_index(record["probe_id"])
        if index is None:
            continue
        start_index = W.cycle_start(index)
        start_probe = f"{record['probe_id'].rsplit('-', 1)[0]}-{start_index}"
        if start_probe in sends and W.workload_value(start_index) == W.HOT_VALUE:
            episode_latencies.append((record["recv_ns"] - sends[start_probe]) / 1e6)

    primary_per_probe: Dict[str, int] = {}
    for record in primary:
        primary_per_probe[record["probe_id"]] = primary_per_probe.get(record["probe_id"], 0) + 1
    duplicates = sum(1 for count in primary_per_probe.values() if count > 1)

    expected = (
        W.expected_primary_fires(n_events, rate)
        if duration_enabled
        else sum(1 for i in range(n_events) if W.workload_value(i) == W.HOT_VALUE)
    )
    in_window = sum(1 for value in primary_latencies if value <= 10_000.0)
    return {
        "commands_total": len(matched),
        "commands_per_event": len(matched) / n_events if n_events else None,
        "commands_by_target": by_target,
        "primary_commands": len(primary),
        "expected_primary_commands": expected,
        "primary_completion": (len(primary) / expected) if expected else None,
        "primary_completion_within_10s": (in_window / expected) if expected else None,
        "unmatched_commands": len(records) - len(matched),
        "duplicate_primary_probes": duplicates,
        "latency_ms": {
            "primary_e2e": summarize(primary_latencies),
            "all_e2e": summarize(latencies),
            "episode_to_primary_command": summarize(episode_latencies),
        },
        "latency_trace_primary_ms": primary_latencies,
    }


def summarize_resources(samples: List[Dict[str, Any]], injection_start: float, injection_end: float) -> Dict[str, Any]:
    during = [s for s in samples if injection_start <= s["wall"] <= injection_end]
    before = [s for s in samples if s["wall"] < injection_start]
    after = [s for s in samples if s["wall"] > injection_end]
    cpu_during = [s["cpu_pct"] for s in during]
    rss_during = [s["rss_mib"] for s in during if s["rss_mib"] is not None]
    return {
        "samples": samples,
        "during": {
            "cpu_pct": summarize(cpu_during),
            "rss_mib": summarize(rss_during),
        },
        "idle_before": {
            "cpu_pct": summarize([s["cpu_pct"] for s in before]),
            "rss_mib": summarize([s["rss_mib"] for s in before if s["rss_mib"] is not None]),
        },
        "idle_after": {
            "cpu_pct": summarize([s["cpu_pct"] for s in after]),
            "rss_mib": summarize([s["rss_mib"] for s in after if s["rss_mib"] is not None]),
        },
    }


def summarize_server(snapshot: Dict[str, Any], rate: float) -> Dict[str, Any]:
    phases = snapshot.get("phases", {})
    out: Dict[str, Any] = {"record_count": snapshot.get("record_count")}
    for name, stats in phases.items():
        out[name] = {
            "mean_ms": (stats["mean"] / 1e6) if stats.get("mean") is not None else None,
            "p50_ms": (stats["p50"] / 1e6) if stats.get("p50") is not None else None,
            "p95_ms": (stats["p95"] / 1e6) if stats.get("p95") is not None else None,
            "p99_ms": (stats["p99"] / 1e6) if stats.get("p99") is not None else None,
            "max_ms": (stats["max"] / 1e6) if stats.get("max") is not None else None,
            "count": stats.get("count", 0),
        }
    mean_total = out.get("total_ns", {}).get("mean_ms")
    out["mu_events_s"] = (1000.0 / mean_total) if mean_total else None
    out["rho"] = (rate / out["mu_events_s"]) if out.get("mu_events_s") else None
    out["candidates"] = snapshot.get("candidates")
    out["suppressed"] = snapshot.get("suppressed")
    return out


async def run_trial(
    config_name: str,
    trial_index: int,
    n_events: int,
    rate: float,
    warmup: int,
    sensor_topic: str = W.SENSOR_TOPIC,
    is_core: bool = True,
    collect_resources: bool = True,
    primary_target: str = W.PRIMARY_TARGET,
    duration_override: Optional[bool] = None,
) -> Dict[str, Any]:
    if is_core:
        try:
            http_json("/status", timeout=5)
        except Exception as exc:  # noqa: BLE001 - distinguish stack death from data
            raise RuntimeError(
                f"core engine unreachable before {config_name} trial {trial_index + 1}: {exc}\n"
                "The container stack is not running. Check `$COMPOSE_CMD ps`, "
                "restart the container engine if needed, run `$COMPOSE_CMD up -d`, "
                "then rerun the harness."
            ) from exc
    recorder = CommandRecorder(W.COMMAND_PREFIX + "#")
    recorder.start()
    publisher = TelemetryPublisher().start()
    try:
        # Warm-up, then discard its state so the measured trial starts clean.
        await inject(publisher.client, warmup, rate, tag=f"warm-{config_name}-{trial_index}", sensor_topic=sensor_topic)
        await wait_quiescence(recorder, idle=0.6, timeout=30)
        await asyncio.sleep(0.15)
        if is_core:
            reset_measurement_state()
        elif config_name == "nodered_stateful":
            publisher.client.publish(sensor_topic, json.dumps({"reset": True}), qos=0)
            await asyncio.sleep(0.15)
        recorder.clear()

        sampler = None
        container_id = None
        if collect_resources and is_core:
            container_id = core_container_id()
            sampler = ResourceSampler(container_id)
            sampler.start()

        tag = f"{config_name}-t{trial_index}"
        pacing: Dict[str, float] = {}
        host_before = host_state()
        injection_start = time.time()
        sends = await inject(publisher.client, n_events, rate, tag=tag, sensor_topic=sensor_topic, pacing=pacing)
        injection_end = time.time()
        drain_s = await wait_quiescence(recorder, idle=0.8, timeout=90)
        await asyncio.sleep(0.2)
        host_after = host_state()

        resource_samples = sampler.stop() if sampler else []
        records = recorder.snapshot()

        metrics_snapshot = http_json("/metrics/events?reset=true", timeout=30) if is_core else {}
        duration_enabled = False
        if duration_override is not None:
            duration_enabled = duration_override
        elif is_core:
            duration_enabled = not bool(metrics_snapshot.get("config", {}).get("ablate_duration"))
        analysis = analyze_commands(
            records,
            sends,
            n_events,
            rate,
            duration_enabled=duration_enabled,
            primary_target=primary_target,
        )
        result: Dict[str, Any] = {
            "config": config_name,
            "trial": trial_index,
            "n_events": n_events,
            "rate_hz": rate,
            "actual_rate_hz": n_events / (injection_end - injection_start) if injection_end > injection_start else None,
            "warmup_events": warmup,
            "injection_seconds": injection_end - injection_start,
            "drain_seconds": drain_s,
            "pacing_ms": pacing,
            "host": {"before": host_before, "after": host_after},
            "commands": analysis,
            "server": summarize_server(metrics_snapshot, rate) if is_core else None,
            "metrics_config": metrics_snapshot.get("config") if is_core else None,
            "server_records": metrics_snapshot.get("records") if is_core else None,
            "resources": summarize_resources(resource_samples, injection_start, injection_end) if resource_samples else None,
        }
        return result
    finally:
        publisher.stop()
        recorder.stop()


# ---------------------------------------------------------------------------
# Node-RED baseline (stateless & stateful 8-policy)
# ---------------------------------------------------------------------------


def wait_nodered(timeout: float = 120.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(NODERED_URL + "/flows", timeout=3) as response:
                if response.status == 200:
                    return
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1.0)
    raise RuntimeError("Node-RED did not become ready")


NODERED_STATEFUL_JS = """
const policies = [
    { id: "p1", name: "bench_hvac_duration", priority: 100, target: "bench_hvac", command: "cool", duration_sec: 0.05 },
    { id: "p2", name: "bench_zone_1_duration", priority: 95, target: "bench_zone_1", command: "cool", duration_sec: 0.05 },
    { id: "p3", name: "bench_zone_2_duration", priority: 90, target: "bench_zone_2", command: "cool", duration_sec: 0.05 },
    { id: "p4", name: "bench_zone_3_duration", priority: 85, target: "bench_zone_3", command: "cool", duration_sec: 0.05 },
    { id: "p5", name: "bench_zone_4_duration", priority: 80, target: "bench_zone_4", command: "cool", duration_sec: 0.05 },
    { id: "p6", name: "bench_damper_duration", priority: 75, target: "bench_damper", command: "open", duration_sec: 0.05 },
    { id: "p7", name: "bench_valve_high", priority: 70, target: "bench_valve", command: "open", duration_sec: 0.0 },
    { id: "p8", name: "bench_valve_low", priority: 60, target: "bench_valve", command: "close", duration_sec: 0.0 }
];
let timers = context.get("timers") || {};
if (msg.payload && msg.payload.reset) {
    context.set("timers", {});
    return null;
}
const temp = (msg.payload && typeof msg.payload.temperature === "number") ? msg.payload.temperature : null;
const probe_id = msg.payload ? msg.payload.probe_id : undefined;
if (temp === null) {
    return null;
}
const now = Date.now() / 1000.0;
const candidates = [];
for (let i = 0; i < policies.length; i++) {
    const p = policies[i];
    const cond = temp > 100;
    if (cond) {
        if (p.duration_sec > 0) {
            const st = timers[p.id];
            if (!st) {
                timers[p.id] = { tau0: now, fired: false };
                continue;
            }
            if (st.fired) {
                continue;
            }
            if ((now - st.tau0) < p.duration_sec) {
                continue;
            }
            st.fired = true;
            timers[p.id] = st;
        }
        candidates.push(p);
    } else {
        if (p.duration_sec > 0 && timers[p.id]) {
            delete timers[p.id];
        }
    }
}
context.set("timers", timers);
if (candidates.length === 0) {
    return null;
}
candidates.sort((a, b) => (b.priority - a.priority) || (a.id < b.id ? -1 : 1));
const claimed = {};
const out = [];
for (let i = 0; i < candidates.length; i++) {
    const p = candidates[i];
    if (!claimed[p.target]) {
        claimed[p.target] = p.id;
        out.push({
            topic: "smart_building/commands/" + p.target,
            payload: { command: p.command, _probe_id: probe_id }
        });
    }
}
return [out];
"""


def deploy_nodered_flow() -> None:
    tab = {"id": "tab_bench", "type": "tab", "label": "benchmark", "disabled": False, "info": ""}
    flow = [
        tab,
        {
            "id": "mqtt_in",
            "type": "mqtt in",
            "z": "tab_bench",
            "topic": "smart_building/sensor_benchmark_nr",
            "qos": "0",
            "datatype": "json",
            "broker": "mqtt_broker",
            "wires": [["switch_node"]],
        },
        {
            "id": "switch_node",
            "type": "switch",
            "z": "tab_bench",
            "property": "payload.temperature",
            "propertyType": "msg",
            "rules": [{"t": "gt", "v": "100", "vt": "num"}],
            "checkall": "true",
            "repair": False,
            "outputs": 1,
            "wires": [["mqtt_out"]],
        },
        {
            "id": "mqtt_out",
            "type": "mqtt out",
            "z": "tab_bench",
            "topic": "smart_building/commands/bench_nr",
            "qos": "0",
            "retain": "false",
            "broker": "mqtt_broker",
            "wires": [],
        },
        {
            "id": "mqtt_in_stateful",
            "type": "mqtt in",
            "z": "tab_bench",
            "topic": "smart_building/sensor_benchmark_nr_stateful",
            "qos": "0",
            "datatype": "json",
            "broker": "mqtt_broker",
            "wires": [["fn_stateful"]],
        },
        {
            "id": "fn_stateful",
            "type": "function",
            "z": "tab_bench",
            "name": "Stateful 8-Policy ECA",
            "func": NODERED_STATEFUL_JS,
            "outputs": 1,
            "noerr": 0,
            "initialize": "",
            "finalize": "",
            "libs": [],
            "wires": [["mqtt_out_stateful"]],
        },
        {
            "id": "mqtt_out_stateful",
            "type": "mqtt out",
            "z": "tab_bench",
            "topic": "",
            "qos": "0",
            "retain": "false",
            "broker": "mqtt_broker",
            "wires": [],
        },
        {
            "id": "mqtt_broker",
            "type": "mqtt-broker",
            "name": "Local MQTT",
            "broker": "mosquitto",
            "port": "1883",
            "clientid": "nodered_bench",
            "autoConnect": True,
            "usetls": False,
            "protocolVersion": "4",
            "keepalive": "60",
            "cleansession": True,
        },
    ]
    data = json.dumps(flow).encode("utf-8")
    req = urllib.request.Request(
        NODERED_URL + "/flows",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as response:
        if response.status not in (200, 204):
            raise RuntimeError(f"Node-RED flow deployment returned {response.status}")
    time.sleep(2.5)


# ---------------------------------------------------------------------------
# orchestration
# ---------------------------------------------------------------------------


def save(path: Path, payload: Dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2))
    print(f"wrote {path}")


def archive_raw(result: Dict[str, Any], out_dir: Path) -> None:
    records = result.pop("server_records", None)
    if records is None:
        return
    out_dir.mkdir(parents=True, exist_ok=True)
    name = f"{result['config']}-t{result['trial']}-r{result['rate_hz']:g}.json"
    (out_dir / name).write_text(json.dumps(records))


async def run_main(args: argparse.Namespace) -> None:
    if args.utilization_only:
        compose("up", "-d")
        apply_config("full")
        print("=== utilization-only (full, 50 RPS) ===")
        data = await measure_utilization()
        out = BASE / "utilization_results.json"
        out.write_text(json.dumps(data, indent=2))
        print(f"\nwrote {out}")
        return

    ensure_stack()
    seed_policies()
    wait_nodered()
    deploy_nodered_flow()

    selected = [c.strip() for c in args.configs.split(",") if c.strip()]
    unknown = [c for c in selected if c not in CONFIGS]
    if unknown:
        raise SystemExit(f"unknown configs: {unknown}")

    output: Dict[str, Any] = {
        "complete": False,
        "meta": {
            "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "host": os.uname().nodename,
            "kernel": os.uname().release,
            "events": args.events,
            "rate_hz": args.rate,
            "trials": args.trials,
            "headline_trials": args.headline_trials,
            "warmup": args.warmup,
            "configs": selected,
            "workload": {
                "delta_t_sec": W.DELTA_T_SEC,
                "cycle_hot": W.CYCLE_HOT,
                "cycle_cold": W.CYCLE_COLD,
                "primary_target": W.PRIMARY_TARGET,
                "conflict_target": W.CONFLICT_TARGET,
            },
        },
        "trials": [],
        "nodered": [],
        "nodered_stateful": [],
        "lambda_sweep": [],
        "utilization": None,
    }
    out_path = Path(args.out) if getattr(args, "out", None) else (BASE / "ablation_results.json")

    for config_name in selected:
        snapshot = apply_config(config_name)
        n_trials = args.headline_trials if config_name in HEADLINE_CONFIGS else args.trials
        print(f"\n=== config: {config_name} (n={n_trials}) ===")
        print(f"core config: {snapshot.get('config')}")
        for trial in range(n_trials):
            print(f"  trial {trial + 1}/{n_trials} ...", flush=True)
            result = await run_trial(
                config_name,
                trial,
                args.events,
                args.rate,
                args.warmup,
            )
            output["trials"].append(result)
            archive_raw(result, BASE / "measurements")
            save(out_path, output)
            lat = result["commands"]["latency_ms"]["primary_e2e"]
            mean_text = f"{lat['mean']:.3f}" if lat.get("mean") is not None else "n/a"
            p95_text = f"{lat['p95']:.3f}" if lat.get("p95") is not None else "n/a"
            print(
                f"    primary={result['commands']['primary_commands']}"
                f"/{result['commands']['expected_primary_commands']} "
                f"mean={mean_text} ms p95={p95_text} ms "
                f"total_srv={result['server']['total_ns']['mean_ms']:.3f} ms"
            )

    # Ensure core stack is returned to default pubsub mode after config loop
    apply_config("full")

    # Node-RED baseline (stateless)
    print(f"\n=== config: nodered stateless (n={args.headline_trials}) ===")
    deploy_nodered_flow()
    for trial in range(args.headline_trials):
        print(f"  trial {trial + 1}/{args.headline_trials} ...", flush=True)
        result = await run_trial(
            "nodered",
            trial,
            args.events,
            args.rate,
            args.warmup,
            sensor_topic="smart_building/sensor_benchmark_nr",
            is_core=False,
            collect_resources=False,
            primary_target="bench_nr",
            duration_override=False,
        )
        output["nodered"].append(result)
        archive_raw(result, BASE / "measurements")
        save(out_path, output)
        lat = result["commands"]["latency_ms"]["all_e2e"]
        print(
            f"    commands={result['commands']['commands_total']} "
            f"mean={lat['mean']:.3f} ms p95={lat['p95']:.3f} ms"
        )

    # Node-RED baseline (stateful 8-policy ECA with duration + conflict arbitration)
    print(f"\n=== config: nodered_stateful 8-policy (n={args.headline_trials}) ===")
    for trial in range(args.headline_trials):
        print(f"  trial {trial + 1}/{args.headline_trials} ...", flush=True)
        result = await run_trial(
            "nodered_stateful",
            trial,
            args.events,
            args.rate,
            args.warmup,
            sensor_topic="smart_building/sensor_benchmark_nr_stateful",
            is_core=False,
            collect_resources=False,
            primary_target=W.PRIMARY_TARGET,
            duration_override=True,
        )
        output["nodered_stateful"].append(result)
        archive_raw(result, BASE / "measurements")
        save(out_path, output)
        lat = result["commands"]["latency_ms"]["primary_e2e"]
        print(
            f"    primary={result['commands']['primary_commands']}"
            f"/{result['commands']['expected_primary_commands']} "
            f"commands={result['commands']['commands_total']} "
            f"mean={lat['mean']:.3f} ms p95={lat['p95']:.3f} ms"
        )

    # Lambda sweep for the queueing figure, using the full configuration.
    if args.lambda_sweep:
        apply_config("full")
        print("\n=== lambda sweep (full) ===")
        for rate in [10, 25, 50, 75, 100, 125, 150, 175, 200, 225]:
            n_events = max(450, int(round(rate * 6 / 9.0)) * 9)
            print(f"  lambda={rate} RPS, {n_events} events ...", flush=True)
            result = await run_trial(
                "full",
                99,
                n_events,
                float(rate),
                min(args.warmup, 90),
                collect_resources=False,
            )
            result["sweep_rate_hz"] = rate
            output["lambda_sweep"].append(result)
            archive_raw(result, BASE / "measurements")
            save(out_path, output)

    # Utilization run at 50 RPS for 1,000 events.
    if args.utilization:
        apply_config("full")
        print("\n=== utilization (full, 50 RPS) ===")
        output["utilization"] = await measure_utilization()
        save(out_path, output)

    output["meta"]["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    # Explicit marker so the analysis scripts can refuse a crashed/partial run.
    output["complete"] = True
    save(out_path, output)
    print("\nComplete.")


async def measure_utilization() -> Dict[str, Any]:
    recorder = CommandRecorder(W.COMMAND_PREFIX + "#")
    recorder.start()
    publisher = TelemetryPublisher().start()
    sampler = ResourceSampler(core_container_id())
    try:
        await inject(publisher.client, 200, 50.0, tag="util-warm", sensor_topic=W.SENSOR_TOPIC)
        await wait_quiescence(recorder, idle=1.0, timeout=20)
        reset_measurement_state()
        recorder.clear()
        sampler.start()
        sample_start = time.time()
        await asyncio.sleep(4)
        injection_start = time.time()
        await inject(publisher.client, 1000, 50.0, tag="util", sensor_topic=W.SENSOR_TOPIC)
        injection_end = time.time()
        await wait_quiescence(recorder, idle=2.0, timeout=60)
        await asyncio.sleep(4)
        samples = sampler.stop()
    finally:
        publisher.stop()
        recorder.stop()
    return {
        "rate_hz": 50,
        "n_events": 1000,
        "sample_start": sample_start,
        "injection_start": injection_start,
        "injection_end": injection_end,
        "samples": samples,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configs", default="full,stream,no_duration,no_conflict,no_audit,minimal,uncached")
    parser.add_argument("--events", type=int, default=DEFAULT_EVENTS)
    parser.add_argument("--rate", type=float, default=DEFAULT_RATE)
    parser.add_argument("--trials", type=int, default=DEFAULT_TRIALS)
    parser.add_argument("--headline-trials", type=int, default=15)
    parser.add_argument("--warmup", type=int, default=DEFAULT_WARMUP)
    parser.add_argument("--out", default=None)
    parser.add_argument("--no-lambda-sweep", dest="lambda_sweep", action="store_false")
    parser.add_argument("--no-utilization", dest="utilization", action="store_false")
    parser.add_argument(
        "--utilization-only",
        action="store_true",
        help="re-measure only the CPU/RSS segment, writing utilization_results.json",
    )
    parser.set_defaults(lambda_sweep=True, utilization=True)
    return parser.parse_args()


if __name__ == "__main__":
    try:
        asyncio.run(run_main(parse_args()))
    except KeyboardInterrupt:
        sys.exit(130)
