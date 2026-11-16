#!/usr/bin/env python3
"""Measure event loss across a Redis restart for both transports.

This reproduces the probe described in ``MEASUREMENT.md``: inject 1,000 MQTT
telemetry events at 100 RPS, restart Redis in the middle of the run, and count
how many events reach an actuator command.  The script reports two independent
views:

* **transport view** -- stream length, consumer-group lag, and pending count
  (stream mode only).  ``lag == 0`` and ``pending == 0`` mean every event was
  delivered to the core, independently of the MQTT action path.
* **end-to-end view** -- distinct probe IDs observed on the command topic,
  which is the number quoted in the paper.

Usage (podman):
    podman-compose up -d --build
    podman-compose exec -T core_engine python seed_ablation.py
    python3 gap_check.py --transport stream --out gap_stream.json
    python3 gap_check.py --transport pubsub --out gap_pubsub.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import time
import urllib.request
import uuid
from typing import Dict, List

import paho.mqtt.client as mqtt
import redis

BASE = os.path.dirname(os.path.abspath(__file__))
SENSOR_TOPIC = "smart_building/sensor_benchmark"
COMMAND_FILTER = "smart_building/commands/#"
HOT_VALUE = 105.0
STREAM = os.getenv("EVENT_STREAM", "orchestreca_events_stream")
GROUP = os.getenv("EVENT_CONSUMER_GROUP", "orchestreca_core")
REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379")
CORE_URL = os.getenv("CORE_URL", "http://127.0.0.1:8000")


class CommandRecorder:
    def __init__(self) -> None:
        self.records: List[Dict] = []
        self.connected = __import__("threading").Event()
        try:
            self.client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"gap_{uuid.uuid4().hex[:10]}",
            )
        except AttributeError:  # paho-mqtt 1.x
            self.client = mqtt.Client(client_id=f"gap_{uuid.uuid4().hex[:10]}")
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        rc = getattr(reason_code, "value", reason_code)
        if rc == 0:
            client.subscribe(COMMAND_FILTER, qos=0)
            self.connected.set()

    def _on_message(self, client, userdata, msg):
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except Exception:  # noqa: BLE001 - malformed command
            payload = {}
        probe = payload.get("_probe_id") or payload.get("probe_id")
        if probe is None:
            return
        self.records.append(
            {
                "probe_id": probe,
                "target": msg.topic.rsplit("/", 1)[-1],
                "recv": time.time(),
            }
        )

    def start(self, timeout: float = 15.0) -> None:
        self.client.connect("127.0.0.1", 1883, 60)
        self.client.loop_start()
        if not self.connected.wait(timeout):
            raise RuntimeError("command recorder did not connect to Mosquitto")

    def stop(self) -> None:
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:  # noqa: BLE001
            pass


def reset_temporal_state() -> int:
    """Clear latched duration timers so every run starts a fresh episode."""
    r = redis.from_url(REDIS_URL, decode_responses=True)
    removed = 0
    for key in r.scan_iter("policy_state:*"):
        r.delete(key)
        removed += 1
    return removed


def stream_state() -> Dict[str, object]:
    try:
        r = redis.from_url(REDIS_URL, decode_responses=True)
        r.ping()
        length = r.xlen(STREAM)
        groups = r.xinfo_groups(STREAM)
        group = next((g for g in groups if g.get("name") == GROUP), None)
        pending = r.xpending(STREAM, GROUP) if group else None
        return {
            "reachable": True,
            "xlen": length,
            "group": group,
            "pending": pending,
        }
    except Exception as exc:  # noqa: BLE001 - Redis may be down mid-restart
        return {"reachable": False, "error": str(exc)}


def compose_restart(compose_cmd: str, service: str) -> None:
    cmd = compose_cmd.split() + ["restart", service]
    print(f"[gap] {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, cwd=BASE, check=False)


def core_request(path: str, method: str = "GET", payload=None) -> Dict[str, object]:
    url = f"{CORE_URL}{path}"
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def core_event_count() -> int:
    try:
        return int(core_request("/metrics/events").get("record_count", 0))
    except Exception as exc:  # noqa: BLE001 - core may be restarting
        print(f"[gap] could not read core metrics: {exc}", flush=True)
        return -1


async def inject(client: mqtt.Client, n: int, rate: float, prefix: str) -> None:
    interval = 1.0 / rate
    next_at = time.perf_counter()
    for i in range(n):
        now = time.perf_counter()
        if next_at > now:
            await asyncio.sleep(next_at - now)
        probe = f"{prefix}-{i:04d}"
        payload = json.dumps(
            {"temperature": HOT_VALUE, "probe_id": probe}, separators=(",", ":")
        )
        client.publish(SENSOR_TOPIC, payload, qos=0)
        next_at += interval


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=1000)
    parser.add_argument("--rate", type=float, default=100.0)
    parser.add_argument("--restart-at", type=float, default=4.0,
                        help="seconds after injection starts (negative disables)")
    parser.add_argument("--restart-service", default="redis")
    parser.add_argument("--compose-cmd", default=os.getenv("COMPOSE_CMD", "podman-compose"))
    parser.add_argument("--transport", default=os.getenv("EVENT_TRANSPORT", "pubsub"),
                        choices=["pubsub", "stream"])
    parser.add_argument("--settle", type=float, default=6.0,
                        help="seconds to drain after the last event")
    parser.add_argument("--out", default=None)
    args = parser.parse_args()

    prefix = f"gap{args.transport[:2]}-{int(time.time()) % 100000}"
    recorder = CommandRecorder()
    recorder.start()
    try:
        before = stream_state()
        cleared = reset_temporal_state()
        print(f"[gap] transport={args.transport} prefix={prefix}", flush=True)
        print(f"[gap] cleared {cleared} temporal-state keys", flush=True)
        print(f"[gap] stream before: {before}", flush=True)
        try:
            core_request("/metrics/reset", method="POST", payload={})
        except Exception as exc:  # noqa: BLE001 - metrics are optional evidence
            print(f"[gap] could not reset core metrics: {exc}", flush=True)

        restarted = False
        inject_task = asyncio.create_task(
            inject(recorder.client, args.events, args.rate, prefix)
        )
        if args.restart_at >= 0:
            await asyncio.sleep(args.restart_at)
            compose_restart(args.compose_cmd, args.restart_service)
            restarted = True
        await inject_task
        await asyncio.sleep(args.settle)

        after = stream_state()
        core_events = core_event_count()
        probes = {r["probe_id"] for r in recorder.records}
        expected = {f"{prefix}-{i:04d}" for i in range(args.events)}
        delivered = sorted(expected & probes)
        missing = sorted(expected - probes)

        result = {
            "transport": args.transport,
            "events": args.events,
            "rate": args.rate,
            "restarted": restarted,
            "stream_before": before,
            "stream_after": after,
            "core_events_processed": core_events,
            "commands_observed": len(recorder.records),
            "probes_with_command": len(delivered),
            "probes_missing_command": len(missing),
            "missing_first": missing[:5],
            "missing_last": missing[-5:],
            "targets": sorted({r["target"] for r in recorder.records}),
        }
        print(json.dumps(result, indent=2, default=str), flush=True)
        if args.out:
            with open(os.path.join(BASE, args.out), "w") as fh:
                json.dump(result, fh, indent=2, default=str)
            print(f"[gap] wrote {args.out}", flush=True)
    finally:
        recorder.stop()


if __name__ == "__main__":
    asyncio.run(main())
