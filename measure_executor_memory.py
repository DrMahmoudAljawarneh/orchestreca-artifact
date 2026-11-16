"""Report the executor's memory-stat components, idle and under load.

Usage::

    python measure_executor_memory.py compiled   # node dist/index.js
    python measure_executor_memory.py tsnode     # npm start (as shipped)

The shipped image runs ``ts-node``, which keeps the compiler resident; the
compiled bundle is the intrinsic executor cost.  Writes
``executor_mem_breakdown_<entry>.json`` and restores the compose-managed
executor on exit.  Run only when no benchmark session is active: it replaces
the live executor container for the duration of the probe.

The working-set estimator used elsewhere (memory.current - inactive_file) can
understate a short-lived process whose own binary pages are counted as
inactive file cache.  This script prints anon, file, inactive_file, slab and
the working set so the paper's footprint claim rests on the components, not on
one derived number.
"""
from __future__ import annotations

import asyncio
import json
import statistics as st
import subprocess
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))

import ablation_workload as W
import experiment_ablation as E

NAME = "executor_mem_probe"
ENTRY = sys.argv[1] if len(sys.argv) > 1 else "compiled"
CMD = ["node", "dist/index.js"] if ENTRY == "compiled" else ["npm", "start"]
MIB = 1024 * 1024


def podman(*args, check=True):
    return subprocess.run(["podman", *args], capture_output=True, text=True, check=check)


def discover_executor() -> tuple[str, str]:
    """Return (image, network) of the compose-managed action executor.

    Both are read from the live container so the probe works regardless of the
    compose project name, which decides Podman's image and network prefixes.
    """
    cid = podman("ps", "-q", "--filter", "name=action_executor").stdout.strip().splitlines()
    if not cid:
        raise SystemExit("action_executor is not running; start the stack first")
    cid = cid[0]
    image = podman("inspect", "-f", "{{.ImageName}}", cid).stdout.strip()
    networks = podman(
        "inspect", "-f", "{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}", cid
    ).stdout.split()
    if not image or not networks:
        raise SystemExit("could not read the executor image or network from Podman")
    return image, networks[0]


def read_mem(cid: str) -> dict:
    base = Path("/sys/fs/cgroup")
    # find the cgroup path of the container
    insp = subprocess.run(
        ["podman", "inspect", "-f", "{{.State.Pid}}", cid], capture_output=True, text=True
    )
    pid = insp.stdout.strip()
    cg = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::")[-1]
    root = base / cg.lstrip("/")
    cur = int((root / "memory.current").read_text())
    stat = {}
    for line in (root / "memory.stat").read_text().splitlines():
        key, value = line.split()
        stat[key] = int(value)
    inactive = stat.get("inactive_file", 0)
    return {
        "current_mib": cur / MIB,
        "anon_mib": stat.get("anon", 0) / MIB,
        "file_mib": stat.get("file", 0) / MIB,
        "inactive_file_mib": inactive / MIB,
        "slab_mib": stat.get("slab", 0) / MIB,
        "working_set_mib": (cur - inactive) / MIB,
    }


def summarise(samples):
    keys = samples[0].keys()
    return {k: {"mean": st.mean(s[k] for s in samples), "max": max(s[k] for s in samples)} for k in keys}


async def main() -> None:
    image, network = discover_executor()
    E.compose("stop", "action_executor")
    podman("rm", "-f", NAME, check=False)
    podman(
        "run", "-d", "--name", NAME, "--network", network,
        "-e", "REDIS_URL=redis://redis:6379",
        "-e", "MQTT_BROKER=mqtt://mosquitto:1883",
        "-e", "ACTION_TRANSPORT=pubsub",
        image, *CMD,
    )
    try:
        deadline = time.time() + 60
        while time.time() < deadline:
            logs = podman("logs", NAME, check=False)
            if "Listening for actions" in logs.stdout + logs.stderr:
                break
            time.sleep(1.0)
        else:
            raise RuntimeError("compiled executor did not subscribe within 60 s")
        cid = podman("ps", "-q", "--filter", f"name={NAME}").stdout.strip()

        time.sleep(3.0)
        idle = []
        end = time.time() + 10.0
        while time.time() < end:
            idle.append(read_mem(cid))
            time.sleep(0.5)

        recorder = E.CommandRecorder(W.COMMAND_PREFIX + "#")
        recorder.start()
        publisher = E.TelemetryPublisher().start()
        try:
            await E.inject(publisher.client, 200, 50.0, tag="mem-warm", sensor_topic=W.SENSOR_TOPIC)
            await E.wait_quiescence(recorder, idle=1.0, timeout=20)
            E.reset_measurement_state()
            recorder.clear()
            during = []
            start = time.time()
            sampler_running = True

            async def sample():
                while sampler_running:
                    during.append(read_mem(cid))
                    await asyncio.sleep(0.5)

            task = asyncio.create_task(sample())
            await E.inject(publisher.client, 1000, 50.0, tag="mem", sensor_topic=W.SENSOR_TOPIC)
            await E.wait_quiescence(recorder, idle=2.0, timeout=60)
            await asyncio.sleep(1.0)
            sampler_running = False
            await task
        finally:
            publisher.stop()
            recorder.stop()

        payload = {
            "entrypoint": " ".join(CMD),
            "idle": summarise(idle),
            "during": summarise(during),
            "n_idle": len(idle),
            "n_during": len(during),
            "commands": recorder.snapshot() and len(recorder.snapshot()),
            "window_seconds": time.time() - start,
        }
        print(json.dumps(payload, indent=2))
        Path(BASE / f"executor_mem_breakdown_{ENTRY}.json").write_text(
            json.dumps(payload, indent=2)
        )
    finally:
        podman("rm", "-f", NAME, check=False)
        E.compose("up", "-d", "action_executor")


if __name__ == "__main__":
    asyncio.run(main())
