import asyncio
import json
import time
import sqlite3
import statistics
import paho.mqtt.client as mqtt
import matplotlib.pyplot as plt
import subprocess

from policy_engine.database import AsyncSessionLocal, init_db
from policy_engine.models import PolicyModel
from sqlalchemy import delete

BROKER = "localhost"
PORT = 1883
NUM_EVENTS = 500
EVENTS_PER_SEC = 50

SENSOR_TOPIC = "smart_building/sensor_scalability"
CMD_TOPIC = "smart_building/commands/hvac.floor_1"

async def inject_dummy_policies(num_policies):
    print(f"Injecting {num_policies} policies into SQLite via ORM...")
    await init_db()
    
    async with AsyncSessionLocal() as db:
        # Delete all policies
        await db.execute(delete(PolicyModel))
        await db.commit()
        
        # Insert Policy 1 (Real)
        policy_real = PolicyModel(
            name="High Temp Cooling",
            description="Turn on AC when temp is high",
            type="obligation",
            priority=100,
            enabled=True,
            scope=[{"domain": "smart_building"}],
            event_trigger={"type": "device_event", "spec": {"type": "mqtt_device_event"}},
            conditions=[{
                "operator": "AND",
                "duration_sec": 0,  # Fast trigger for test
                "predicates": [
                    {"target": "temperature", "operator": ">", "value": 24}
                ]
            }],
            actions=[{
                "type": "device_command",
                "target": "hvac.floor_1",
                "params": {"command": "set_temperature", "value": 20}
            }]
        )
        db.add(policy_real)
        
        # Inject Dummy Policies
        for i in range(2, num_policies + 1):
            dummy = PolicyModel(
                name=f"Dummy Policy {i}",
                description="Scale Test",
                type="obligation",
                priority=1,
                enabled=True,
                scope=[{"domain": "smart_building"}],
                event_trigger={"type": "device_event", "spec": {"type": "mqtt_device_event"}},
                conditions=[{
                    "operator": "AND",
                    "duration_sec": 0,
                    "predicates": [
                        {"target": f"dummy_temp_{i}", "operator": ">", "value": 24}
                    ]
                }],
                actions=[{
                    "type": "device_command",
                    "target": f"dummy.target_{i}",
                    "params": {"command": "set", "value": 1}
                }]
            )
            db.add(dummy)
            
        await db.commit()

def restart_core_engine():
    print("Restarting core_engine to load new policies...")
    subprocess.run(["docker", "compose", "restart", "core_engine"], check=True)
    time.sleep(5)

class ScalabilityRunner:
    def __init__(self):
        self.client = mqtt.Client(client_id="scale_bench")
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.send_times = []
        self.latencies = []
        self.received_count = 0

    def on_connect(self, client, userdata, flags, rc):
        self.client.subscribe(CMD_TOPIC)

    def on_message(self, client, userdata, msg):
        receive_ts = time.time()
        if self.received_count < len(self.send_times):
            send_ts = self.send_times[self.received_count]
            latency = (receive_ts - send_ts) * 1000
            self.latencies.append(latency)
            self.received_count += 1

    async def run(self):
        self.client.connect(BROKER, PORT, 60)
        self.client.loop_start()
        await asyncio.sleep(1)
        
        sleep_interval = 1.0 / EVENTS_PER_SEC
        for i in range(NUM_EVENTS):
            self.send_times.append(time.time())
            # Must match the event trigger signature from seed_policy
            # Note: Core Engine listens to Redis, Go adapter publishes to Redis
            # In the original benchmark, we published to SENSOR_TOPIC
            payload = {"temperature": 105.0} 
            self.client.publish(SENSOR_TOPIC, json.dumps(payload))
            await asyncio.sleep(sleep_interval)
            
        timeout = 5
        while self.received_count < NUM_EVENTS and timeout > 0:
            await asyncio.sleep(1)
            timeout -= 1
            
        self.client.loop_stop()
        self.client.disconnect()
        
        if self.latencies:
            return statistics.mean(self.latencies)
        return 0

async def main():
    policy_counts = [10, 100, 500, 1000]
    avg_latencies = []
    
    for count in policy_counts:
        await inject_dummy_policies(count)
        restart_core_engine()
        
        runner = ScalabilityRunner()
        avg_latency = await runner.run()
        print(f"Policies: {count} -> Avg Latency: {avg_latency:.2f} ms")
        avg_latencies.append(avg_latency)
        
    # Plot
    plt.figure(figsize=(10, 5))
    plt.plot(policy_counts, avg_latencies, marker='o', linestyle='-', color='purple')
    plt.title('System Scalability: Latency vs Active Policies')
    plt.xlabel('Number of Active Policies in SQLite')
    plt.ylabel('Average Evaluation Latency (ms)')
    plt.grid(True)
    plt.savefig('D:/PhD/modren/paper/scalability.png')
    print("Saved scalability.png to paper directory.")

if __name__ == "__main__":
    asyncio.run(main())
