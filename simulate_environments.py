import asyncio
import json
import time
import subprocess
import paho.mqtt.client as mqtt
from policy_engine.database import AsyncSessionLocal, init_db
from policy_engine.models import PolicyModel
from sqlalchemy import delete

BROKER = "localhost"
PORT = 1883

async def seed_multi_domain_policies():
    await init_db()
    async with AsyncSessionLocal() as db:
        await db.execute(delete(PolicyModel))
        
        policies = [
            # 1. Smart Home
            PolicyModel(
                name="Smart Home Lighting",
                description="Turn on lights if motion detected in dark room",
                type="obligation",
                priority=10,
                enabled=True,
                scope=[{"domain": "smart_home"}],
                event_trigger={"type": "device_event", "spec": {"type": "mqtt_device_event"}},
                conditions=[{
                    "operator": "AND",
                    "duration_sec": 5,
                    "predicates": [
                        {"target": "motion", "operator": "==", "value": True},
                        {"target": "light_lux", "operator": "<", "value": 30}
                    ]
                }],
                actions=[{
                    "type": "device_command",
                    "target": "lights.living_room",
                    "params": {"command": "turn_on", "brightness": 100}
                }]
            ),
            # 2. Smart Manufacturing
            PolicyModel(
                name="CNC Emergency Stop",
                description="Stop CNC if vibration is too high for 10s",
                type="obligation",
                priority=100,
                enabled=True,
                scope=[{"domain": "smart_manufacturing"}],
                event_trigger={"type": "device_event", "spec": {"type": "mqtt_device_event"}},
                conditions=[{
                    "operator": "AND",
                    "duration_sec": 10,
                    "predicates": [
                        {"target": "vibration_hz", "operator": ">", "value": 500}
                    ]
                }],
                actions=[{
                    "type": "device_command",
                    "target": "cnc.machine_1",
                    "params": {"command": "emergency_stop"}
                }]
            ),
            # 3. Smart Agriculture
            PolicyModel(
                name="Greenhouse Irrigation",
                description="Turn on pump if soil is dry for 3s",
                type="obligation",
                priority=50,
                enabled=True,
                scope=[{"domain": "smart_agriculture"}],
                event_trigger={"type": "device_event", "spec": {"type": "mqtt_device_event"}},
                conditions=[{
                    "operator": "AND",
                    "duration_sec": 3,
                    "predicates": [
                        {"target": "moisture_pct", "operator": "<", "value": 20}
                    ]
                }],
                actions=[{
                    "type": "device_command",
                    "target": "pump.zone_1",
                    "params": {"command": "turn_on", "duration_mins": 30}
                }]
            )
        ]
        
        db.add_all(policies)
        await db.commit()
        print("Injected Smart Home, Smart Manufacturing, and Smart Agriculture policies.")

def restart_engine():
    print("Restarting core_engine to load policies...")
    subprocess.run(["docker", "compose", "restart", "core_engine"], check=True)
    time.sleep(5)

def run_simulation():
    client = mqtt.Client(client_id="multi_env_sim")
    client.connect(BROKER, PORT, 60)
    client.loop_start()
    
    # 1. Simulate Smart Agriculture (dry soil for 3s)
    print("--- Simulating Smart Agriculture (Moisture drop to 15%) ---")
    for i in range(4):
        print(f"Sec {i}: Publishing moisture=15%")
        client.publish("smart_agriculture/sensor/soil", json.dumps({"moisture_pct": 15}))
        time.sleep(1)
        
    print("\n--- Simulating Smart Home (Motion in Dark Room for 5s) ---")
    for i in range(6):
        print(f"Sec {i}: Publishing motion=True, light_lux=20")
        client.publish("smart_home/sensor/living_room", json.dumps({"motion": True, "light_lux": 20}))
        time.sleep(1)
        
    print("\n--- Simulating Smart Manufacturing (CNC Vibration Spike for 10s) ---")
    for i in range(12):
        print(f"Sec {i}: Publishing vibration_hz=550")
        client.publish("smart_manufacturing/sensor/cnc", json.dumps({"vibration_hz": 550}))
        time.sleep(1)
        
    client.loop_stop()
    client.disconnect()
    print("\nSimulation complete. We will check core_engine logs to verify triggered actions!")

async def main():
    await seed_multi_domain_policies()
    restart_engine()
    run_simulation()

if __name__ == "__main__":
    asyncio.run(main())
