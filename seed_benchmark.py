import asyncio
from policy_engine.database import AsyncSessionLocal, init_db
from policy_engine.models import PolicyModel

async def seed():
    await init_db()
    async with AsyncSessionLocal() as db:
        policy = PolicyModel(
            name="Benchmark Policy",
            description="Immediate trigger for benchmarking",
            type="obligation",
            priority=200,
            enabled=True,
            scope=[],
            event_trigger={"type": "device_event", "spec": {"type": "mqtt_device_event"}},
            conditions=[{
                "operator": "AND",
                "predicates": [
                    {"target": "temperature", "operator": ">", "value": 100}
                ]
            }],
            actions=[{
                "type": "device_command",
                "target": "benchmark_hvac",
                "params": {"command": "bench_ack"}
            }]
        )
        db.add(policy)
        await db.commit()
        print("Benchmark policy injected.")

asyncio.run(seed())
