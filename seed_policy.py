import asyncio
from policy_engine.database import AsyncSessionLocal, init_db
from policy_engine.models import PolicyModel

async def seed():
    await init_db()
    async with AsyncSessionLocal() as db:
        policy = PolicyModel(
            name="High Temp Cooling",
            description="Turn on AC when temp is high",
            type="obligation",
            priority=100,
            enabled=True,
            scope=[{"domain": "smart_building"}],
            event_trigger={"type": "device_event", "spec": {"type": "mqtt_device_event"}},
            conditions=[{
                "operator": "AND",
                "duration_sec": 10,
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
        db.add(policy)
        await db.commit()
        print("Test policy successfully injected into database.")

asyncio.run(seed())
