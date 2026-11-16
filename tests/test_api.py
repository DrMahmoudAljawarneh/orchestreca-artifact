import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport
from policy_engine.api import app
from policy_engine.database import get_db, get_redis
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from policy_engine.models import Base

TEST_DATABASE_URL = "sqlite+aiosqlite:///:memory:"
engine = create_async_engine(TEST_DATABASE_URL, echo=False)
TestingSessionLocal = sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)

async def override_get_db():
    async with TestingSessionLocal() as session:
        yield session

class MockRedis:
    async def aclose(self): pass

    async def publish(self, channel, payload): return 1

async def override_get_redis():
    yield MockRedis()

app.dependency_overrides[get_db] = override_get_db
app.dependency_overrides[get_redis] = override_get_redis

@pytest_asyncio.fixture(autouse=True)
async def setup_db():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)

@pytest.mark.asyncio
async def test_status():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.get("/status")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "policy-engine-core"}

@pytest.mark.asyncio
async def test_create_and_process_policy():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        policy_data = {
            "name": "Test Policy",
            "description": "A test policy",
            "type": "obligation",
            "priority": 100,
            "enabled": True,
            "scope": [{"domain": "test", "tenant": "t1"}],
            "event_trigger": {
                "type": "device_event",
                "spec": {"type": "temp_change"}
            },
            "conditions": [{
                "operator": "AND",
                "predicates": [
                    {"target": "payload.temperature", "operator": "<", "value": 20}
                ]
            }],
            "actions": [
                {
                    "type": "device_command",
                    "target": "heater_1",
                    "params": {"power": "on"}
                }
            ]
        }
        
        response = await ac.post("/policies", json=policy_data)
        assert response.status_code == 200
        
        event_data = {
            "source": "sensor_1",
            "type": "temp_change",
            "domain": "test",
            "tenant": "t1",
            "payload": {"temperature": 18}
        }
        
        event_response = await ac.post("/events/process", json=event_data)
        assert event_response.status_code == 200
        event_res_json = event_response.json()
        assert event_res_json["processed"] == 1
        assert event_res_json["results"][0]["status"] == "success"


@pytest.mark.asyncio
async def test_audit_reset_clears_rows():
    from policy_engine.models import AuditLogModel

    async with TestingSessionLocal() as session:
        session.add_all(
            [
                AuditLogModel(policy_id="p1", event_id="e1", action_executed="[]", status="success"),
                AuditLogModel(policy_id="p2", event_id="e2", action_executed="[]", status="success"),
            ]
        )
        await session.commit()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        response = await ac.post("/audit/reset")
        assert response.status_code == 200
        assert response.json()["deleted"] == 2
        assert (await ac.get("/audit")).json() == []
        # Idempotent: a second reset deletes nothing and still succeeds.
        second = await ac.post("/audit/reset")
        assert second.status_code == 200
        assert second.json()["deleted"] == 0
