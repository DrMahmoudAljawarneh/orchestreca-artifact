from fastapi import FastAPI, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy import delete
from typing import List
import uuid
import logging
import os

from .schema import PolicyCreate, PolicyResponse, EventSchema
from .models import PolicyModel, AuditLogModel
from .database import get_db, init_db, get_redis
from .core import PolicyEngineCore, _audit_lock
from .metrics import metrics

from dashboard.router import router as dashboard_router
from .redis_subscriber import subscriber

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())

api_description = """
# OrchestrECA API 🚀
Welcome to the core evaluation engine of OrchestrECA.

This API provides the endpoints required to manage **Policies**, manually trigger **Events**, and check system health.

## ⚙️ Architecture 
- **Go MQTT Adapter:** Ingests telemetry via Mosquitto.
- **Python Core Engine:** You are here! Evaluates conditions against rules.
- **Node Action Executor:** Dispatches physical device commands.

### 📝 Core Features
* **Policy Engine:** Create advanced rules with nested conditions.
* **Event Pipeline:** Trigger simulated events for end-to-end testing.
* **Real-time:** Dashboard websocket integration.

Visit the [ReDoc](/redoc) version for a more linear documentation layout.
"""

tags_metadata = [
    {
        "name": "Policies",
        "description": "Operations with policy rules. Create, read, and delete obligation policies.",
    },
    {
        "name": "Events",
        "description": "Trigger simulated events directly through the core engine.",
    },
    {
        "name": "System",
        "description": "Health checks and system status.",
    },
]

app = FastAPI(
    title="OrchestrECA - Core Engine API", 
    version="1.0.0",
    description=api_description,
    openapi_tags=tags_metadata,
    contact={
        "name": "OrchestrECA Documentation Team"
    }
)

from fastapi.middleware.cors import CORSMiddleware

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(dashboard_router)

@app.on_event("startup")
async def startup_event():
    await init_db()
    await subscriber.start()

@app.on_event("shutdown")
async def shutdown_event():
    await subscriber.stop()

@app.post("/policies", response_model=PolicyResponse, tags=["Policies"], summary="Create a new Policy", description="Injects a new policy rule into the SQLite database. The engine evaluates events against enabled policies in real-time.")
async def create_policy(policy: PolicyCreate, db: AsyncSession = Depends(get_db)):
    db_policy = PolicyModel(
        name=policy.name,
        description=policy.description,
        type=policy.type.value,
        priority=policy.priority,
        enabled=policy.enabled,
        scope=[s.model_dump() for s in policy.scope],
        event_trigger=policy.event_trigger.model_dump(),
        conditions=[c.model_dump() for c in policy.conditions],
        actions=[a.model_dump() for a in policy.actions]
    )
    db.add(db_policy)
    await db.commit()
    await db.refresh(db_policy)
    PolicyEngineCore.invalidate_cache()
    return db_policy

@app.post("/policies/reload", tags=["Policies"], summary="Reload Active Policy Cache", description="Invalidates and reloads the in-memory active policy cache from SQLite.")
async def reload_policies(db: AsyncSession = Depends(get_db)):
    PolicyEngineCore.invalidate_cache()
    core = PolicyEngineCore(db)
    await core.get_active_policies_for_event("__preload__")
    count = len(PolicyEngineCore._cached_policies or [])
    return {"status": "reloaded", "active_policies": count}

@app.get("/policies", response_model=List[PolicyResponse], tags=["Policies"], summary="List all Policies", description="Retrieves a list of all policies currently stored in the database.")
async def list_policies(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(PolicyModel))
    policies = result.scalars().all()
    return policies

@app.get("/policies/{policy_id}", response_model=PolicyResponse, tags=["Policies"], summary="Get a specific Policy", description="Fetches a single policy by its unique ID.")
async def get_policy(policy_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(PolicyModel).where(PolicyModel.id == policy_id))
    policy = result.scalar_one_or_none()
    if not policy:
        raise HTTPException(status_code=404, detail="Policy not found")
    return policy

@app.post("/events/process", tags=["Events"], summary="Simulate an Event", description="Bypasses the Go Adapter and injects a raw event directly into the Core Engine for evaluation. Useful for testing rule triggers without physical hardware.")
async def process_event(event: EventSchema, db: AsyncSession = Depends(get_db), redis=Depends(get_redis)):
    core = PolicyEngineCore(db, redis)
    event_dict = event.model_dump()
    if "id" not in event_dict or not event_dict["id"]:
        event_dict["id"] = str(uuid.uuid4())
        
    result = await core.process_event(event_dict)
    return result

@app.get("/status", tags=["System"], summary="System Status Check", description="Returns the current health status of the API.")
async def status():
    return {"status": "ok", "service": "policy-engine-core"}

@app.get("/metrics/events", tags=["System"], summary="Per-event phase timings", description="Returns bounded in-process phase timings collected when METRICS_ENABLED=1. Set reset=true to clear the buffer after reading.")
async def metrics_events(reset: bool = False):
    return metrics.snapshot(reset=reset)

@app.post("/metrics/reset", tags=["System"], summary="Reset per-event phase timings")
async def metrics_reset():
    metrics.reset()
    return {"reset": True}

@app.post("/audit/reset", tags=["System"], summary="Clear Audit Logs", description="Deletes every audit row inside the core process. Use this instead of editing the SQLite file from the host, which can corrupt the database while the engine is writing to it.")
async def audit_reset(db: AsyncSession = Depends(get_db)):
    # Serialize with the background audit writer so a DELETE cannot interleave
    # with an in-flight insert on the same database file.
    async with _audit_lock:
        result = await db.execute(delete(AuditLogModel))
        await db.commit()
    return {"deleted": result.rowcount}

@app.get("/audit", tags=["System"], summary="Get Audit Logs")
async def get_audit_logs(db: AsyncSession = Depends(get_db)):
    from .models import AuditLogModel
    result = await db.execute(select(AuditLogModel).order_by(AuditLogModel.timestamp.desc()).limit(100))
    logs = result.scalars().all()
    return logs
