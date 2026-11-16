from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Depends
from typing import List
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy import func, desc
from policy_engine.database import get_db
from policy_engine.models import AuditLogModel, PolicyModel
import asyncio
import json

router = APIRouter(prefix="/dashboard", tags=["dashboard"])

class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass

manager = ConnectionManager()

@router.websocket("/ws/events")
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for real-time system monitoring.
    """
    await manager.connect(websocket)
    try:
        while True:
            # Keep connection open, client might send pings
            data = await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

@router.get("/analytics/most_fired_policies")
async def get_most_fired_policies(db: AsyncSession = Depends(get_db)):
    """
    Analytics: Returns the most frequently triggered policies.
    """
    stmt = (
        select(AuditLogModel.policy_id, func.count(AuditLogModel.id).label('firings'))
        .group_by(AuditLogModel.policy_id)
        .order_by(desc('firings'))
        .limit(10)
    )
    result = await db.execute(stmt)
    records = result.all()
    
    # Enrich with policy names
    data = []
    for row in records:
        policy_id, count = row
        p_res = await db.execute(select(PolicyModel).where(PolicyModel.id == policy_id))
        policy = p_res.scalar_one_or_none()
        name = policy.name if policy else "Unknown"
        data.append({"policy_id": policy_id, "name": name, "firings": count})
        
    return data

@router.get("/analytics/action_status")
async def get_action_status_metrics(db: AsyncSession = Depends(get_db)):
    """
    Analytics: Success vs Failure rates of actions.
    """
    stmt = (
        select(AuditLogModel.status, func.count(AuditLogModel.id).label('count'))
        .group_by(AuditLogModel.status)
    )
    result = await db.execute(stmt)
    records = result.all()
    
    return {row[0]: row[1] for row in records}

@router.get("/admin/health")
async def get_system_health():
    """
    Admin Panel: System health metrics.
    """
    return {
        "status": "healthy",
        "active_ws_connections": len(manager.active_connections),
        "db_status": "connected"
    }

# Helper to broadcast events from core engine
async def broadcast_event(event_type: str, payload: dict):
    await manager.broadcast({
        "type": event_type,
        "data": payload
    })
