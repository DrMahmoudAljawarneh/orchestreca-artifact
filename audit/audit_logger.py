import logging
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from typing import List, Dict, Any
from policy_engine.models import AuditLogModel
import json

logger = logging.getLogger(__name__)

class AuditLogger:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def log_event(self, policy_id: str, event_id: str, action_executed: str, status: str, details: Dict[str, Any] = None):
        """
        Records an audit log entry for compliance tracking.
        """
        audit_entry = AuditLogModel(
            policy_id=policy_id,
            event_id=event_id,
            action_executed=action_executed,
            status=status,
            details=details or {}
        )
        self.db.add(audit_entry)
        await self.db.commit()
        logger.info(f"Audit log created for policy {policy_id} on event {event_id}")

    async def query_compliance(self, filters: Dict[str, Any]) -> List[AuditLogModel]:
        """
        Queries audit logs based on compliance filters (e.g., date ranges, specific devices).
        """
        stmt = select(AuditLogModel)
        if "policy_id" in filters:
            stmt = stmt.where(AuditLogModel.policy_id == filters["policy_id"])
        if "status" in filters:
            stmt = stmt.where(AuditLogModel.status == filters["status"])
            
        result = await self.db.execute(stmt)
        return result.scalars().all()
