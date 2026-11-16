import uuid
from datetime import datetime
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import Column, String, Integer, JSON, DateTime, ForeignKey
from .models import Base, PolicyModel

class PolicyVersionModel(Base):
    __tablename__ = "policy_versions"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    policy_id = Column(String, ForeignKey("policies.id"))
    version = Column(Integer)
    data = Column(JSON)
    changed_by = Column(String)
    changed_at = Column(DateTime, default=datetime.utcnow)

class VersionManager:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def save_version(self, policy: PolicyModel, changed_by: str = "system"):
        version_record = PolicyVersionModel(
            policy_id=policy.id,
            version=policy.version,
            data={
                "name": policy.name,
                "description": policy.description,
                "type": policy.type,
                "priority": policy.priority,
                "enabled": policy.enabled,
                "scope": policy.scope,
                "event_trigger": policy.event_trigger,
                "conditions": policy.conditions,
                "actions": policy.actions,
            },
            changed_by=changed_by
        )
        self.db.add(version_record)
        await self.db.commit()
