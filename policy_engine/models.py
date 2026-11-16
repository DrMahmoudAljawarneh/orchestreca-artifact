from sqlalchemy import Column, String, Integer, Boolean, DateTime, JSON, ForeignKey
from sqlalchemy.orm import declarative_base
from datetime import datetime
import uuid

Base = declarative_base()

class PolicyModel(Base):
    __tablename__ = "policies"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    name = Column(String, nullable=False)
    description = Column(String)
    type = Column(String, nullable=False)
    priority = Column(Integer, default=50)
    enabled = Column(Boolean, default=True)
    scope = Column(JSON, default=list) # List of dicts
    
    event_trigger = Column(JSON, nullable=False)
    conditions = Column(JSON, default=list)
    actions = Column(JSON, default=list)
    
    conflict_resolution = Column(JSON, default=dict)
    
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    version = Column(Integer, default=1)

class AuditLogModel(Base):
    __tablename__ = "audit_logs"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    timestamp = Column(DateTime, default=datetime.utcnow)
    policy_id = Column(String, ForeignKey("policies.id"))
    event_id = Column(String)
    action_executed = Column(String)
    status = Column(String) # success, failure
    details = Column(JSON)
