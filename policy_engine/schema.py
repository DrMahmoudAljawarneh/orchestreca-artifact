from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional
from datetime import datetime
from enum import Enum

class PolicyType(str, Enum):
    obligation = "obligation"
    authorization = "authorization"
    delegation = "delegation"

class EventType(str, Enum):
    device_event = "device_event"
    time_based = "time_based"
    aggregated = "aggregated"

class OperatorEnum(str, Enum):
    EQ = "=="
    NEQ = "!="
    LT = "<"
    GT = ">"
    LTE = "<="
    GTE = ">="
    IN = "IN"
    REGEX = "regex"
    EXISTS = "exists"
    AND = "AND"
    OR = "OR"
    NOT = "NOT"

class ActionType(str, Enum):
    device_command = "device_command"
    webhook = "webhook"
    delegation = "delegation"
    conditional_branch = "conditional_branch"

class PredicateSchema(BaseModel):
    target: str
    operator: OperatorEnum
    value: Any

class ConditionSchema(BaseModel):
    operator: OperatorEnum = OperatorEnum.AND
    predicates: List[PredicateSchema]
    duration_sec: Optional[float] = None

class RetrySchema(BaseModel):
    max_attempts: int
    backoff_ms: int

class ActionSchema(BaseModel):
    type: ActionType
    target: str
    params: Dict[str, Any]
    timeout: Optional[int] = None
    retry: Optional[RetrySchema] = None

class ScopeSchema(BaseModel):
    domain: Optional[str] = None
    tenant: Optional[str] = None
    user_id: Optional[str] = None

class EventTriggerSchema(BaseModel):
    type: EventType
    spec: Dict[str, Any]

class PolicySchema(BaseModel):
    name: str
    description: Optional[str] = None
    type: PolicyType
    priority: int = Field(default=50, ge=0, le=100)
    enabled: bool = True
    scope: List[ScopeSchema] = []
    event_trigger: EventTriggerSchema
    conditions: List[ConditionSchema] = []
    actions: List[ActionSchema] = []

class PolicyCreate(PolicySchema):
    pass

class PolicyResponse(PolicySchema):
    id: str
    created_at: datetime
    updated_at: datetime
    version: int

class EventSchema(BaseModel):
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    source: str
    type: str
    domain: str
    tenant: str
    payload: Dict[str, Any]
    metadata: Dict[str, Any] = {}
