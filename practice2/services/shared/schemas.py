"""Pydantic schemas."""
from pydantic import BaseModel, ConfigDict, Field
from typing import Optional
from datetime import datetime
from enum import Enum

class BrokerType(str, Enum):
    RABBITMQ = "rabbitmq"
    REDIS = "redis"

class AlertSeverity(str, Enum):
    WARNING = "warning"
    CRITICAL = "critical"

class IncidentStatus(str, Enum):
    OPEN = "open"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"

class QueueCreate(BaseModel):
    name: str = Field(..., max_length=255)
    broker_type: BrokerType
    broker_host: str = Field(..., max_length=255)
    broker_port: int = Field(..., gt=0, le=65535)
    broker_user: str = "guest"
    broker_password: str = "guest"
    vhost: str = "/"
    queue_name: str = Field(..., max_length=255)

class QueueUpdate(BaseModel):
    name: Optional[str] = None
    broker_host: Optional[str] = None
    broker_port: Optional[int] = None
    is_active: Optional[bool] = None

class QueueResponse(BaseModel):
    id: int
    name: str
    broker_type: BrokerType
    broker_host: str
    broker_port: int
    queue_name: str
    vhost: str
    is_active: bool
    created_at: datetime
    model_config = ConfigDict(from_attributes=True)

class MetricResponse(BaseModel):
    id: int
    queue_id: int
    message_count: int
    consumer_count: int
    publish_rate: float
    deliver_rate: float
    timestamp: datetime
    model_config = ConfigDict(from_attributes=True)

class MetricSnapshot(BaseModel):
    queue_id: int
    queue_name: str
    broker_type: str
    message_count: int = 0
    consumer_count: int = 0
    publish_rate: float = 0.0
    deliver_rate: float = 0.0
    status: str = "ok"

class AlertRuleCreate(BaseModel):
    queue_id: int
    metric_name: str = Field(..., pattern="^(message_count|consumer_count|publish_rate|deliver_rate)$")
    operator: str = Field(..., pattern="^(>|<|>=|<=|==)$")
    threshold: float
    severity: AlertSeverity = AlertSeverity.WARNING
    cooldown_seconds: int = 300

class AlertRuleResponse(BaseModel):
    id: int
    queue_id: int
    metric_name: str
    operator: str
    threshold: float
    severity: AlertSeverity
    is_active: bool
    cooldown_seconds: int
    created_at: datetime
    model_config = ConfigDict(from_attributes=True)

class IncidentResponse(BaseModel):
    id: int
    alert_rule_id: int
    queue_id: int
    status: IncidentStatus
    message: str
    metric_value: Optional[float]
    threshold_value: Optional[float]
    severity: AlertSeverity
    created_at: datetime
    acknowledged_at: Optional[datetime]
    resolved_at: Optional[datetime]
    model_config = ConfigDict(from_attributes=True)

class MetricEvent(BaseModel):
    queue_id: int
    queue_name: str
    broker_type: str
    message_count: int
    consumer_count: int
    publish_rate: float
    deliver_rate: float
    timestamp: str

class AlertEvent(BaseModel):
    incident_id: int
    queue_id: int
    queue_name: str
    severity: str
    message: str
    metric_name: str
    metric_value: float
    threshold_value: float
