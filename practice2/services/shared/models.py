"""Shared database models for Queue Monitor system."""
from datetime import datetime
from sqlalchemy import (
    Column, Integer, String, Float, Boolean, DateTime,
    Text, ForeignKey, Enum as SAEnum, create_engine, text
)
from sqlalchemy.orm import declarative_base, sessionmaker
import enum, os

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://qmonitor:qmonitor@postgres:5432/qmonitor")
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

class BrokerType(str, enum.Enum):
    RABBITMQ = "rabbitmq"
    REDIS = "redis"

class AlertSeverity(str, enum.Enum):
    WARNING = "warning"
    CRITICAL = "critical"

class IncidentStatus(str, enum.Enum):
    OPEN = "open"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"

class MonitoredQueue(Base):
    __tablename__ = "monitored_queues"
    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(255), nullable=False)
    broker_type = Column(SAEnum(BrokerType), nullable=False)
    broker_host = Column(String(255), nullable=False)
    broker_port = Column(Integer, nullable=False)
    broker_user = Column(String(128), default="guest")
    broker_password = Column(String(128), default="guest")
    vhost = Column(String(128), default="/")
    queue_name = Column(String(255), nullable=False)
    is_active = Column(Boolean, default=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class QueueMetric(Base):
    __tablename__ = "queue_metrics"
    id = Column(Integer, primary_key=True, autoincrement=True)
    queue_id = Column(Integer, ForeignKey("monitored_queues.id"), nullable=False)
    message_count = Column(Integer, default=0)
    consumer_count = Column(Integer, default=0)
    publish_rate = Column(Float, default=0.0)
    deliver_rate = Column(Float, default=0.0)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)

class AlertRule(Base):
    __tablename__ = "alert_rules"
    id = Column(Integer, primary_key=True, autoincrement=True)
    queue_id = Column(Integer, ForeignKey("monitored_queues.id"), nullable=False)
    metric_name = Column(String(64), nullable=False)
    operator = Column(String(8), nullable=False)
    threshold = Column(Float, nullable=False)
    severity = Column(SAEnum(AlertSeverity), default=AlertSeverity.WARNING)
    is_active = Column(Boolean, default=True)
    cooldown_seconds = Column(Integer, default=300)
    created_at = Column(DateTime, default=datetime.utcnow)

class Incident(Base):
    __tablename__ = "incidents"
    id = Column(Integer, primary_key=True, autoincrement=True)
    alert_rule_id = Column(Integer, ForeignKey("alert_rules.id"), nullable=False)
    queue_id = Column(Integer, ForeignKey("monitored_queues.id"), nullable=False)
    status = Column(SAEnum(IncidentStatus), default=IncidentStatus.OPEN)
    message = Column(Text, nullable=False)
    metric_value = Column(Float)
    threshold_value = Column(Float)
    severity = Column(SAEnum(AlertSeverity), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    acknowledged_at = Column(DateTime, nullable=True)
    resolved_at = Column(DateTime, nullable=True)

class NotificationLog(Base):
    __tablename__ = "notification_logs"
    id = Column(Integer, primary_key=True, autoincrement=True)
    incident_id = Column(Integer, ForeignKey("incidents.id"), nullable=False)
    channel = Column(String(32), nullable=False)
    status = Column(String(16), nullable=False)
    message = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def init_db():
    Base.metadata.create_all(bind=engine)
