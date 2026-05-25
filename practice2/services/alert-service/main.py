"""Alert Service — refactored into explicit components.

Components (see C3 diagram):
  - MetricsSubscriber  : подписка на metrics exchange, десериализация
  - RuleLoader         : загрузка правил из БД, in-memory кэш, refresh раз в 60с
  - RuleEngine         : оценка метрик по правилам
  - Deduplicator       : TTL-кэш для подавления повторных алертов
  - IncidentRepository : создание/обновление инцидентов в БД
  - AlertPublisher     : публикация AlertEvent в alerts exchange
"""
import os
import json
import asyncio
import operator as op
import logging
import sys
import time
from datetime import datetime
from contextlib import asynccontextmanager
from typing import Optional, List, Dict, Tuple

import aio_pika
from fastapi import FastAPI
from prometheus_client import Counter, Gauge, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

sys.path.insert(0, "/app")
from shared.models import (
    init_db, SessionLocal, AlertRule, Incident,
    IncidentStatus as DBS, AlertSeverity as DBA,
)
from shared.schemas import MetricEvent, AlertEvent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
RULES_REFRESH_INTERVAL = int(os.getenv("RULES_REFRESH_INTERVAL", "60"))

ALERTS_EVALUATED = Counter("alerts_evaluated_total", "Rules evaluated")
INCIDENTS_CREATED = Counter("incidents_created_total", "Incidents created", ["severity"])
ALERTS_SUPPRESSED = Counter("alerts_suppressed_total", "Alerts suppressed by deduplicator")
RULES_LOADED = Gauge("alert_rules_loaded", "Number of active alert rules in cache")

OPS = {">": op.gt, "<": op.lt, ">=": op.ge, "<=": op.le, "==": op.eq}


# ========================================================
# Component: RuleLoader
# ========================================================
class RuleLoader:
    """Loads alert rules from PostgreSQL into in-memory cache.

    Refreshes every RULES_REFRESH_INTERVAL seconds in background.
    Provides fast lookup by queue_id without DB roundtrip on hot path.
    """

    def __init__(self, refresh_interval: int = 60):
        self._refresh_interval = refresh_interval
        self._cache: Dict[int, List[AlertRule]] = {}
        self._last_refresh: float = 0
        self._lock = asyncio.Lock()

    async def start(self):
        """Run periodic refresh in background."""
        await self.refresh()  # initial load
        while True:
            await asyncio.sleep(self._refresh_interval)
            try:
                await self.refresh()
            except Exception as e:
                logger.error(f"RuleLoader refresh error: {e}")

    async def refresh(self):
        """Reload rules from database."""
        async with self._lock:
            db = SessionLocal()
            try:
                rules = db.query(AlertRule).filter(AlertRule.is_active == True).all()
                # Detach from session — we'll use these objects after session close
                for r in rules:
                    db.expunge(r)
                new_cache: Dict[int, List[AlertRule]] = {}
                for r in rules:
                    new_cache.setdefault(r.queue_id, []).append(r)
                self._cache = new_cache
                self._last_refresh = time.time()
                RULES_LOADED.set(len(rules))
                logger.info(f"RuleLoader: loaded {len(rules)} active rules into cache")
            finally:
                db.close()

    def get_rules_for_queue(self, queue_id: int) -> List[AlertRule]:
        """Get cached rules for a queue (fast, no DB call)."""
        return self._cache.get(queue_id, [])


# ========================================================
# Component: Deduplicator
# ========================================================
class Deduplicator:
    """TTL-cache for suppressing repeated alerts.

    Per-rule key: (rule_id). When an alert fires, we record a timestamp.
    Subsequent alerts for the same rule within `cooldown_seconds` are suppressed.
    """

    def __init__(self):
        self._last_fired: Dict[int, float] = {}

    def should_suppress(self, rule_id: int, cooldown_seconds: int) -> bool:
        """Return True if this alert should be suppressed (recent duplicate)."""
        now = time.time()
        last = self._last_fired.get(rule_id, 0.0)
        if (now - last) < cooldown_seconds:
            return True
        self._last_fired[rule_id] = now
        return False

    def clear_old(self, max_age: int = 3600):
        """Periodic cleanup to prevent memory growth."""
        now = time.time()
        self._last_fired = {
            rid: ts for rid, ts in self._last_fired.items()
            if (now - ts) < max_age
        }


# ========================================================
# Component: RuleEngine
# ========================================================
class RuleEngine:
    """Evaluates metric events against alert rules.

    Pure stateless — given a MetricEvent and a list of rules, returns
    tuples (rule, triggered_value, message) for those that match.
    """

    @staticmethod
    def evaluate(
        event: MetricEvent,
        rules: List[AlertRule],
    ) -> List[Tuple[AlertRule, float, str]]:
        results = []
        for rule in rules:
            metric_value = getattr(event, rule.metric_name, None)
            if metric_value is None:
                continue
            comparator = OPS.get(rule.operator)
            if not comparator:
                continue
            if not comparator(float(metric_value), rule.threshold):
                continue
            sev = rule.severity.value if hasattr(rule.severity, "value") else rule.severity
            message = (
                f"Queue '{event.queue_name}': "
                f"{rule.metric_name}={metric_value} {rule.operator} {rule.threshold} "
                f"(severity: {sev})"
            )
            results.append((rule, float(metric_value), message))
        return results


# ========================================================
# Component: IncidentRepository
# ========================================================
class IncidentRepository:
    """Creates and updates Incident records in PostgreSQL."""

    @staticmethod
    def create(
        rule: AlertRule,
        queue_id: int,
        metric_value: float,
        message: str,
    ) -> Optional[int]:
        """Create new open incident. Returns incident_id or None on error."""
        db = SessionLocal()
        try:
            inc = Incident(
                alert_rule_id=rule.id,
                queue_id=queue_id,
                status=DBS.OPEN,
                message=message,
                metric_value=metric_value,
                threshold_value=rule.threshold,
                severity=rule.severity,
            )
            db.add(inc)
            db.commit()
            db.refresh(inc)
            return inc.id
        except Exception as e:
            logger.error(f"IncidentRepository.create error: {e}")
            db.rollback()
            return None
        finally:
            db.close()


# ========================================================
# Component: AlertPublisher
# ========================================================
class AlertPublisher:
    """Publishes AlertEvent to RabbitMQ alerts exchange."""

    def __init__(self):
        self._exchange = None

    async def bind(self, channel):
        self._exchange = await channel.declare_exchange(
            "alerts", aio_pika.ExchangeType.FANOUT, durable=True
        )

    async def publish(self, event: AlertEvent):
        if not self._exchange:
            logger.error("AlertPublisher not bound")
            return
        await self._exchange.publish(
            aio_pika.Message(
                body=event.model_dump_json().encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key="",
        )


# ========================================================
# Component: MetricsSubscriber
# ========================================================
class MetricsSubscriber:
    """Subscribes to metrics exchange and dispatches MetricEvents to a handler."""

    def __init__(self, handler):
        self._handler = handler

    async def run(self):
        while True:
            try:
                conn = await aio_pika.connect_robust(RABBITMQ_URL)
                ch = await conn.channel()
                await ch.set_qos(prefetch_count=10)

                metrics_ex = await ch.declare_exchange(
                    "metrics", aio_pika.ExchangeType.FANOUT, durable=True
                )
                queue = await ch.declare_queue("alert_svc_metrics", durable=True)
                await queue.bind(metrics_ex)

                # Give publisher a hookable channel too
                await app.state.alert_publisher.bind(ch)

                logger.info("MetricsSubscriber: connected and listening")
                async with queue.iterator() as qi:
                    async for msg in qi:
                        async with msg.process():
                            try:
                                event = MetricEvent(**json.loads(msg.body.decode()))
                                await self._handler(event)
                            except Exception as e:
                                logger.error(f"MetricsSubscriber handler error: {e}")
            except Exception as e:
                logger.error(f"MetricsSubscriber connection error: {e}, reconnecting in 5s")
                await asyncio.sleep(5)


# ========================================================
# Pipeline wiring
# ========================================================
async def process_metric_event(event: MetricEvent):
    """Hot-path handler that wires components together."""
    ALERTS_EVALUATED.inc()

    rules = app.state.rule_loader.get_rules_for_queue(event.queue_id)
    if not rules:
        return

    candidates = RuleEngine.evaluate(event, rules)

    for rule, metric_value, message in candidates:
        if app.state.deduplicator.should_suppress(rule.id, rule.cooldown_seconds):
            ALERTS_SUPPRESSED.inc()
            continue

        incident_id = IncidentRepository.create(rule, event.queue_id, metric_value, message)
        if incident_id is None:
            continue

        sev = rule.severity.value if hasattr(rule.severity, "value") else rule.severity
        INCIDENTS_CREATED.labels(sev).inc()
        logger.warning(f"INCIDENT #{incident_id}: {message}")

        alert_event = AlertEvent(
            incident_id=incident_id,
            queue_id=event.queue_id,
            queue_name=event.queue_name,
            severity=sev,
            message=message,
            metric_name=rule.metric_name,
            metric_value=metric_value,
            threshold_value=rule.threshold,
        )
        await app.state.alert_publisher.publish(alert_event)


# ========================================================
# Periodic dedup cleanup
# ========================================================
async def dedup_cleanup_loop():
    while True:
        await asyncio.sleep(600)
        try:
            app.state.deduplicator.clear_old(max_age=3600)
        except Exception as e:
            logger.error(f"Dedup cleanup error: {e}")


# ========================================================
# FastAPI app lifecycle
# ========================================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    app.state.rule_loader = RuleLoader(refresh_interval=RULES_REFRESH_INTERVAL)
    app.state.deduplicator = Deduplicator()
    app.state.alert_publisher = AlertPublisher()

    subscriber = MetricsSubscriber(process_metric_event)

    tasks = [
        asyncio.create_task(app.state.rule_loader.start()),
        asyncio.create_task(subscriber.run()),
        asyncio.create_task(dedup_cleanup_loop()),
    ]
    logger.info("Alert Service started (RuleLoader + Subscriber + Dedup)")
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(title="Queue Monitor — Alert Service", version="2.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "healthy", "service": "alert-service"}


@app.get("/ready")
def ready():
    rules_count = sum(len(rs) for rs in app.state.rule_loader._cache.values())
    return {
        "status": "ready",
        "rules_cached": rules_count,
        "last_refresh": app.state.rule_loader._last_refresh,
    }


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
