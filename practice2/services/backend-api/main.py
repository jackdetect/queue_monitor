"""Backend API — REST API with JWT authentication.

Components (see C3 diagram):
  - Router/CORS        : маршрутизация запросов, CORS-политика
  - Auth Middleware    : JWT / API Key, RBAC (оператор / администратор)
  - Queue Controller   : CRUD /queues
  - Alert Controller   : CRUD /alerts/rules
  - Metrics Controller : GET /metrics, /history
  - Incident Controller: GET /incidents
  - DB Repository      : SQLAlchemy ORM
  - Cache Client       : redis-py
  - Health endpoint    : /health, /ready
"""
import os, json, logging, time, sys, hmac, hashlib, base64
from datetime import datetime
from contextlib import asynccontextmanager
from typing import List, Optional

from fastapi import FastAPI, Depends, HTTPException, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from sqlalchemy import text
from sqlalchemy.orm import Session
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response
import redis as redis_lib

sys.path.insert(0, "/app")
from shared.models import (get_db, init_db, MonitoredQueue, QueueMetric,
    AlertRule, Incident, IncidentStatus as DBIncidentStatus)
from shared.schemas import (QueueCreate, QueueUpdate, QueueResponse,
    MetricResponse, MetricSnapshot, AlertRuleCreate, AlertRuleResponse, IncidentResponse)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

REQUEST_COUNT = Counter("http_requests_total", "HTTP requests", ["method", "endpoint", "status"])
REQUEST_LATENCY = Histogram("http_request_duration_seconds", "HTTP latency", ["method", "endpoint"])
QUEUES_MANAGED = Counter("queues_managed_total", "Queue ops", ["operation"])
AUTH_ATTEMPTS = Counter("auth_attempts_total", "Auth attempts", ["result"])

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-production")
API_KEYS = {k.strip() for k in os.getenv("API_KEYS", "").split(",") if k.strip()}
AUTH_ENABLED = os.getenv("AUTH_ENABLED", "false").lower() in ("1", "true", "yes")

redis_client = redis_lib.from_url(REDIS_URL, decode_responses=True)


# ===== Auth Module (JWT HS256 без внешних зависимостей) =====
def _b64u(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

def _b64u_dec(s: str) -> bytes:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))

def jwt_encode(payload: dict, secret: str = JWT_SECRET) -> str:
    h = _b64u(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    p = _b64u(json.dumps(payload, separators=(",", ":")).encode())
    sig = hmac.new(secret.encode(), f"{h}.{p}".encode(), hashlib.sha256).digest()
    return f"{h}.{p}.{_b64u(sig)}"

def jwt_decode(token: str, secret: str = JWT_SECRET) -> Optional[dict]:
    try:
        h, p, s = token.split(".")
        expected = hmac.new(secret.encode(), f"{h}.{p}".encode(), hashlib.sha256).digest()
        if not hmac.compare_digest(expected, _b64u_dec(s)):
            return None
        payload = json.loads(_b64u_dec(p))
        if "exp" in payload and payload["exp"] < int(time.time()):
            return None
        return payload
    except Exception:
        return None


bearer = HTTPBearer(auto_error=False)


def auth_middleware(
    request: Request,
    credentials: HTTPAuthorizationCredentials = Depends(bearer),
) -> dict:
    """Auth dependency: JWT bearer or API key. Returns principal."""
    if not AUTH_ENABLED:
        return {"sub": "dev", "role": "admin"}

    api_key = request.headers.get("X-API-Key")
    if api_key and api_key in API_KEYS:
        AUTH_ATTEMPTS.labels("api_key").inc()
        return {"sub": "api-key-user", "role": "operator"}

    if credentials and credentials.scheme.lower() == "bearer":
        payload = jwt_decode(credentials.credentials)
        if payload:
            AUTH_ATTEMPTS.labels("jwt").inc()
            return payload

    AUTH_ATTEMPTS.labels("denied").inc()
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or missing credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )


def require_role(role: str):
    """RBAC factory: admin override + role check."""
    def _check(principal: dict = Depends(auth_middleware)):
        r = principal.get("role", "")
        if r != role and r != "admin":
            raise HTTPException(status.HTTP_403_FORBIDDEN, f"Role '{role}' required")
        return principal
    return _check


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    logger.info(f"Backend API started | AUTH_ENABLED={AUTH_ENABLED}")
    yield


app = FastAPI(title="Queue Monitor — Backend API", version="2.0.0", lifespan=lifespan)

# Router/CORS component
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True,
                   allow_methods=["*"], allow_headers=["*"])


@app.middleware("http")
async def metrics_mw(request, call_next):
    start = time.time()
    response = await call_next(request)
    REQUEST_COUNT.labels(request.method, request.url.path, response.status_code).inc()
    REQUEST_LATENCY.labels(request.method, request.url.path).observe(time.time() - start)
    return response


# ===== Health endpoint (public) =====
@app.get("/health")
def health():
    return {"status": "healthy", "service": "backend-api", "timestamp": datetime.utcnow().isoformat()}

@app.get("/ready")
def ready(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
        return {"status": "ready"}
    except Exception:
        raise HTTPException(503, "Database not ready")

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# ===== Auth: token issuance (dev helper) =====
@app.post("/api/v1/auth/token")
def issue_token(role: str = "operator"):
    if role not in ("operator", "admin"):
        raise HTTPException(400, "role must be operator or admin")
    payload = {"sub": f"user-{role}", "role": role,
               "iat": int(time.time()), "exp": int(time.time()) + 86400}
    return {"token": jwt_encode(payload), "expires_in": 86400, "role": role}


# ===== Queue Controller =====
@app.post("/api/v1/queues", response_model=QueueResponse, status_code=201)
def create_queue(queue: QueueCreate, db: Session = Depends(get_db),
                 _: dict = Depends(require_role("admin"))):
    q = MonitoredQueue(**queue.model_dump())
    db.add(q); db.commit(); db.refresh(q)
    QUEUES_MANAGED.labels("create").inc()
    return q

@app.get("/api/v1/queues", response_model=List[QueueResponse])
def list_queues(active_only: bool = Query(False), db: Session = Depends(get_db),
                _: dict = Depends(auth_middleware)):
    query = db.query(MonitoredQueue)
    if active_only:
        query = query.filter(MonitoredQueue.is_active == True)
    return query.order_by(MonitoredQueue.id).all()

@app.get("/api/v1/queues/{queue_id}", response_model=QueueResponse)
def get_queue(queue_id: int, db: Session = Depends(get_db),
              _: dict = Depends(auth_middleware)):
    q = db.query(MonitoredQueue).filter(MonitoredQueue.id == queue_id).first()
    if not q: raise HTTPException(404, "Queue not found")
    return q

@app.put("/api/v1/queues/{queue_id}", response_model=QueueResponse)
def update_queue(queue_id: int, update: QueueUpdate, db: Session = Depends(get_db),
                 _: dict = Depends(require_role("admin"))):
    q = db.query(MonitoredQueue).filter(MonitoredQueue.id == queue_id).first()
    if not q: raise HTTPException(404, "Queue not found")
    for k, v in update.model_dump(exclude_unset=True).items():
        setattr(q, k, v)
    q.updated_at = datetime.utcnow()
    db.commit(); db.refresh(q)
    QUEUES_MANAGED.labels("update").inc()
    return q

@app.delete("/api/v1/queues/{queue_id}", status_code=204)
def delete_queue(queue_id: int, db: Session = Depends(get_db),
                 _: dict = Depends(require_role("admin"))):
    q = db.query(MonitoredQueue).filter(MonitoredQueue.id == queue_id).first()
    if not q: raise HTTPException(404, "Queue not found")
    db.delete(q); db.commit()
    QUEUES_MANAGED.labels("delete").inc()


# ===== Metrics Controller =====
@app.get("/api/v1/metrics/current", response_model=List[MetricSnapshot])
def get_current(db: Session = Depends(get_db), _: dict = Depends(auth_middleware)):
    queues = db.query(MonitoredQueue).filter(MonitoredQueue.is_active == True).all()
    out = []
    for q in queues:
        cached = redis_client.get(f"metric:current:{q.id}")
        bt = q.broker_type.value if hasattr(q.broker_type, "value") else q.broker_type
        if cached:
            out.append(MetricSnapshot(**json.loads(cached)))
        else:
            out.append(MetricSnapshot(queue_id=q.id, queue_name=q.queue_name,
                                       broker_type=bt, status="no_data"))
    return out

@app.get("/api/v1/metrics/history/{queue_id}", response_model=List[MetricResponse])
def get_history(queue_id: int, limit: int = Query(100, le=1000),
                db: Session = Depends(get_db), _: dict = Depends(auth_middleware)):
    return (db.query(QueueMetric).filter(QueueMetric.queue_id == queue_id)
            .order_by(QueueMetric.timestamp.desc()).limit(limit).all())


# ===== Alert Controller =====
@app.post("/api/v1/alerts/rules", response_model=AlertRuleResponse, status_code=201)
def create_rule(rule: AlertRuleCreate, db: Session = Depends(get_db),
                _: dict = Depends(require_role("admin"))):
    if not db.query(MonitoredQueue).filter(MonitoredQueue.id == rule.queue_id).first():
        raise HTTPException(404, "Queue not found")
    r = AlertRule(**rule.model_dump())
    db.add(r); db.commit(); db.refresh(r)
    return r

@app.get("/api/v1/alerts/rules", response_model=List[AlertRuleResponse])
def list_rules(queue_id: Optional[int] = None, db: Session = Depends(get_db),
               _: dict = Depends(auth_middleware)):
    q = db.query(AlertRule).filter(AlertRule.is_active == True)
    if queue_id:
        q = q.filter(AlertRule.queue_id == queue_id)
    return q.all()

@app.delete("/api/v1/alerts/rules/{rule_id}", status_code=204)
def del_rule(rule_id: int, db: Session = Depends(get_db),
             _: dict = Depends(require_role("admin"))):
    r = db.query(AlertRule).filter(AlertRule.id == rule_id).first()
    if not r: raise HTTPException(404, "Rule not found")
    db.delete(r); db.commit()


# ===== Incident Controller =====
@app.get("/api/v1/incidents", response_model=List[IncidentResponse])
def list_incidents(status: Optional[str] = None, limit: int = Query(50, le=200),
                   db: Session = Depends(get_db), _: dict = Depends(auth_middleware)):
    q = db.query(Incident)
    if status:
        q = q.filter(Incident.status == status)
    return q.order_by(Incident.created_at.desc()).limit(limit).all()

@app.patch("/api/v1/incidents/{iid}/acknowledge")
def ack(iid: int, db: Session = Depends(get_db), _: dict = Depends(auth_middleware)):
    i = db.query(Incident).filter(Incident.id == iid).first()
    if not i: raise HTTPException(404)
    i.status = DBIncidentStatus.ACKNOWLEDGED
    i.acknowledged_at = datetime.utcnow()
    db.commit()
    return {"status": "acknowledged"}

@app.patch("/api/v1/incidents/{iid}/resolve")
def resolve(iid: int, db: Session = Depends(get_db), _: dict = Depends(auth_middleware)):
    i = db.query(Incident).filter(Incident.id == iid).first()
    if not i: raise HTTPException(404)
    i.status = DBIncidentStatus.RESOLVED
    i.resolved_at = datetime.utcnow()
    db.commit()
    return {"status": "resolved"}
