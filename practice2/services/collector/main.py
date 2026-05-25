"""Queue Collector — periodic metric collection."""
import os, json, asyncio, logging, sys
from datetime import datetime
from contextlib import asynccontextmanager
import httpx, redis as redis_lib, aio_pika
from fastapi import FastAPI
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

sys.path.insert(0, "/app")
from shared.models import init_db, SessionLocal, MonitoredQueue, QueueMetric
from shared.schemas import MetricEvent, MetricSnapshot

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
METRICS_COLLECTED = Counter("metrics_collected_total", "Metrics collected", ["broker_type"])
COLLECTION_ERRORS = Counter("collection_errors_total", "Collection errors", ["broker_type"])
COLLECTION_DURATION = Histogram("collection_duration_seconds", "Collection time")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
INTERVAL = int(os.getenv("COLLECT_INTERVAL", "30"))
redis_client = redis_lib.from_url(REDIS_URL, decode_responses=True)

async def collect_rmq(q):
    url = f"http://{q.broker_host}:{q.broker_port}/api/queues/{q.vhost.replace(chr(47), chr(37)+chr(50)+chr(70))}/{q.queue_name}"
    async with httpx.AsyncClient() as c:
        r = await c.get(url, auth=(q.broker_user, q.broker_password), timeout=10)
        if r.status_code == 200:
            d = r.json()
            return {"message_count": d.get("messages",0), "consumer_count": d.get("consumers",0),
                    "publish_rate": d.get("message_stats",{}).get("publish_details",{}).get("rate",0.0),
                    "deliver_rate": d.get("message_stats",{}).get("deliver_get_details",{}).get("rate",0.0)}
        raise Exception(f"RMQ API {r.status_code}")

async def collect_redis(q):
    r = redis_lib.Redis(host=q.broker_host, port=q.broker_port, decode_responses=True)
    try:
        return {"message_count": r.llen(q.queue_name), "consumer_count": r.info("clients").get("connected_clients",0),
                "publish_rate": 0.0, "deliver_rate": 0.0}
    finally: r.close()

async def collect_cycle():
    db = SessionLocal()
    try:
        queues = db.query(MonitoredQueue).filter(MonitoredQueue.is_active == True).all()
        conn = None
        try:
            conn = await aio_pika.connect_robust(RABBITMQ_URL)
            ch = await conn.channel()
            ex = await ch.declare_exchange("metrics", aio_pika.ExchangeType.FANOUT, durable=True)
        except: ex = None
        for q in queues:
            bt = q.broker_type.value if hasattr(q.broker_type,"value") else q.broker_type
            try:
                m = await (collect_rmq(q) if bt == "rabbitmq" else collect_redis(q))
                db.add(QueueMetric(queue_id=q.id, **m)); db.commit()
                snap = MetricSnapshot(queue_id=q.id, queue_name=q.queue_name, broker_type=bt, status="ok", **m)
                redis_client.setex(f"metric:current:{q.id}", INTERVAL*3, snap.model_dump_json())
                if ex:
                    evt = MetricEvent(queue_id=q.id, queue_name=q.queue_name, broker_type=bt,
                                      timestamp=datetime.utcnow().isoformat(), **m)
                    await ex.publish(aio_pika.Message(body=evt.model_dump_json().encode()), routing_key="")
                METRICS_COLLECTED.labels(bt).inc()
            except Exception as e:
                COLLECTION_ERRORS.labels(bt).inc()
                logger.error(f"Error collecting {q.name}: {e}")
                redis_client.setex(f"metric:current:{q.id}", INTERVAL*3,
                    json.dumps({"queue_id":q.id,"queue_name":q.queue_name,"broker_type":bt,
                                "message_count":0,"consumer_count":0,"publish_rate":0,"deliver_rate":0,"status":"unreachable"}))
        if conn: await conn.close()
    finally: db.close()

async def loop():
    while True:
        try:
            with COLLECTION_DURATION.time(): await collect_cycle()
        except Exception as e: logger.error(f"Loop error: {e}")
        await asyncio.sleep(INTERVAL)

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db(); task = asyncio.create_task(loop()); logger.info(f"Collector started ({INTERVAL}s)"); yield; task.cancel()

app = FastAPI(title="Collector", version="1.0.0", lifespan=lifespan)
@app.get("/health")
def health(): return {"status":"healthy","service":"collector"}
@app.get("/metrics")
def metrics(): return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
@app.post("/api/v1/collect/trigger")
async def trigger(): await collect_cycle(); return {"status":"triggered"}
