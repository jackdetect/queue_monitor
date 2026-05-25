"""Notification Service — sends alerts via Telegram and Email (SMTP)."""
import os, json, asyncio, smtplib, logging, sys
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from contextlib import asynccontextmanager
import httpx, aio_pika
from fastapi import FastAPI
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

sys.path.insert(0, "/app")
from shared.models import init_db, SessionLocal, NotificationLog
from shared.schemas import AlertEvent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.getenv("TELEGRAM_CHAT_ID", "")
SMTP_HOST = os.getenv("SMTP_HOST", "")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASS = os.getenv("SMTP_PASS", "")
SMTP_FROM = os.getenv("SMTP_FROM", "queue-monitor@example.com")
SMTP_TO = os.getenv("SMTP_TO", "")

NOTIF_SENT = Counter("notifications_sent_total", "Notifications sent", ["channel", "status"])


def fmt_text(a):
    e = "!!" if a.severity == "critical" else "!"
    return (f"{e} Queue Monitor Alert\nQueue: {a.queue_name}\n"
            f"Metric: {a.metric_name} = {a.metric_value}\n"
            f"Threshold: {a.threshold_value}\nSeverity: {a.severity.upper()}\n"
            f"Incident: #{a.incident_id}")


def fmt_html(a):
    color = "#dc2626" if a.severity == "critical" else "#d97706"
    return (f'<html><body style="font-family:Arial,sans-serif">'
            f'<h2 style="color:{color}">Queue Monitor Alert</h2>'
            f'<table style="border-collapse:collapse">'
            f'<tr><td><b>Queue:</b></td><td>{a.queue_name}</td></tr>'
            f'<tr><td><b>Metric:</b></td><td>{a.metric_name}</td></tr>'
            f'<tr><td><b>Value:</b></td><td><b>{a.metric_value}</b></td></tr>'
            f'<tr><td><b>Threshold:</b></td><td>{a.threshold_value}</td></tr>'
            f'<tr><td><b>Severity:</b></td><td style="color:{color}"><b>{a.severity.upper()}</b></td></tr>'
            f'<tr><td><b>Incident:</b></td><td>#{a.incident_id}</td></tr>'
            f'</table></body></html>')


async def send_telegram(a):
    if not TG_TOKEN or not TG_CHAT:
        return False
    try:
        async with httpx.AsyncClient() as c:
            r = await c.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                             json={"chat_id": TG_CHAT, "text": fmt_text(a)}, timeout=10)
            ok = r.status_code == 200
            NOTIF_SENT.labels("telegram", "sent" if ok else "failed").inc()
            return ok
    except Exception as e:
        logger.error(f"Telegram error: {e}")
        NOTIF_SENT.labels("telegram", "failed").inc()
        return False


def send_email_sync(a):
    if not SMTP_HOST or not SMTP_TO:
        return False
    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = f"[{a.severity.upper()}] Queue Monitor: {a.queue_name}"
        msg["From"] = SMTP_FROM
        msg["To"] = SMTP_TO
        msg.attach(MIMEText(fmt_text(a), "plain"))
        msg.attach(MIMEText(fmt_html(a), "html"))
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as s:
            s.ehlo()
            try:
                s.starttls(); s.ehlo()
            except Exception:
                pass
            if SMTP_USER:
                s.login(SMTP_USER, SMTP_PASS)
            s.send_message(msg)
        return True
    except Exception as e:
        logger.error(f"SMTP error: {e}")
        return False


async def send_email(a):
    if not SMTP_HOST or not SMTP_TO:
        return False
    ok = await asyncio.get_event_loop().run_in_executor(None, send_email_sync, a)
    NOTIF_SENT.labels("email", "sent" if ok else "failed").inc()
    return ok


def log_notif(iid, channel, ok, msg):
    db = SessionLocal()
    try:
        db.add(NotificationLog(incident_id=iid, channel=channel,
                                status="sent" if ok else "failed", message=msg))
        db.commit()
    except Exception as e:
        logger.error(f"DB log error: {e}")
    finally:
        db.close()


async def dispatch(a):
    text = fmt_text(a)
    tg = await send_telegram(a); log_notif(a.incident_id, "telegram", tg, text)
    em = await send_email(a);    log_notif(a.incident_id, "email", em, text)
    logger.info(f"ALERT dispatched | telegram={tg} email={em}\n{text}")
    NOTIF_SENT.labels("console", "sent").inc()


async def consume():
    conn = await aio_pika.connect_robust(RABBITMQ_URL)
    ch = await conn.channel()
    await ch.set_qos(prefetch_count=5)
    ex = await ch.declare_exchange("alerts", aio_pika.ExchangeType.FANOUT, durable=True)
    q = await ch.declare_queue("notif_svc_alerts", durable=True)
    await q.bind(ex)
    async with q.iterator() as qi:
        async for msg in qi:
            async with msg.process():
                try:
                    await dispatch(AlertEvent(**json.loads(msg.body.decode())))
                except Exception as e:
                    logger.error(f"Dispatch error: {e}")


async def start():
    while True:
        try:
            await consume()
        except Exception as e:
            logger.error(f"Consumer error: {e}, reconnecting in 5s")
            await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    task = asyncio.create_task(start())
    logger.info(f"Notification Service started | Telegram={'on' if TG_TOKEN else 'off'} | SMTP={'on' if SMTP_HOST else 'off'}")
    yield
    task.cancel()


app = FastAPI(title="Queue Monitor — Notification Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "healthy", "service": "notification-service"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
