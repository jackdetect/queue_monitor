# Queue Monitor — Система мониторинга очередей задач

Тема №20. Усложнённая версия: 5 микросервисов + nginx edge proxy, 3 БД, JWT-auth, асинхронная коммуникация, 2 канала уведомлений (Telegram + SMTP).

## Архитектура (после ревизии)

Изменения по сравнению с первой версией:
- **nginx reverse proxy** на входе — TLS termination, маршрутизация
- **Backend API** (бывший «API Gateway») — обслуживает только Dashboard, с JWT-аутентификацией и RBAC
- **Alert Service** разбит на явные компоненты: Metrics Subscriber → Rule Engine → Deduplicator → Incident Repository → Alert Publisher
- **Rule Loader** — in-memory кэш правил с refresh раз в 60 сек
- **Deduplicator** — TTL-кэш для подавления повторных алертов
- **SMTP канал** реализован полноценно (помимо Telegram)

## Компоненты

| Слой | Компонент | Стек |
|------|-----------|------|
| Edge | nginx | nginx:1.25 |
| App | Backend API | Python/FastAPI :8000 |
| App | Collector | Python/FastAPI :8001 |
| App | Alert Service | Python/FastAPI :8002 |
| App | Notification Service | Python/FastAPI :8003 |
| App | Dashboard | HTML/JS + Nginx :3000 |
| Data | PostgreSQL 15 | volume /var/lib/postgresql/data |
| Data | Redis 7 | AOF persistence |
| Data | RabbitMQ 3.12 | management UI |

## Каналы уведомлений

| Канал | Реализация | Конфиг |
|-------|-----------|--------|
| Telegram | httpx → Bot API (HTTPS) | TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID |
| Email | smtplib + STARTTLS, MIME multipart (plain + HTML) | SMTP_HOST/PORT/USER/PASS/FROM/TO |

Оба канала независимы; если не настроен ни один — алерт пишется только в логи.

## Структура

| Папка | Содержание |
|-------|-----------|
| practice1/ | 4 диаграммы (PlantUML): Context, Container, Deployment, Component ×2 |
| practice2/ | Код 5 микросервисов + nginx, тесты, docker-compose |
| practice3/ | 12 Kubernetes-манифестов |
| practice4/ | Prometheus ServiceMonitor + Grafana дашборд + load test |

Также:
- каждая `practiceN/README.md` — детали этапа

## Быстрый старт

```bash
cd practice2 && docker compose up --build
# Backend API через nginx:  http://localhost/api/v1/queues
# OpenAPI/Swagger:           http://localhost/docs
# Dashboard:                 http://localhost/
# RabbitMQ Mgmt UI:          http://localhost:15672 (guest/guest)
```

## Тесты

```bash
pip install pytest sqlalchemy pydantic httpx fastapi
PYTHONPATH=practice2/services pytest practice2/tests/ -v
# 23 passed
```
