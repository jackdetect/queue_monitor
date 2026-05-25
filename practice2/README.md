# Практика 2 — Реализация MVP

## Запуск
```bash
docker compose up --build
```

Поднимаются 9 контейнеров: nginx, postgres, redis, rabbitmq, backend-api, collector, alert-service, notification-service, dashboard.

Точки входа:
- `http://localhost/` — Dashboard (через nginx)
- `http://localhost/api/v1/...` — Backend API (через nginx)
- `http://localhost/docs` — Swagger UI
- `http://localhost:15672` — RabbitMQ Management UI (guest/guest)

## Тесты
```bash
PYTHONPATH=services pytest tests/ -v
# 23 passed
```

Покрытие тестов:
- TestQueueCRUD (4) — CRUD очередей
- TestMetrics (3) — хранение и история метрик
- TestAlertRules (2) — правила и инциденты
- TestSchemas (4) — Pydantic-валидация
- TestJWTAuth (3) — encode/decode/expired
- TestRuleEngine (2) — оценка правил
- TestDeduplicator (3) — TTL-кэш
- TestNotificationFormatting (2) — формат сообщений

## Backend API endpoints

| Метод | Путь | RBAC |
|-------|------|------|
| GET | /health, /ready, /metrics | public |
| POST | /api/v1/auth/token | public (dev) |
| POST/PUT/DELETE | /api/v1/queues | admin |
| GET | /api/v1/queues | operator |
| GET | /api/v1/metrics/current, /history | operator |
| POST/DELETE | /api/v1/alerts/rules | admin |
| GET | /api/v1/alerts/rules | operator |
| GET | /api/v1/incidents | operator |
| PATCH | /api/v1/incidents/{id}/acknowledge, /resolve | operator |

## Alert Service components

| Компонент | Файл | Ответственность |
|-----------|------|-----------------|
| MetricsSubscriber | main.py | aio-pika подписка на metrics exchange |
| RuleLoader | main.py | Кэш правил, refresh раз в 60 сек |
| RuleEngine | main.py | Pure-функция оценки метрик |
| Deduplicator | main.py | TTL-кэш для suppression window |
| IncidentRepository | main.py | CRUD инцидентов |
| AlertPublisher | main.py | Публикация в alerts exchange |

## Конфигурация уведомлений

Telegram (httpx → Bot API):
```bash
TELEGRAM_BOT_TOKEN=...
TELEGRAM_CHAT_ID=...
```

Email (smtplib + STARTTLS, MIME multipart):
```bash
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=...
SMTP_PASS=...
SMTP_TO=ops@example.com
```

## JWT auth

В production включить `AUTH_ENABLED=true` и задать `JWT_SECRET`. Получение токена:
```bash
curl -X POST http://localhost/api/v1/auth/token?role=admin
# → {"token": "...", "expires_in": 86400, "role": "admin"}

curl -H "Authorization: Bearer <token>" http://localhost/api/v1/queues
```
