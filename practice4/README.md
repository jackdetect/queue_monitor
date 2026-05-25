# Практика 4 — Мониторинг

## Стек
Prometheus + Grafana (kube-prometheus-stack)

## Метрики
9 кастомных метрик: http_requests_total, http_request_duration_seconds, queues_managed_total, metrics_collected_total, collection_errors_total, collection_duration_seconds, alerts_evaluated_total, incidents_created_total, notifications_sent_total.

## Дашборд
10 панелей в grafana-dashboard.json. Импорт: Grafana → Dashboards → Import → Upload JSON.

## Нагрузочный тест
```bash
python monitoring/load_test.py --base-url http://localhost:8000 --requests 200
```
