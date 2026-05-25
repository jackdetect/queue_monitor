# Инструкция по запуску Queue Monitor v3

## Требования
- Docker Desktop (>= 24)
- Python 3.10+
- Minikube + kubectl + Helm (для практик 3-4)

## Шаг 1. Тесты (5 мин)
```bash
pip install pytest sqlalchemy pydantic httpx fastapi
PYTHONPATH=practice2/services pytest practice2/tests/ -v
```
Ожидание: **23 passed**. Скриншот.

## Шаг 2. Docker Compose (10 мин)
```bash
cd practice2
docker compose up --build
```
Поднимается 9 контейнеров. В новом терминале:
```bash
# Через nginx (порт 80, без префикса)
curl http://localhost/health
curl http://localhost/api/v1/queues   # вернёт [] при первом запуске

# Создать тестовую очередь (AUTH_ENABLED=false по умолчанию)
curl -X POST http://localhost/api/v1/queues \
  -H "Content-Type: application/json" \
  -d '{"name":"Test","broker_type":"rabbitmq","broker_host":"rabbitmq","broker_port":15672,"queue_name":"test"}'

# Если включить JWT — получить токен:
curl -X POST "http://localhost/api/v1/auth/token?role=admin"
# Использовать:
curl -H "Authorization: Bearer <token>" http://localhost/api/v1/queues
```

Откройте в браузере:
- `http://localhost/` — Dashboard
- `http://localhost/docs` — Swagger
- `http://localhost:15672` — RabbitMQ (guest/guest)

Скриншоты: логи compose, Swagger, Dashboard, RabbitMQ UI.

## Шаг 3. Minikube (20 мин)
```bash
docker compose down
minikube start --driver=docker --memory=4096
minikube addons enable ingress metrics-server
eval $(minikube docker-env)

cd practice2
docker build -t queue-monitor/backend-api:latest --build-arg SERVICE_DIR=backend-api -f Dockerfile.service .
docker build -t queue-monitor/collector:latest --build-arg SERVICE_DIR=collector -f Dockerfile.service .
docker build -t queue-monitor/alert-service:latest --build-arg SERVICE_DIR=alert-service -f Dockerfile.service .
docker build -t queue-monitor/notification-service:latest --build-arg SERVICE_DIR=notification-service -f Dockerfile.service .
docker build -t queue-monitor/dashboard:latest -f services/dashboard/Dockerfile services/dashboard/
cd ..

kubectl apply -f practice3/k8s/
kubectl get pods -n queue-monitor -w   # ждать Running
```

В K8s nginx-edge не нужен — его роль выполняет Ingress.
```bash
minikube tunnel   # отдельный терминал
echo "127.0.0.1 qmonitor.local" | sudo tee -a /etc/hosts
curl http://qmonitor.local/health
```

## Шаг 4. Мониторинг (15 мин)
```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install monitoring prometheus-community/kube-prometheus-stack \
  -n monitoring --create-namespace --set grafana.adminPassword=admin \
  --set prometheus.prometheusSpec.podMonitorSelectorNilUsesHelmValues=false \
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false
kubectl apply -f practice4/monitoring/servicemonitor.yaml
kubectl port-forward -n monitoring svc/monitoring-grafana 3001:80
```

Grafana http://localhost:3001 (admin/admin) → Import → `grafana-dashboard.json`.

```bash
pip install httpx
python practice4/monitoring/load_test.py --base-url http://qmonitor.local --requests 200
```

## Нужные скриншоты (13 шт.)
1. pytest 23 passed
2. docker compose up логи (9 контейнеров)
3. Swagger через nginx (http://localhost/docs)
4. Dashboard через nginx (http://localhost/)
5. JWT токен (curl POST /auth/token)
6. RabbitMQ Management UI
7. kubectl get pods -n queue-monitor
8. kubectl get pods,svc,ingress,pvc -n queue-monitor
9. curl через Ingress
10. логи одного из подов (например, alert-service с компонентами)
11. Grafana дашборд (10 панелей)
12. Результаты load_test.py
13. Grafana под нагрузкой

## Частые ошибки
| Проблема | Решение |
|----------|---------|
| port 80 already in use | `sudo lsof -i :80` → остановить сервис |
| `nginx: host not found in upstream "backend-api"` | docker compose не успел поднять backend-api, рестарт `docker compose restart nginx` |
| `ImagePullBackOff` в K8s | `eval $(minikube docker-env)` забыли |
| 401 от Backend API | `AUTH_ENABLED=true` без токена — получить через `/auth/token` |
| Alert Service не создаёт инциденты | проверить `/ready` — поле `rules_cached` должно быть > 0 |
