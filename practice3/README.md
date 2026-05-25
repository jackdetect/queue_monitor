# Практика 3 — Kubernetes

## Деплой
```bash
minikube start --memory=4096
eval $(minikube docker-env)
# собрать 5 образов (см. INSTRUCTION.md)
kubectl apply -f k8s/
minikube tunnel  # в отдельном терминале
```

## Объекты
12 манифестов: Namespace, ConfigMap, Secret, PVC, StatefulSet (Postgres), 6 Deployments, Services, Ingress, HPA.
