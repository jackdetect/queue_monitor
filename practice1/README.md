# Практика 1 — Архитектурное проектирование

## Problem Statement

Queue Monitor — централизованная система мониторинга очередей сообщений для DevOps. Функции: периодический сбор метрик из мониторируемых брокеров (RabbitMQ, Redis), хранение исторических метрик, настройка правил алертов с дедупликацией, создание инцидентов, отправка уведомлений в Telegram и Email, веб-интерфейс с JWT-аутентификацией.

## Диаграммы

Четыре диаграммы в PlantUML:

| Файл | Уровень | Содержание |
|------|---------|-----------|
| context.puml | C1 — Context | Пользователи, система, 4 внешние системы (RabbitMQ, Redis, Telegram, SMTP) |
| container.puml | C2 — Containers | 5 микросервисов + 3 инфра-компонента + все внешние системы из C1 |
| deployment.puml | Deployment | VPS-хост, Docker bridge network, физическое размещение контейнеров |
| component_backend_api.puml | C3 — Components | Декомпозиция Backend API: Router + Auth + 4 контроллера + Repository + Cache |
| component_alert_service.puml | C3 — Components | Декомпозиция Alert Service: Subscriber + Rule Loader + Engine + Deduplicator + Repository + Publisher |

## Важные архитектурные решения

### 1. Backend API ≠ API Gateway

Backend API обслуживает **только Dashboard** через REST/JSON с JWT-аутентификацией. Это не классический API Gateway-паттерн (он не маршрутизирует к другим внутренним сервисам). Внутренняя коммуникация Collector ↔ Alert ↔ Notification выполняется **асинхронно через RabbitMQ** (fanout exchanges `metrics` и `alerts`).

### 2. nginx как edge proxy

В deployment-диаграмме показан nginx как точка входа: TLS termination, маршрутизация (`/api` → backend-api, `/` → dashboard). В Kubernetes эту же роль выполняет Ingress controller.

### 3. Rule Loader с кэшированием

Alert Service не дёргает БД на каждое сообщение из metrics exchange. Rule Loader загружает все активные правила в in-memory кэш и обновляет их раз в 60 секунд. Это убирает БД из горячего пути обработки метрик.

### 4. Deduplicator

Подавление повторных алертов вынесено в отдельный компонент с собственным TTL-кэшем (вместо проверки cooldown через БД-запрос). Защищает от шторма алертов и снижает нагрузку.

### 5. JWT-аутентификация

Backend API использует HS256 JWT (без внешних зависимостей — на стандартной библиотеке Python). Роли: operator (read-only) и admin (CRUD). Также поддерживаются API-keys через заголовок `X-API-Key`. В dev-режиме (`AUTH_ENABLED=false`) auth отключена.

## Соответствие уровней C4

| Сущность | C1 | C2 | C3 |
|----------|----|----|-----|
| RabbitMQ (мониторируемый) | ✓ | Collector → RabbitMQ ext | — |
| Redis (мониторируемый) | ✓ | Collector → Redis ext | — |
| Telegram Bot API | ✓ | Notification → Telegram | (см. Notification C3) |
| SMTP-сервер | ✓ | Notification → SMTP | (см. Notification C3) |
| Backend API | (внутри system) | Контейнер | 9 компонентов |
| Alert Service | (внутри system) | Контейнер | 7 компонентов |

## История ревизий

| Версия | Что изменилось |
|--------|---------------|
| v1 | Базовая архитектура с 5 микросервисами. Назван «API Gateway», хотя не маршрутизировал |
| v2 | Переименование в Backend API; удаление Kafka с C1; добавление SMTP во все слои; реальная отправка email |
| v3 | Добавлен Deployment-диаграмма (VPS, Docker bridge); JWT-аутентификация в Backend API; Alert Service разбит на 7 явных компонентов; Rule Loader с кэшем; Deduplicator как отдельный компонент; nginx edge proxy |

## Анализ ИИ при проектировании

| Аспект | Сгенерировано ИИ | Доработано вручную |
|--------|------------------|---------------------|
| Базовый PlantUML | Корректный синтаксис C4-PlantUML | Подправлены типы контейнеров |
| Имена компонентов | Шаблонные («API Gateway») | Переименовано после ревью |
| Согласованность C1↔C2↔C3 | Не проверяется | Ручная сверка |
| Глубина декомпозиции C3 | 3-5 компонентов | Расширено до 7-9 с явными ответственностями |
| Deployment-вид | Не предлагался | Добавлен после ревью |

ИИ ускоряет проектирование на 40–50%, но систематически: (1) использует шаблонные имена, (2) не проверяет соответствие уровней, (3) упрощает декомпозицию. Экспертная ревизия критична.
