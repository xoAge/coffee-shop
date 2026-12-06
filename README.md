# Coffee Shop - микросервисы на Spring Boot и Apache Kafka

[![CI](https://github.com/xoAge/coffee-shop/actions/workflows/ci.yml/badge.svg)](https://github.com/xoAge/coffee-shop/actions/workflows/ci.yml)

Учебный проект: два микросервиса, которые обмениваются событиями через Apache Kafka. 
Клиент заказывает кофе в **order-service**, бариста в **barista-service** его готовит, а статус заказа проходит путь `NEW → PREPARING → READY`. Сервисы не вызывают друг друга напрямую и не делят базу данных: они общаются только событиями.

## Что показывает проект

- **асинхронное взаимодействие** через Kafka: никакого центрального координатора;
- **database per service**: база заказов принадлежит только order-service;
- **итоговую согласованность**: статус заказа догоняет реальность через несколько секунд;
- **Transactional Outbox**: заказ и событие сохраняются одной транзакцией, 
отдельный ретранслятор публикует события в Kafka - ни одно событие не теряется, даже если Kafka недоступна;
- **идемпотентность**: статус заказа движется только вперёд, повторные и устаревшие события игнорируются;
- **масштабирование**: несколько копий бариста в одной consumer group делят партиции топика.

## Технологии

- Java 21, Maven, Spring Boot 4
- Spring Web MVC, Spring Data JPA (Hibernate), Jakarta Validation
- Spring for Apache Kafka, Apache Kafka 4
- PostgreSQL, Flyway
- Docker, Docker Compose
- JUnit 5, AssertJ, Testcontainers (PostgreSQL и Kafka), Awaitility
- GitHub Actions

## Сервисы

| Сервис | Порт | Что делает |
|---|---|---|
| `order-service` | 8081 | принимает заказы по REST, хранит их в PostgreSQL, публикует `orders.created` через outbox, обновляет статус по событиям бариста |
| `barista-service` | - | слушает `orders.created`, готовит заказ и публикует `PREPARING` и `READY` в `orders.status-changed` |
| `kafka` | 9092 | брокер сообщений |
| `orders-db` | 15433 | PostgreSQL для order-service |

## Топики и события

| Топик | Отправитель | Получатель | Ключ |
|---|---|---|---|
| `orders.created` | order-service | barista-service | id заказа |
| `orders.status-changed` | barista-service | order-service | id заказа |
| `orders.created.dlt` | barista-service (обработчик ошибок) | — для разбора | id заказа |

Ключ - id заказа: все события одного заказа попадают в одну партицию и обрабатываются по порядку. 
Контракт между сервисами - формат JSON.

```json
// orders.created
{ "orderId": 7, "drink": "капучино", "customerName": "Андрей" }

// orders.status-changed
{ "orderId": 7, "status": "PREPARING" }
{ "orderId": 7, "status": "READY" }
```

## Запуск

[Docker Desktop](https://www.docker.com/products/docker-desktop/).

**1.** Создать `.env` с паролем базы из образца:

```
cp .env.example .env
```

в Windows: `copy .env.example .env`, затем вписать в `.env` свой пароль.

**2.** Запустить всё:

```
docker compose up --build -d
```

**3.** Создать заказ и посмотреть, как меняется статус:

```
POST http://localhost:8081/orders
{ "drink": "капучино", "customerName": "Андрей" }

GET http://localhost:8081/orders/{id}
```

## Запуск сервисов из IDE

1. Поднять только инфраструктуру: `docker compose up -d kafka orders-db`.
2. Для `order-service` задать переменную окружения `ORDERS_DB_PASSWORD` (пароль из `.env`).
3. Запустить `OrderServiceApplication` и `BaristaServiceApplication`.

Сервисы в IDE подключаются к Kafka через `localhost:9092`, сервисы в контейнерах — через `kafka:9093`: у брокера два слушателя с разными объявленными адресами.

## Наблюдаемость

Оба сервиса отдают метрики в формате Prometheus 
(Spring Boot Actuator + Micrometer). 
Prometheus собирает их раз в 15 секунд, 
Grafana показывает готовый дашборд, который подключается автоматически.

![Дашборд Grafana](docs/images/grafana-dashboard.png)
*Демонстрационная нагрузка: обычные заказы, сломанные заказы и остановка Kafka на две минуты.*

### Запуск

В `.env` нужен пароль администратора Grafana 
(образец в `.env.example`):

```
GRAFANA_ADMIN_PASSWORD=ваш_пароль
```

```
docker compose up --build -d
```

| Что | Адрес | Доступ |
| --- | --- | --- |
| Grafana | http://localhost:3000 (логин `admin`, пароль из `.env`) | только с вашего компьютера |
| Prometheus | http://localhost:9090 | только с вашего компьютера |

Дашборд "Coffee Shop: наблюдаемость" лежит в папке **Coffee Shop**. 
Он описан файлом 
`observability/grafana/provisioning/dashboards/coffee-shop.json`; 
правки в интерфейсе Grafana не сохраняются, меняйте файл.

Если сервисы запущены из IDE, а не через Compose, 
Prometheus в контейнере их не увидит: 
дашборд рассчитан на `docker compose up`.

### Метрики

| Метрика в Prometheus | Тип | Сервис | Что показывает |
| --- | --- | --- | --- |
| `outbox_events_pending` | gauge | order-service | события в outbox, ещё не ушедшие в Kafka; в норме около 0 |
| `outbox_publish_errors_total` | counter | order-service | неудачные попытки ретранслятора опубликовать событие в Kafka |
| `orders_by_status_total{status}` | counter | order-service | сколько раз заказы достигали статуса `NEW`, `PREPARING`, `READY` |
| `barista_order_preparation_seconds_*{outcome}` | timer | barista-service | время обработки заказа бариста; `outcome` равен `success` или `error` |
| `barista_dlt_messages_total{topic}` | counter | barista-service | сообщения, отправленные в `*.dlt` |

Как читать эти метрики:
- Ошибки публикации считаются по **попыткам**. 
Пока Kafka недоступна, одно событие даёт ошибку при каждом опросе. 
События при этом не теряются: они ждут в outbox, и это видно по `outbox_events_pending`.
- Счётчики обнуляются при перезапуске сервиса, поэтому на дашборде используются `increase()` и `rate()`.
- Заказ в статусе попадает в `orders_by_status_total` только после коммита транзакции, 
и только при реальном переходе. Повторные и устаревшие события не считаются.
- Таймер включает искусственную паузу `barista.preparation-time` (по умолчанию 5 с). 
Заказ с ошибкой даёт 3 записи `error`: 1 попытка и 2 повтора.
- Ряд `barista_dlt_messages_total` появляется после первого сообщения в DLT. 
До этого его нет, и панели на дашборде это учитывают.

Чтобы наполнить дашборд, создайте несколько заказов. 
Заказ с напитком `сломанный` уйдёт в DLT. 
Если остановить Kafka (`docker compose stop kafka`), очередь outbox вырастет и появятся ошибки публикации. 
После `docker compose start kafka` очередь снова станет пустой.

### Что закрыто от внешнего мира

Actuator не публикуется наружу:
- Actuator работает на отдельных management-портах (`9081` у order-service, `9082` у barista-service). 
На основном порту 8081 путей `/actuator/**` нет.
- Management-порты не опубликованы в `compose.yaml`. Prometheus ходит к ним по внутренней сети Compose.
- Включены только `health` и `prometheus`, а `health` не показывает деталей.
- Prometheus и Grafana привязаны к `127.0.0.1`, а Grafana требует пароль из `.env`.

В проекте нет Spring Security, поэтому защита держится на разделении портов и сетевой изоляции, т.к. учебный проект.

### Тесты метрик

Модульные тесты (`OrderMetricsTest`, `OutboxMetricsTest`, `BaristaMetricsTest`) проверяют 
точные значения без Docker. Интеграционные (`OrderMetricsIntegrationTest`, `BaristaMetricsIntegrationTest`) 
проверяют метрики на настоящих PostgreSQL и Kafka.

## Тесты

```
cd order-service && ./mvnw verify
cd barista-service && ./mvnw verify
```

Для тестов нужен запущенный Docker: Testcontainers сам поднимает PostgreSQL и Kafka.

GitHub Actions собирает и тестирует оба сервиса параллельно.
