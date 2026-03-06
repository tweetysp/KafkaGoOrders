# KafkaGoOrders

Система обработки заказов в реальном времени на базе Apache Kafka и Go. Эмулирует поток заказов, обрабатывает их через Kafka, сохраняет в PostgreSQL с in-memory кэшом и предоставляет веб-интерфейс для поиска.

## Архитектура

```
Emulator --> Kafka (topic: orders) --> Consumer --> PostgreSQL
                                          |
                                          +--> In-memory Cache
                                          |
                                     HTTP API (:8081)
                                          |
                                     Nginx (:8080)
                                          |
                                      Web UI (браузер)
```

### Компоненты

| Сервис | Описание |
|--------|----------|
| **emulator** | Генерирует тестовые заказы и публикует их в Kafka с заданным интервалом |
| **consumer** | Читает заказы из Kafka, сохраняет в PostgreSQL, кэширует в памяти, отдаёт через HTTP API |
| **kafka** | Apache Kafka 4.1.1 в режиме KRaft (без Zookeeper), 3 партиции |
| **postgres** | PostgreSQL 15 с JSONB-полями для delivery и payment |
| **nginx** | Раздаёт статику и проксирует `/api/*` на consumer |

## Быстрый старт

```bash
docker compose up -d
```

Веб-интерфейс откроется по адресу: http://localhost:8080

## Переменные окружения

### Consumer

| Переменная | По умолчанию | Описание |
|------------|--------------|----------|
| `PORT` | `8081` | Порт HTTP-сервера |
| `DATABASE_URL` | `postgres://orders_service_user:service_user_123@postgres:5432/order_service_db?sslmode=disable` | Строка подключения к PostgreSQL |
| `KAFKA_BROKERS` | `kafka:9092` | Адрес брокера Kafka |
| `KAFKA_TOPIC` | `orders` | Топик для чтения |
| `KAFKA_GROUP_ID` | `order-consumer-group` | Consumer group ID |

### Emulator

| Переменная | По умолчанию | Описание |
|------------|--------------|----------|
| `INTERVAL` | `5` | Интервал между заказами (секунды) |
| `KAFKA_BROKERS` | `kafka:9092` | Адрес брокера Kafka |
| `KAFKA_TOPIC` | `orders` | Топик для публикации |

## HTTP API

Все эндпоинты доступны через Nginx на порту `8080` с префиксом `/api/`, либо напрямую на `8081`.

### GET /order/{order_uid}

Возвращает заказ по ID. Поиск сначала в кэше, затем в БД.

```bash
curl http://localhost:8080/api/order/order-1234567890-1
```

**Ответ:**
```json
{
  "order_uid": "order-1234567890-1",
  "track_number": "TRACK-1234567890",
  "entry": "WBIL",
  "delivery": { "name": "...", "city": "...", ... },
  "payment": { "amount": 1817, "currency": "USD", ... },
  "items": [ { "name": "Mascaras", "brand": "Vivienne Sabo", ... } ],
  "date_created": "2024-01-01T12:00:00Z"
}
```

### GET /stats

Статистика потребителя: счётчики сообщений, размер кэша и примеры ID заказов.

```bash
curl http://localhost:8080/api/stats
```

### GET /health

Проверка работоспособности сервиса.

```bash
curl http://localhost:8080/api/health
# {"status":"ok"}
```

## Схема базы данных

```sql
-- Заказы (delivery и payment хранятся как JSONB)
orders (id, order_uid, track_number, entry, locale, customer_id,
        delivery_service, shardkey, sm_id, date_created, oof_shard,
        delivery JSONB, payment JSONB, created_at, updated_at)

-- Товары в заказе
items (id, order_uid, chrt_id, track_number, price, rid, name,
       sale, size, total_price, nm_id, brand, status)
```

GIN-индексы на JSONB-поля позволяют эффективно искать по городу доставки, email и провайдеру оплаты.

## Порты

| Сервис | Порт |
|--------|------|
| Nginx (Web UI + API) | `8080` |
| Consumer (HTTP API) | `8081` |
| PostgreSQL | `5432` |
| Kafka | `9092` |

## Структура проекта

```
KafkaGoOrders/
├── docker-compose.yaml            # Оркестрация всех сервисов
├── nginx.conf                     # Конфигурация Nginx
├── create-order-dev-tables.sql    # DDL: создание таблиц и индексов
├── html/
│   └── index.html                 # Веб-интерфейс поиска заказов
└── go-service/
    ├── consumer/                  # Kafka Consumer + HTTP API
    │   ├── main.go
    │   ├── go.mod
    │   └── Dockerfile
    └── emulator/                  # Kafka Producer (генератор заказов)
        ├── main.go
        ├── go.mod
        └── Dockerfile
```

## Ключевые технические решения

- **KRaft mode** — Kafka 4.1.1 работает без Zookeeper, упрощая деплой
- **At-least-once delivery** — consumer вручную коммитит офсет только после успешной записи в БД
- **Cache-aside** — при старте кэш восстанавливается из последних 1000 заказов БД; при промахе кэша данные подгружаются из БД и помещаются в кэш
- **JSONB** — поля `delivery` и `payment` хранятся как JSONB с GIN-индексами для гибкого поиска
- **Graceful shutdown** — Consumer и Emulator корректно завершают работу по `SIGINT`/`SIGTERM`
