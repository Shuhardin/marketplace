# Marketplace

Учебный маркетплейс на Go, разбитый на микросервисы: nginx как единая точка входа, Consul для регистрации сервисов, RabbitMQ для событий, gRPC и Circuit Breaker в оплате.

## Стек

Go 1.26, Gin, gRPC, RabbitMQ, Consul, Nginx, GraphQL, Swagger, Docker Compose.

## Архитектура

```
клиент ──► nginx :80 ──► auth :8081
                     ├─► catalog-1 :8082 / catalog-2 :8083
                     ├─► order :8084 ──gRPC──► payment :8086 (50051)
                     └─► graphql :8085 ──► order, catalog

order / payment / notification ◄──► RabbitMQ :5672 (UI :15672)
все сервисы регистрируются в Consul :8500
```

## Сервисы

| Сервис | Порт | Что делает |
|---|---|---|
| auth | 8081 | регистрация, логин, JWT |
| catalog-1 / catalog-2 | 8082 / 8083 | CRUD товаров, две реплики |
| order | 8084 | заказы, события, Circuit Breaker |
| payment | 8086 / 50051 | имитация оплаты, gRPC |
| notification | 8087 | уведомления по событиям |
| graphql | 8085 | GraphQL поверх order и catalog |

## Запуск

```bash
docker compose up --build
```

| Что | URL |
|---|---|
| API | http://localhost |
| RabbitMQ UI | http://localhost:15672 (guest/guest) |
| Consul UI | http://localhost:8500 |
| Swagger Auth | http://localhost/api/auth/api-docs/index.html |
| Swagger Catalog | http://localhost/api/catalog/api-docs/index.html |
| GraphQL Playground | http://localhost/graphql |

## API

| Метод | Путь | Описание |
|---|---|---|
| POST | `/api/auth/register` | регистрация |
| POST | `/api/auth/login` | логин, возвращает JWT |
| GET | `/api/auth/me` | текущий пользователь |
| GET/POST | `/api/catalog/products` | список / создание товара |
| GET/PUT/DELETE | `/api/catalog/products/{id}` | товар по ID |
| POST | `/api/orders` | создать заказ |
| GET | `/api/orders?userId={id}` | заказы пользователя |
| GET | `/api/orders/{id}` | заказ по ID |
| GET | `/check-payment/{orderId}` | проверка оплаты через gRPC |

```bash
curl -X POST http://localhost/api/catalog/products \
  -H "Content-Type: application/json" \
  -d '{"name":"Ноутбук","price":999.99}'

curl -X POST http://localhost/api/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user-1","items":[{"product_id":"<ID>","quantity":2,"price":999.99}]}'
```

GraphQL:

```graphql
query {
  ordersByUserId(userId: "user-1") {
    id
    createdAt
    items { quantity product { name price } }
  }
}
```

## Как работает заказ (Saga)

`POST /api/orders` → order создаёт заказ (`PENDING`) и публикует `order_created` → payment с вероятностью 70% публикует `payment_completed`, иначе `payment_failed` → order ставит `CONFIRMED` или `CANCELLED` → при отмене публикуется `order_cancelled` → notification «отправляет» уведомление.

## Circuit Breaker

В order для gRPC-вызовов payment: 3 ошибки подряд → `OPEN`, через 5 секунд → `HALF-OPEN`, успешный запрос → `CLOSED`. Пока breaker открыт, `/check-payment` возвращает fallback.

```bash
curl "http://localhost/check-payment/order-1?fail=true"   # 3 раза
curl "http://localhost/check-payment/order-1"             # fallback
```

## Ограничения

Проект учебный: данные хранятся в памяти, реплики каталога не разделяют состояние, `payment_completed` читают два конкурирующих потребителя, сообщения без подтверждений и retry, остальные сервисы не проверяют JWT, тестов нет.
