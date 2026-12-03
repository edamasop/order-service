# order-service

Owns order creation, customer-scoped reads, administrative updates, and
cancellation. Order and outbox changes are committed in the same transaction.

## HTTP API

The OpenAPI contract for this service is [`openapi/openapi.yaml`](openapi/openapi.yaml).

| Method | Path | Access |
|---|---|---|
| `POST` | `/v1/orders` | Customer; supports `Idempotency-Key` |
| `GET` | `/v1/orders` | Authenticated customer |
| `GET` | `/v1/all/orders` | Admin |
| `GET` | `/v1/orders/{id}` | Owner or admin |
| `PUT`, `DELETE` | `/v1/orders/{id}` | Admin |
| `POST` | `/v1/orders/{id}/cancel` | Owner or admin |

All endpoints require a bearer token, except `/health`, `/ready`, and `/metrics`.
