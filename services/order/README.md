# Order Service - Package A

Package A accepts a body shop parts list, validates it, stores the accepted
order and an `order.created` outbox event in one transaction, and returns a
stable order ID without waiting for sellers. The relay publishes the outbox
event to Kafka when Kafka is available; unpublished rows remain durable for a
later retry.

## Run locally

```bash
cd services/order
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
uvicorn app.main:app --reload --port 8001
```

For local tests, SQLite is used. Production should use PostgreSQL:

```bash
export ORDER_DATABASE_URL='postgresql+asyncpg://order_svc:password@postgres:5432/order_db'
export ORDER_KAFKA_BOOTSTRAP_SERVERS='kafka:9092'
alembic upgrade head
uvicorn app.main:app --host 0.0.0.0 --port 8001
```

The API is documented at `/docs`. The customer page is `/`.

## Customer interface ownership

Vignesh owns the Order Service and supplied the initial form/lookup UI. Wendy's
expanded contribution adds public catalog browsing, a multi-part order builder
and readable tracking under `web/`, using the same API contracts. `/assets/*`
serves those public static files. The Dockerfile already copies `web/`.

Wendy owns optional customer social authentication. It is disabled by default;
see [Customer auth handoff](../../docs/CUSTOMER_AUTH_HANDOFF.md) for provider setup,
server sessions, migration, ownership enforcement and proxy rollout.
See [Customer UI handoff](../../docs/CUSTOMER_UI_HANDOFF.md) for that boundary,
catalog provenance, tests and local Compose verification.

## API examples

```bash
curl -X POST http://localhost:8001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-001' \
  -d '{"lines":[{"part_id":"PART-0005","quantity":1,"needed_by":"2030-01-15T17:00:00Z"}]}'

curl http://localhost:8001/orders/<order_id>
```

Repeated POSTs with the same key and identical payload return the original
order. Reusing a key with a different payload returns `409`.

## Integration contract

See `contracts/order-api.yaml` and `contracts/events/order.created.json`.
B consumes `order.created`; D supplies the final status API used by the UI.


The curl examples use auth-disabled mode. With auth enabled, POST requires the
customer session, exact Origin and X-CSRF-Token; order/status reads require the
owner. Idempotency keys are scoped per customer.
