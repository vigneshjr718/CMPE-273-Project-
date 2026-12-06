# Coordinator - Package B

Package B coordinates order fulfillment through durable workflows, seller adapters,
Kafka intake and outbox publication. It owns its service code and database state.

## Current status

Implemented: transactional order intake; concurrent seller quote collection;
durable reservation attempts; bounded lookup and same-key replay reconciliation;
transactional outbox publication; delivery polling; confirmed cancellation/fencing
and safe replacement; and persisted workflow scheduling with restart recovery.
Intake, the workflow worker, outbox relay, and HTTP API run as separate processes.
The API's readiness check covers its database and migrations, not worker progress.

Shared event schemas are published in `contracts/events/`, with status definitions
in `contracts/status-values.md`. B's event intake and recovery rules are explained
in the [numbered system architecture](../../docs/ARCHITECTURE.md) and
[coordinator recovery diagrams](../../docs/COORDINATOR_RECOVERY.md).

The main baseline includes B's bootstrap-offset fix from PR #18. D's integrated
Compose/tracker changes and A's UI/service are still integration follow-ups at this
documentation baseline. Check [TRACKER_INTEGRATION.md](TRACKER_INTEGRATION.md) and
the root README before treating the full customer application as runnable.

**Remaining:** joint deployed A/B/C/D customer-flow and failure/recovery checks,
deployed end-to-end performance, and final report/demo evidence. The local
PostgreSQL intake benchmark is recorded in [B benchmark results](../../benchmarks/coordinator/RESULTS.md). Controlled demos and component tests
are recorded separately in [VERIFICATION.md](VERIFICATION.md); they do not alone
prove the deployed full stack.

## Quick local verification (Python 3.12)
From the repository root:

```bash
cd services/coordinator
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

The default tests do not require Docker or a running seller/DB/broker. They use controlled
HTTP fixtures and temporary **SQLite** databases for local schema/transaction
checks. Current opt-in PostgreSQL tests are documented in RECONCILIATION.md.
An additional opt-in PostgreSQL/Kafka replay check is documented in OUTBOX.md.

To start the HTTP API:

```bash
cp -n .env.example .env
python -m uvicorn app.main:app --port 8002 --no-access-log
```

Open http://localhost:8002/health and http://localhost:8002/docs.
Without a configured, migrated database, /ready correctly returns HTTP 503.
/ready checks this component's database and migration revision only. Kafka connectivity and
worker progress need separate operational checks. The relay is a
separate CLI/process, so /ready does not certify its health or Kafka connectivity.
Health/readiness identify the implementation as durable_workflows;
workers=not_started_in_http_process keeps the separate-process boundary explicit.

## PostgreSQL migrations
Ask C/D for the coordinator-only role/credentials and database connection. The
example credentials are synthetic local placeholders, not deployment secrets.
Configure COORDINATOR_DATABASE_URL in .env, then:

```bash
python -m alembic upgrade head
python -m uvicorn app.main:app --port 8002 --no-access-log
```

Run migrations as an explicit deployment step, once, before starting replicas.
No startup create_all or automatic destructive database reset is used.
The downgrade command removes coordinator-owned tables; use only on a disposable
test database. Do not run it against data you need.

## Container
The Docker build context is **services/coordinator**, not the repository root:

```bash
docker build -t partstream-coordinator:local .
docker run --rm --env-file .env -p 127.0.0.1:8002:8002 partstream-coordinator:local
```

Inside a container, localhost refers to that container. Set database/seller/
broker addresses to the agreed Compose service names rather than host addresses.
Provide D the [compose.fragment.yaml](compose.fragment.yaml) example; D owns
merging it into infra/docker-compose.yml. No DB/broker/seller services are
created by this package.

## Dependencies
Requirements and transitive constraints record the Python 3.12 resolution tested
here. These are service-local candidates pending team version agreement.
requirements-dev.txt adds test dependencies; they are not installed by Docker.
The constraints file includes test-package pins but they are installed only by
requirements-dev.txt. Do not commit .env, virtual environments or test DBs.

## Guides and verification
- [Intake benchmark](../../benchmarks/coordinator/README.md): PostgreSQL acceptance throughput, latency and duplicate-race audits; excludes full fulfillment.
- [TRACKER_INTEGRATION.md](TRACKER_INTEGRATION.md): B/D contracts, shared Compose integration and compatibility checks.
- [INGESTION.md](INGESTION.md): transactional order acceptance and replay.
- [RESERVATIONS.md](RESERVATIONS.md): persisted attempts and normal allocation.
- [RECONCILIATION.md](RECONCILIATION.md): uncertain reservation recovery.
- [OUTBOX.md](OUTBOX.md): Kafka workflow event publication.
- [DELIVERY.md](DELIVERY.md): delivery observations and late detection.
- [REPLACEMENT.md](REPLACEMENT.md): terminal fencing and safe replacement.
- [ORDER_CONSUMER.md](ORDER_CONSUMER.md): Kafka intake and offset handling.
- [SCHEDULER.md](SCHEDULER.md): durable scheduling and worker restart recovery.
- [VERIFICATION.md](VERIFICATION.md): recorded results, reproduction and limits.

Run `alembic upgrade head` after schema updates. Migration `0005_workflow_jobs`
adds/backfills workflow jobs while preserving accepted orders, attempts,
cancellation/delivery evidence and saved outbox events.

Live A/C/D integration, broader deployment verification, benchmarks and final
diagrams/report remain pending against agreed team contracts.
