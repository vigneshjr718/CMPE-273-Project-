# Coordinator - Package B

Package B coordinates order fulfillment through durable workflows, seller adapters,
Kafka intake and outbox publication. It owns its service code and database state.

## Current status

Customer sourcing implementation and W-01–W-03 handoffs are documented in
[SOURCING.md](SOURCING.md), with local evidence in [evidence/RESULTS.md](evidence/RESULTS.md).
Per-part customization is P0. The order gateway, approved v2 workflows, tracker v2
and deployment routes are merged on main. Alicia reported successful public sign-in,
comparison, confirmation and tracking to RESERVED. The legacy v1 baseline remains supported.

Implemented: transactional order intake; concurrent seller quote collection;
durable reservation attempts; bounded lookup and same-key replay reconciliation;
transactional outbox publication; delivery polling; confirmed cancellation/fencing
and safe replacement for legacy v1 orders; and persisted workflow scheduling with restart recovery.
Approved v2 orders retain same-key reconciliation and restart recovery, but never
automatically substitute another seller. Definitive changed terms require review.
Intake, the workflow worker, outbox relay, and HTTP API run as separate processes.
The API's readiness check covers its database and migrations, not worker progress.

Shared event schemas are published in `contracts/events/`, with status definitions
in `contracts/status-values.md`. B's event intake and recovery rules are explained
in the [numbered system architecture](../../docs/ARCHITECTURE.md) and
[coordinator recovery diagrams](../../docs/COORDINATOR_RECOVERY.md).

The main baseline includes B's bootstrap-offset fix from PR #18. The full-stack
integration in [PR #21](https://github.com/vigneshjr718/CMPE-273-Project-/pull/21)
combines A's Order Service/UI (#16, commit `5da0527`) and D's Compose/tracker work
(#17). PR #21 is merged; the integrated configuration is now on main.

The canonical [Compose configuration](../../infra/docker-compose.yml) runs B's
HTTP API, intake, workflow worker and outbox relay separately, following a one-shot
migration. The worker starts in the default `apps` profile with the five configured
team sellers; no separate `coordinator-workflows` profile is required. B approves
this startup configuration; seller and shared deployment approval remain with C/D.
Only the public proxy publishes port 80. It strips `/api` from order/status routes;
the coordinator and seller admin endpoints have no public proxy route.

Alicia reports a fresh-volume local run through that proxy reaching `RESERVED`,
same-key order deduplication, and fallback after a slow seller quote. These are
integration-owner-reported results, not independently repeated cloud evidence.
Follow the [operations runbook](../../docs/runbook.md), including deliberate
one-time initialization for a new intake consumer group. Preserve existing offsets.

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
The [compose.fragment.yaml](compose.fragment.yaml) file is a component example.
Use D's canonical [infra/docker-compose.yml](../../infra/docker-compose.yml) for
the integrated runtime; do not combine the fragment with it. No DB/broker/seller
services are created by this package alone.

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

Architecture diagrams and the local intake benchmark are complete. Remaining
shared verification covers the deployed customer journey, an agreed seller-fault
scenario, worker recovery with real sellers, and final report/demo evidence.
