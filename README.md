# PartStream / ApexParts

### A marketplace for fast car repair parts

**CMPE 273 — Enterprise Distributed Systems · Fall 2026 · Section 01**

**San José State University · Instructor: Rakesh Ranjan**

**Team:** Soumya Atluri · Vignesh Jetty Ravi · Wendy Nguyen · Alicia Kim

## Overview

A body shop submits a parts list with a needed-by deadline for each line. PartStream
queries five simulated sellers concurrently, selects eligible sellers, and tracks
reservations and delivery progress. Different order lines can use different sellers.
The coordinator ranks eligible quotes by estimated delivery time, then seller ID;
price is available from sellers but is not the implemented ranking criterion.

When a seller is late or an operation has an uncertain outcome, the coordinator
persists the evidence and follows bounded recovery rules. A timeout does not prove
that a reservation failed. Replacement requires confirmed cancellation and a durable
fence that prevents the original operation from later reserving or delivering.
If safe recovery or fulfillment is unavailable, the system exposes that outcome
instead of promising success or retrying indefinitely.

The customer benefit is one order and one progress view across multiple sellers,
with fewer manual checks and safer handling of service interruptions.

## Integration status

The Order Service/UI (#16) and shared coordinator/seller integration (#17) were
merged through [PR #21](https://github.com/vigneshjr718/CMPE-273-Project-/pull/21).
The canonical Compose stack includes the public proxy and separate coordinator
intake, worker and relay processes. B's bootstrap fix (#18), architecture (#19)
and measured local intake benchmark (#20) are also merged.

The customer interface includes a public searchable parts catalog, a multi-part
order builder and readable tracking. Catalog metadata comes from C's deterministic
seed definitions; stock, prices and delivery are not claimed as live catalog data.
Seller matching still prioritizes eligible delivery estimates, not price.
See [Customer UI handoff](docs/CUSTOMER_UI_HANDOFF.md) for integration and verification.

**Optional customer social authentication is owned by Wendy.** Browsing stays
public. With `ORDER_AUTH_ENABLED=true`, checkout and tracking require a verified
server session, and orders belong to that customer. Supabase handles social login,
with Google first and Facebook after its provider is configured. Auth defaults off
for existing anonymous acceptance tests. See [customer authentication](docs/CUSTOMER_AUTH_HANDOFF.md).
Automated checks are separate from real Google consent and cloud acceptance.

A working public URL, full customer-flow results, and deployed failure/recovery
results should be recorded after verification. Component test counts alone do not
establish that the deployed application works end to end.

## Components and ownership

| Package | Owner | Responsibility |
|---|---|---|
| A · Order Service | Vignesh | Accept orders durably, validate inputs, retain order/line IDs, and publish creation events through an outbox. Vignesh supplied the initial customer form and lookup UI. |
| B · Coordinator | Wendy | Consume orders, compare seller quotes, manage reservations, reconcile uncertain outcomes, poll delivery, and safely replace affected reservations. |
| Customer interface · expanded contribution | Wendy | Public catalog browsing/search, multi-part order building, confirmation, readable tracking and interaction improvements, building on A's initial form and existing APIs. |
| C · Five seller instances | Soumya | Provide quotes, protect inventory, handle idempotent reservations, and retain cancellation/fencing evidence. One codebase runs with five configurations and separate databases. |
| D · Tracker, Status API and infrastructure | Alicia | Project Kafka events into customer status; integrate Compose, proxy routing, and cloud deployment. |
| Customer authentication · expanded contribution | Wendy | Supabase social OAuth, server-held PKCE, expiring/revocable sessions, CSRF checks and order ownership; coordinate Order API with Vignesh and shared deployment with Alicia. |

## Architecture Diagram

This is the logical application flow. Solid arrows show HTTP requests, dashed arrows
show Kafka event publication/consumption. Responses return to the requesting caller.
Storage and deployment boundaries are detailed in [Architecture](docs/ARCHITECTURE.md).

```mermaid
flowchart TD
    Browser["Customer browser"]
    subgraph Runtime["Application runtime · internal service network"]
        Proxy["Public proxy · port 80"]
        Order["A · Order Service and landing page"]
        Kafka["Kafka · order.created and workflow.events"]
        Coordinator["B · Intake, workflow worker and outbox relay"]
        Sellers["C · Seller instances 1–5"]
        Tracker["D · Tracker and Status API"]
        Proxy -->|"1 · Submit order"| Order
        Order -.->|"2 · Publish order"| Kafka
        Kafka -.->|"3 · Accept order"| Coordinator
        Coordinator -->|"4 · Seller calls"| Sellers
        Coordinator -.->|"5 · Publish updates"| Kafka
        Kafka -.->|"6 · Project status"| Tracker
        Proxy -->|"7 · Customer status gate"| Order
        Order -->|"Read internal status"| Tracker
    end
    Browser -->|"Use application"| Proxy
```

1. The browser submits `POST /api/orders`; the proxy forwards to A's `/orders`.
   A commits the order and its creation outbox event before returning acceptance.
2. A's publisher sends the saved event to `order.created`, using `order_id` as the key.
3. B atomically stores the workflow, inbox record, initial outbox event, and durable
   job before committing the Kafka offset. Intake does not contact sellers.
4. B's separate worker queries sellers concurrently and attempts reservations with
   selected sellers. It persists attempt keys before writes, polls delivery, and
   reconciles uncertainty. Sellers do not publish Kafka events in this version.
5. Workflow changes and their outbox events commit together. B's relay publishes
   saved events, retaining event IDs and per-order state versions on replay.
6. D consumes both topics and builds a persistent status projection. Topics can
   arrive in different orders; creation must not reset newer workflow progress.
7. The UI polls `GET /api/status/orders/{order_id}` through the proxy and A's ownership gate to D's
   internal `/status/orders/{order_id}`. Status is eventually consistent; the agreed UI
   behavior treats `404 ORDER_NOT_YET_VISIBLE` as processing and stops polling
   when `flags.terminal` is true.

For the coordinator's numbered lost-response and safe-replacement diagrams, see
[Coordinator recovery](docs/COORDINATOR_RECOVERY.md).

## Reliability and persistent state

- PostgreSQL stores authoritative orders, workflows, inventory, and tracker state
  in separate service databases. Kafka retains events and consumer offsets.
- Named Docker volumes preserve PostgreSQL and Kafka files across container
  replacement. A volume is not a backup and does not guarantee host availability.
- Transactional outboxes bridge database changes and Kafka publication. Delivery
  is at least once; consumers must tolerate duplicates. This is not an end-to-end
  exactly-once claim.
- B commits intake offsets after its database transaction and recognizes duplicate
  event IDs and duplicate order IDs with matching business data.
- Unknown reservation outcomes reuse the saved operation key during reconciliation.
  A new replacement attempt requires validated terminal fencing of its predecessor.
- Work schedules and retry budgets survive worker restarts. Exhaustion remains
  visible for investigation; failure does not imply automatic replacement is safe.

## Scope and evidence

Core scenarios are normal fulfillment, bounded seller failure handling, late-delivery
replacement when safely fenced, duplicate-message handling, and recovery after a
coordinator worker restart. Full application scenarios must be rehearsed against the
integrated runtime, including the customer UI.

| Evidence | Where to find it | What it establishes |
|---|---|---|
| Coordinator tests and controlled demos | [B verification](services/coordinator/VERIFICATION.md) | Recorded component checks; each entry states its database, broker, and seller limitations. |
| Coordinator deployment and B/D checks | [Integration guide](services/coordinator/TRACKER_INTEGRATION.md) | Bootstrap, separate processes, and tracker compatibility instructions. |
| Seller implementation and tests | [Seller guide](services/seller/README.md) | Seller API, configuration, persistence, and test instructions. |
| Tracker implementation and tests | [Tracker guide](services/tracker/README.md) | Projection, Status API, and test instructions. |
| Operational procedures | [Runbook](docs/runbook.md) | Runtime diagnosis and recovery procedures. |
| Cloud acceptance run (D) | [docs/evidence/acceptance-20261207T025101Z](docs/evidence/acceptance-20261207T025101Z/summary.md) | 14/14 checks on the GCP VM through the proxy: normal, multi-seller, invalid input, last-unit race, duplicates, lost reply, slow seller, restart, recreation, backup/restore, tracker replay. |
| Storage encryption benchmark (D) | [Storage analysis §2.5](docs/storage-analysis.md#25-measured-encryption-overhead) | LUKS vs plain disk on the VM: no throughput cost; +0.56 ms per synced write. |

Still to record: complete deployed customer-flow and failure/recovery evidence,
real-provider authentication acceptance and deployment, and final report/demo handoff. B's measured
local intake results are in [benchmarks/coordinator/RESULTS.md](benchmarks/coordinator/RESULTS.md).
Instana observability
is an extra-credit enhancement. AI photo identification and repair scheduling are
stretch goals, not implemented core features.

## Technology

| Area | Implementation |
|---|---|
| Services | Python 3.12 and FastAPI |
| Service calls | REST over HTTP on the internal network |
| Events | Apache Kafka; `order.created` and `workflow.events` |
| Database | PostgreSQL; separate databases and roles per service |
| Runtime | Docker Compose; GCP deployment being verified |
| Tests | pytest with controlled fixtures and explicit PostgreSQL/Kafka opt-ins |

## Running PartStream (Package D: runtime)

> Use the integrated Compose stack for the customer application. A new coordinator
> consumer group needs deliberate one-time bootstrap before normal intake; see
> [the operations runbook](docs/runbook.md#coordinator-first-start-once-per-new-consumer-group).
> D maintains shared Compose/proxy configuration. Keep standalone B demo stacks
> separate from the full stack.


Requires Docker with Compose v2.24 or newer. Run every command from the repository root.
Locally, always pass both compose files. `infra/docker-compose.dev.yml` publishes Postgres,
Kafka and each API on `127.0.0.1` only. Topics, keys and producers are listed in
[contracts/events/topics.md](contracts/events/topics.md).

**1. First time only: create your local config**
```bash
cp infra/.env.example infra/.env
```
`infra/.env` is git-ignored. If a port is already taken on your machine (for example a local
PostgreSQL on 5432), change `POSTGRES_HOST_PORT` / `KAFKA_HOST_PORT` there.

**2. Start infrastructure only** (Postgres, Kafka, then roles/databases and topics)
```bash
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml up -d --wait postgres kafka
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml run --rm db-init
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml run --rm kafka-init
```
`db-init` runs `infra/db-init/*.sql` with the `*_DB_PASSWORD` values from `infra/.env`, and
`kafka-init` prints `ok <topic>` for each topic. Both exit 0 and are safe to re-run.
(Don't rely on `up --wait` for these one-shot jobs: it can return before they finish.)

**3. Start all application services**
```bash
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml --profile apps up -d --build
```
Apps wait until Postgres is healthy and `db-init` and `kafka-init` have finished. `order-migrate`
and `coordinator-migrate` apply A's and B's Alembic migrations before their services start.
Open the app at <http://localhost/>. The Caddy `proxy` sends everything to the order service:
- `/api/orders*` and `/api/status/*`, with `/api` stripped. The order service checks that the
  order may be viewed, then forwards `/status/*` to the tracker.
- `/auth/*` (customer sign-in) and the page at `/`.

Routes: [infra/proxy/Caddyfile](infra/proxy/Caddyfile). Customer sign-in is off unless
`ORDER_AUTH_ENABLED=true` is set in `infra/.env` (see `infra/.env.example`).
A new coordinator consumer group needs a one-time initialization; see
[docs/runbook.md](docs/runbook.md), "Coordinator first start".

**4. Stop everything (data is kept)**
```bash
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml --profile apps down
```

**5. Logs and status**
```bash
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml --profile apps logs -f --tail=100 tracker   # omit the name for all
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml --profile apps ps -a
```

**6. Tracker tests** (no Docker needed; see [services/tracker/README.md](services/tracker/README.md))
```bash
cd services/tracker
python3.12 -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python -m pytest -q
```

**7. Cloud VM: deploy with `infra/cloud/deploy.sh`** (on the VM, from the repository root)
```bash
infra/cloud/deploy.sh          # pull the checked-out branch, then build and start every app service
infra/cloud/deploy.sh --list   # only show what would be deployed or skipped
```
The script checks that the encrypted data disk and `infra/.env` are in place. It uses only
`infra/docker-compose.yml` and never the dev file, so only the proxy (port 80) is published.
VM setup is in [infra/cloud/provision.md](infra/cloud/provision.md) and operations are in
[docs/runbook.md](docs/runbook.md).

**8. Wipe all data**

> ⚠️ **`down -v` permanently deletes the `postgres-data` and `kafka-data` volumes**: every
> database (orders, workflows, inventory, tracker state) and every Kafka topic, message and
> consumer offset. It cannot be undone. Never run it on the cloud VM without a verified backup.
```bash
docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml --profile apps down -v
```
After a wipe, the next start recreates the roles and databases (`db-init`, which runs
`infra/db-init/*.sql` on every start), and step 2 recreates the topics.
