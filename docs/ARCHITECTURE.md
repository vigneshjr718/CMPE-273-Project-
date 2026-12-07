# Architecture and runtime boundaries

## Scope and source baseline

This document explains the integrated design. The documentation baseline is main
`6c58ac7`; A's service/UI and D's folded deployment configuration are reviewed in
PRs #16 and #17, respectively. Their presence in this diagram does not assert that
they are merged, running, or verified in GCP. Final proxy packaging and the public
URL are deployment follow-ups. The root README contains the numbered customer flow.

## Persistent state

Each database has its own service role. The five seller databases are separate
inventories, not replicas. Database arrows below represent reads and writes; dashed
arrows represent persistent volume mounts, not a second event flow.

```mermaid
flowchart TD
    subgraph Apps["Service ownership"]
        A["A · Order Service"]
        B["B · Coordinator processes"]
        C["C · Seller instances 1–5"]
        D["D · Tracker"]
    end
    subgraph PG["One PostgreSQL server · separate service roles and databases"]
        ADB[("order_db · orders and outbox")]
        BDB[("coordinator_db · workflows, jobs, attempts, inbox and outbox")]
        CDB[("seller1_db … seller5_db · inventory and durable receipts")]
        DDB[("tracker_db · inbox, projections and dead letters")]
    end
    A --> ADB
    B --> BDB
    C --> CDB
    D --> DDB
    ADB -.- PV[("postgres-data · one shared database volume")]
    BDB -.- PV
    CDB -.- PV
    DDB -.- PV
    K["Kafka broker · events and group offsets"] -.- KV[("kafka-data · broker volume")]
```

One VM, one PostgreSQL server, and one Kafka broker remain shared failure points.
A restart demonstration establishes process recovery with persistent services;
it does not establish high availability, replication, or survival of volume loss.
Backups and restore verification are separate from container persistence.

## Coordinator deployment units

B uses one image with separate commands. The API does not launch the worker.

| Process | Command or entry point | Responsibility |
|---|---|---|
| HTTP API | `uvicorn app.main:app` | Health, readiness, and diagnostic API documentation. |
| Intake | `python -m app.tools.consume_orders --watch` | Validate Kafka creation events and atomically save accepted work before committing offsets. |
| Workflow worker | `python -m app.tools.run_workflows --watch` | Scan persisted jobs and drive reservation, reconciliation, delivery, and replacement. |
| Outbox relay | `python -m app.tools.publish_outbox --watch` | Publish durable workflow events to Kafka. |
| Migration job | `python -m alembic upgrade head` | Apply B's schema before long-running processes start. |

The worker uses PostgreSQL per-order advisory locks to exclude concurrent drivers.
The lock is released on connection/process loss; persisted state and due schedules
allow another worker to recover the order. A migration job is not a long-running
application replica.

## Deployment and health

| Boundary | Configuration and behavior |
|---|---|
| Public edge | The shared frontend/proxy publishes port 80. Agreed routes are `/api/orders` to A's `/orders`, `/api/status/*` through A's customer ownership gate to D's internal `/status/*`, and `/` to the landing UI. HTTPS must be explicitly configured before claiming encrypted public traffic. |
| Internal service network | Service names resolve within Compose. Order listens on 8001, coordinator HTTP on 8002, tracker on 8004, and sellers on 8101–8105. These are internal ports in the cloud layout. |
| Local development | D's dev override publishes API, PostgreSQL, and Kafka ports on loopback. This differs from B's isolated demo containers, whose Kafka host port is 19092 and PostgreSQL host port is 55432. |
| Configuration | `infra/.env` supplies deployment passwords; service settings use `ORDER_`, `COORDINATOR_`, and `TRACKER_` prefixes. Seller instance env files select identity/database/port. Never commit credentials. |
| Startup | Infrastructure initialization and explicit service migration requirements must finish before application processing. New B consumer groups need explicit one-time bootstrap; existing committed offsets must be preserved. |
| Worker enablement | Reviewed D PR #17 keeps the worker in the `coordinator-workflows` profile. B supports default startup for agreed sellers; C/D confirmation and actual final profile configuration must be verified. |
| B health | `/health` is liveness. `/ready` checks B's database and migration head. Neither certifies intake, relay, worker progress, sellers, or end-to-end Kafka connectivity. |
| Status visibility | D's projection is eventually consistent. `RESERVED` is not `DELIVERED`; acceptance does not mean fulfillment. |

Local demo port numbers are not interchangeable with the shared Compose defaults.
A host-side Python command uses the published host address; a container uses the
service address, such as `kafka:9092`, rather than its own localhost.

## Ownership and trust boundaries

- The browser communicates through the public proxy, not directly with databases,
  Kafka, or seller administration endpoints.
- A owns accepted orders. B owns workflow decisions and their evidence. C owns
  inventory and authoritative reservation/delivery/fencing outcomes. D owns the
  customer status projection, which is not authoritative seller inventory.
- Service roles have access to their own databases. This is logical isolation on
  one server, not physical isolation or separate database replicas.
- Seller fault-injection administration is controlled by its configured admin
  token. It is for coordinated tests and should not become a public customer route.
- HTTP, broker authentication, disk encryption, and backup access are different
  controls. A diagram of private container networking does not prove all are enabled.

## Contracts and code references

- [Root customer-flow diagram](../README.md#numbered-architecture)
- [Coordinator recovery diagrams](COORDINATOR_RECOVERY.md)
- [Order event schema](../contracts/events/order.created.schema.json)
- [Workflow event schema](../contracts/events/workflow.events.schema.json)
- [Status definitions](../contracts/status-values.md)
- [Seller API contract](../contracts/openapi/seller-api.yaml)
- [Status API contract](../contracts/openapi/status-api.yaml)
- [Coordinator deployment and compatibility guide](../services/coordinator/TRACKER_INTEGRATION.md)
- [Coordinator selection implementation](../services/coordinator/app/saga/selection.py)
- [Runtime configuration](../infra/docker-compose.yml)

Some main-branch contract prose predates the integration decisions. A's agreed
creation envelope has `order_id` only in `payload` and no `state_version`; B's
workflow events carry top-level `order_id` and increasing per-order `state_version`.
Confirm the integrated source before treating older draft contract text as current.
