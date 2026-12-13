# Coordinator failure and recovery

These numbered flows explain Package B's implemented safety rules. They are not
claims that every scenario has already been verified in the deployed full stack.
See [B's recorded verification](../services/coordinator/VERIFICATION.md) for the
infrastructure and controlled-seller limits of each test or demo.

## Version scope

Lost-response reconciliation and durable worker restart recovery apply to both legacy
v1 orders and approved v2 orders. V2 reuses the approved seller, operation key and
saved request body; a timeout never authorizes a new supplier. Definitive changed
terms produce PLAN_CHANGED and require review while other reservations remain real.

The automatic cancellation/fencing/replacement flow below is for legacy v1 orders.
Approved v2 orders do not automatically cancel or replace sellers, including when a
hard delivery estimate becomes late. Re-approval is not implemented. A flexible
preferred date is not a hard deadline. Do not use a new customer-UI v2 order to
demonstrate legacy automatic replacement.

## Reservation committed but response lost

The important failure is uncertainty: the seller can commit stock while B receives
no usable response. Retrying against a different seller immediately could create
an overlapping reservation. The operation key below identifies one logical attempt.

```mermaid
sequenceDiagram
    participant W as B workflow worker
    participant DB as B PostgreSQL
    participant S as C seller API
    participant SD as Seller PostgreSQL
    W->>DB: 1. Commit attempt and stable operation key K
    W->>S: 2. Reserve using K
    S->>SD: 3. Commit reservation and key receipt atomically
    S--xW: 4. Response lost across the network
    W->>DB: 5. Persist UNKNOWN and bounded retry schedule
    Note over W,DB: Worker can stop while saved attempts and jobs survive
    W->>DB: 6. Recover due job under the per-order lock
    W->>S: 7. Lookup original operation key K
    S->>SD: Read durable outcome for K
    SD-->>S: Original reservation
    S-->>W: Matching reservation evidence
    W->>DB: 8. Commit RESERVED and workflow outbox event together
```

1. B saves intent before the external write. A crash cannot erase the identity of
   an operation that might have reached the seller.
2. C atomically protects stock and remembers the key; replaying that operation
   must not reserve twice under the agreed seller contract.
3. A timeout leaves the outcome uncertain. B does not treat it as a rejection.
4. After a worker restart, an interrupted `RESERVING` attempt is also treated
   conservatively as unknown; the original attempt and key remain unchanged.
5. Reconciliation looks up the original key. When lookup finds no record, B can
   replay the same reservation key within its saved budget and deadline checks;
   absence alone is not proof that a new seller is safe.
6. Valid evidence updates state and the outgoing event atomically. B's separate
   relay eventually publishes it; the tracker then updates the customer view.
7. Persistent uncertainty or exhausted retry budget remains visibly
   `RECONCILIATION_REQUIRED`. No automatic success or unlimited retry is implied.

The sequence diagram shows the successful lookup path. The numbered explanations
above also cover its alternative outcomes; they are not additional HTTP calls.

## Safe replacement after a late reservation (legacy v1)

```mermaid
flowchart TD
    Late["1 · Late reservation or explicit cancellation decision"]
    Intent["2 · Persist cancellation intent and stable cancellation key"]
    Cancel["3 · Request cancellation/fencing of original operation"]
    Proof{"4 · Validate seller evidence"}
    Pending["Persist CANCELLATION_PENDING; retry within saved budget"]
    Delivered["Persist delivered evidence; do not replace"]
    Fenced["5 · Commit CANCELLED and durable terminal fence receipt"]
    Select["6 · Requote eligible untried sellers before deadline"]
    Next["7 · Persist successor with a new attempt/key before reserving"]
    End["Record UNFULFILLED or RECONCILIATION_REQUIRED, as appropriate"]
    Late --> Intent --> Cancel --> Proof
    Proof -->|"Uncertain"| Pending
    Pending -->|"Retry due"| Cancel
    Pending -->|"Budget spent"| Review["Keep pending and require investigation"]
    Proof -->|"Delivered"| Delivered
    Proof -->|"Fence confirmed"| Fenced
    Fenced --> Select
    Select -->|"Eligible seller"| Next
    Select -->|"No safe choice"| End
```

A terminal fence means the original operation cannot later reserve or deliver,
including an older request that arrives late. B validates the receipt and operation
identity; C must actually enforce that guarantee in its own database.

Replacement uses a fresh attempt/key linked to the cancelled predecessor. If the
successor response is lost, that successor also needs same-key reconciliation.
A pending cancellation, HTTP 404, expired quote, or network timeout alone cannot
justify creating the replacement. Quote-read failure is different from confirmed
lack of eligible stock and remains visible as uncertainty.

The automatic worker handles late reserved lines and resumes saved cancellation
work. An unresolved initial reservation is reconciled first; it is not silently
converted into a replacement. The explicit replacement CLI is a cancellation
decision, not a read-only check.

## Database-before-offset intake rule

Intake commits the workflow, processed-event record, initial outbox event, and
workflow job in one database transaction, then commits the Kafka next offset.
A failure between those commits causes replay; B recognizes the duplicate event
or matching order rather than creating another workflow. Reversing the commit
order could skip an order that was never saved.

Invalid intake records stop the consumer without committing past the invalid
record. Later records in that partition remain unprocessed. The current serial
consumer may also stop work on other assigned partitions until restarted; Kafka's
partition ordering does not promise independent progress by this implementation.
Recovery needs a deliberate operational decision, not silent offset advancement.

## Presentation wording and evidence

| Scenario | Customer-facing evidence | Supporting technical evidence |
|---|---|---|
| Normal order | Order ID, seller assignments, and status progress | Saved workflow and seller reservation identities |
| Seller committed but reply lost | Order eventually reflects the original reservation | Same operation key; one logical reservation; successful lookup |
| Legacy v1 late seller replacement | Replacement assignment and status after safe cancellation | Predecessor fence receipt and linked successor attempt |
| Coordinator worker restart | Same order continues without resubmission | Different worker PID; original attempt/key preserved; persisted job resumed |
| Duplicate event replay | No extra order/workflow | Inbox/order uniqueness and committed-offset evidence |

Rehearse these against the final application before promising a live result.
Fault injection and worker restarts require coordination with C/D; use synthetic
orders and the shared runbook. Component tests and controlled demos remain useful
backup evidence when a deployed scenario is unavailable.

Source: [orchestrator](../services/coordinator/app/saga/orchestrator.py),
[reconciliation](../services/coordinator/app/saga/reconciliation.py),
[replacement](../services/coordinator/app/saga/replacement.py),
[worker](../services/coordinator/app/workers/workflows.py), and
[intake](../services/coordinator/app/consumers/kafka_orders.py).
