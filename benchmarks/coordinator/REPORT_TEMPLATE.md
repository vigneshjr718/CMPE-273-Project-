# Package B — PostgreSQL intake performance

Status: **not measured yet**. Fill this in from a successful saved PostgreSQL report.

## Setup

- Run date / JSON filename:
- Git revision and tracked-change status:
- Client machine CPU, RAM and OS:
- PostgreSQL host and Docker CPU/RAM allocation:
- Storage and other concurrent workloads:
- PostgreSQL version / synchronous_commit / fsync:
- Orders per dataset / repetitions / warmup:
- Concurrency levels / engine and pool configuration:

Scope: direct coordinator database acceptance, including transaction commit and
internal duplicate retries. Excludes HTTP, Kafka transport/offset commit, event
validation, sellers, workflow fulfillment and tracker visibility.

## Results

| Concurrency | Workload | Successful calls/s, mean ± sample SD | Median latency per trial (ms) | p95 per trial (ms) | Errors | All invariants passed? |
|---|---|---|---|---|---|---|
| 1 | Unique acceptance | pending | pending | pending | pending | pending |
| 1 | Same-event replay | pending | pending | pending | pending | pending |
| 1 | Duplicate race reference | pending | pending | pending | pending | pending |
| 10 | Unique acceptance | pending | pending | pending | pending | pending |
| 10 | Same-event replay | pending | pending | pending | pending | pending |
| 10 | Concurrent duplicate race | pending | pending | pending | pending | pending |

Report trial medians/p95s as a range or list, or explicitly label an average across
trial percentiles. Do not call the average of p95s a pooled global p95.

## Correctness and interpretation

- Expected and observed workload outcomes:
- Changed payload rejected under reused event ID and reused order ID:
- Workflow/inbox/outbox/job identity and content checks:
- No seller processing / no published benchmark outbox rows:
- Cleanup complete:
- Explain observed concurrency/latency differences only to the extent supported
  by the results. Do not infer CPU saturation or a specific lock bottleneck without
  measuring it. Error-free application behavior matters more than a high request rate.

## Evidence limits

This is a closed-loop local component experiment. It is not a benchmark of the
customer UI, cloud deployment, Kafka, seller inventory transactions, or fulfillment.
Describe the fixed trial order, growing database/cache effects, pool limits and
shared host/container resources. Attach the raw JSON and keep failed runs separate.
