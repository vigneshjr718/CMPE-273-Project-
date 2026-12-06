# Package B — PostgreSQL intake benchmark results

Status: **measured locally; all six trials passed**. This measures direct coordinator
order acceptance, not HTTP, Kafka transport/offset commits, seller fulfillment, or
customer-facing status latency.

## Setup and provenance

| Field | Recorded value |
|---|---|
| Local run time | December 6, 2026, 01:17:29–01:19:28 America/Los_Angeles |
| UTC run time | 2026-12-06T09:17:29.902302+00:00–2026-12-06T09:19:28.189900+00:00 |
| Whole-run elapsed time | 118.29 seconds, including setup, warmup, audits and cleanup |
| Client | Apple M4 Pro, 12 logical CPUs, 24 GiB RAM; macOS 26.6.2 arm64; Python 3.12.14 |
| Database | Local Docker PostgreSQL 17.11, Linux aarch64 |
| Docker resources | 12 CPUs and approximately 7.75 GiB RAM available to Docker, shared with other containers |
| Storage | Type/model not recorded; this limits reproducibility and storage comparisons |
| Durability settings | synchronous_commit=on; fsync=on; max_connections=100 |
| Engine/pool | Service make_engine/make_sessions; AsyncAdaptedQueuePool, reported base pool size 5 |
| Source base | 4364b8d5a7e404eeff6e6a10ea667453f3398fa7 |
| Source modifications | Tracked modifications present at measurement; benchmark harness was applied but not yet committed. Preserve the harness with this result. |
| Workload | 1,000 orders per dataset; 1 and 10 concurrent callers; 3 repetitions |
| Warmup | 10 new orders, excluded from timed workload results |
| Isolation evidence | Every trial kept jobs unstarted and outbox events unpublished; no seller work appeared. Other host workload was not recorded. |
| Raw source | [coordinator_intake_20261206T091729Z.json](../results/coordinator_intake_20261206T091729Z.json) |

The configuration uses the service's unchanged connection-pool defaults. Concurrency
refers to active application callers, not PostgreSQL CPUs or permanently assigned
connections. No database reset/cache flush occurs between trials.

## Results

Throughput is the arithmetic mean ± sample standard deviation of the three trial
rates. Median and p95 columns give the minimum–maximum of the three per-trial
percentiles, in milliseconds. They are not percentiles pooled across all trials.

| Callers | Workload | Successful calls/s, mean ± SD | Trial median range (ms) | Trial p95 range (ms) | Errors |
|---:|---|---:|---:|---:|---:|
| 1 | New-order acceptance | 137.08 ± 3.00 | 7.17–7.60 | 9.08–10.04 | 0 |
| 1 | Same-event replay | 210.23 ± 0.22 | 4.64–4.67 | 5.90–6.03 | 0 |
| 1 | Duplicate race (sequential reference) | 162.32 ± 4.92 | 5.61–5.95 | 9.21–9.62 | 0 |
| 10 | New-order acceptance | 798.92 ± 20.50 | 11.69–11.98 | 13.38–16.98 | 0 |
| 10 | Same-event replay | 1262.01 ± 99.57 | 6.92–8.00 | 9.91–12.46 | 0 |
| 10 | Duplicate race | 575.48 ± 32.20 | 17.33–17.69 | 22.14–28.84 | 0 |

Each repetition uses fresh normal-order and race-order datasets at each concurrency
level. A trial times 1,000 new acceptances, 1,000 same-event replays, and 3,000 race
calls. The race submits one event twice and a second event ID with matching order
data for each new race order. With one caller this is a sequential reference;
with ten callers it exercises contention among matching identities.

## Correctness

The six trials executed **30,000 timed calls** with these observed outcomes:

| Outcome | Count |
|---|---:|
| New workflow created | 12,000 |
| Duplicate event recognized | 12,000 |
| Duplicate order with another event ID recognized | 6,000 |
| Recorded request errors | 0 |

The 10 warmup calls and 12 untimed changed-payload probes are additional to those
30,000 calls. All changed-payload probes were rejected as expected.

Every trial independently verified:

- Exactly 2,000 workflows with the expected IDs, original payloads, PENDING state
  and state_version=1.
- Exactly 2,000 READY workflow jobs, each unstarted and with a saved next-run time.
- Exactly 3,000 expected inbox event/order identity pairs.
- Exactly 2,000 unpublished workflow.accepted outbox records, one per order, with
  the expected topic, event/order IDs, state version and line payload.
- No workflow lines, seller attempts, delivery checks or cancellation checks.
- Reusing the event ID or order ID with changed quantity did not mutate accepted data.

All seven audit checks passed in every trial. Cleanup removed only this run's
UUID-prefixed rows and verified no rows remained in that namespace. The JSON
records passed=true and cleanup_completed=true. This supports duplicate-safe intake
under the tested workload; it is not a proof covering every possible failure.

## Interpretation

New-order acceptance rose from 137.08 to 798.92 successful calls/s between one and
ten callers, approximately **5.83× higher throughput** in this experiment. Individual
call latency also increased: trial median ranges changed from 7.17–7.60 ms to
11.69–11.98 ms. Greater aggregate throughput does not mean each call became faster.

Same-event replays reached 1,262.01 calls/s at ten callers. This is consistent with
the implementation recognizing existing state without inserting another workflow
and initial outbox event; the benchmark does not separately profile SQL costs.

The duplicate-race workload reached 575.48 calls/s at ten callers, with per-trial
p95 values of 22.14–28.84 ms. It contains both creation and overlapping duplicate
requests, so it should not be treated as the same workload as independent new
orders. The run does not isolate the cause of any particular latency or bottleneck.

The central correctness result is that all 12,000 timed logical orders retained
one workflow and one initial outbox event despite repeated/concurrent messages.

## Limits and presentation wording

This is a closed-loop, fixed-request local component experiment. Each client waits
for its call before starting the next. It does not establish maximum capacity under
an independent arrival rate. Trial order is fixed; database growth, warm caches,
shared host resources, and pool limits can affect results. No CPU saturation,
specific lock bottleneck, cloud throughput, inventory protection, or end-to-end
exactly-once guarantee is established by these measurements.

PostgreSQL reported synchronous commits and fsync enabled. That records database
configuration; this benchmark did not perform a power-loss or backup/restore test.

Suggested explanation:

> In a local PostgreSQL intake benchmark, the coordinator handled 30,000 calls
> across six trials with no recorded request errors and all data-integrity checks
> passing. With ten concurrent callers, new-order acceptance averaged about 799
> calls per second. Replayed messages did not create additional workflows. These
> are database acceptance measurements, not cloud or fulfillment performance.

See [methodology and reproduction](README.md). Keep the raw JSON and benchmark
implementation alongside this report when publishing the result.
