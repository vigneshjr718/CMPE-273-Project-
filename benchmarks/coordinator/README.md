# Coordinator intake benchmark (Package B)

Measures the real `accept_order` database path using PostgreSQL and the service's
normal SQLAlchemy engine/session configuration. This is a component benchmark:
HTTP, Kafka transport and offset commits, JSON decoding, sellers, workflow worker,
and tracker projection are excluded. Prevalidated events model Kafka intake after
decoding. Do not present the figures as customer response or fulfillment latency.

## Requirements and isolation

- Use a local disposable/test coordinator database with migration head
  `0005_workflow_jobs`. Configure `COORDINATOR_DATABASE_URL` as for normal local B
  verification. The CLI refuses SQLite and does not create tables or run migrations.
- Stop any coordinator intake, workflow worker, and outbox relay that share that
  database before running. The HTTP API can remain running. For Wendy's isolated
  demo setup these background processes have not been started by the practice steps.
- PostgreSQL must be running; Kafka and seller containers are not required.
- The benchmark creates jobs and outbox rows using a unique `bench-intake-<UUID>-`
  namespace. A private benchmark outbox topic name isolates its event metadata;
  the tool does not create or publish to a Kafka topic. Accidental workers could
  still pick up its jobs; isolation is a prerequisite, not supplied by the prefix.
- Run only against synthetic local/test data, independently of the team's shared
  live demo. Cleanup removes only rows in this run's exact UUID namespace, in FK
  order. No table truncation, global deletion, schema change, or offset reset occurs.

## What is timed

| Workload | Calls per trial | Expected outcome |
|---|---:|---|
| `unique_acceptance` | N | N new workflows, jobs, inbox records and initial outbox events |
| `same_event_replay` | N | N duplicate-event results; no additional workflow, job or outbox event |
| `concurrent_duplicate_race` | 3N | Fresh orders receive an original event twice and a new event ID with the same order payload; expect N created, N duplicate-event and N duplicate-order results |

Requests sharing identities are neighbors in the race input to encourage contention.
Concurrency 1 is a sequential reference; higher levels exercise concurrent callers.
Three requests per race order compete, rather than three unrelated sequential phases.
Each trial also rejects changed quantities under both the same and a new event ID,
then audits the exact database contents. Those two conflict probes are not timed.

Each concurrency/repetition uses new orders, but shares the warmed engine/database.
This is a closed-loop fixed-request benchmark: a client starts its next request
when the previous finishes. It does not model an independent arrival rate or provide
saturation/capacity guarantees. Database growth/cache state, other laptop apps,
Docker CPU/RAM limits, connection-pool limits, and background services affect results.
No database reset or cache flush occurs between trials.

A single untimed warmup precedes the experiment. Timed latency starts just before
`accept_order` and ends after its awaited result/exception, including pool waits,
internal IntegrityError retries, SQL transactions and commit. Input generation,
client admission waiting outside the active client slots, warmup, audits and cleanup
are excluded. Throughput is successful calls divided by workload wall time;
latencies include all attempts (including errors) and use nearest-rank p95/p99.
Median is reported per trial; the summary's mean p95 is a mean of trial p95s,
not a pooled global percentile. The raw trials are retained in the JSON.

## Run on Mac

From repository root, activate the existing B virtual environment:

```bash
cd services/coordinator
source .venv/bin/activate
python -m app.tools.benchmark_intake --help
```

This patch adds no dependencies. First check the harness and existing intake tests:

```bash
python -m pytest -q tests/test_intake_benchmark.py tests/test_order_ingestion.py
```

One new test skips without `COORDINATOR_POSTGRES_TESTS=1`; that skip is expected.
Opt in explicitly to exercise real PostgreSQL races:

```bash
COORDINATOR_POSTGRES_TESTS=1 python -m pytest -q tests/test_intake_benchmark.py tests/test_order_ingestion.py
```

Small smoke benchmark (new JSON filename each time):

```bash
python -m app.tools.benchmark_intake --orders 20 --concurrency 1 5 --repeats 1 --hardware "Local Mac; add CPU/RAM and Docker resource limits" --cleanup --output ../../benchmarks/results/coordinator_intake_smoke_$(date -u +%Y%m%dT%H%M%SZ).json
```

Then the report workload:

```bash
python -m app.tools.benchmark_intake --orders 1000 --concurrency 1 10 --repeats 3 --hardware "REPLACE with Mac CPU/RAM, Docker CPU/RAM limits and storage notes" --cleanup --output ../../benchmarks/results/coordinator_intake_$(date -u +%Y%m%dT%H%M%SZ).json
```

The report workload makes 30,000 timed acceptance calls over six trials, representing
12,000 distinct logical orders, plus 10 warmup orders and 12 untimed conflict probes.
Use actual hardware notes, not the placeholder, for the final report. Useful Mac
commands are `sysctl -n machdep.cpu.brand_string`, `sysctl -n hw.memsize`, and
`sw_vers`; Docker Desktop's allocated resources are shown in its settings.

The tool prints progress and saves all trials, database durability settings,
client platform, Git revision/dirty status, summaries, errors by type and audit
results. It never writes the database URL/password. A new output path is required;
results are not overwritten. A failed workload/invariant exits nonzero and still
writes diagnostic JSON. Failed warmup/connection runs also exit nonzero; performance
numbers from a failed run must not be reported as a successful benchmark.

## Correctness checks

For each N-order dataset pair, expect 2N workflows, 2N unstarted jobs, 3N inbox
identities and 2N initial outbox events, and no seller workflow lines/attempts.
Audits check exact IDs, payloads, initial state/version, outbox topic/content and
unpublished state, and job state/run count. Changed-payload rejection must leave
all those invariants intact. Error-free throughput without these checks is insufficient.
A concurrently running worker/relay can change these rows and correctly fail the audit.

With `--cleanup`, `cleanup_completed` must also be true. The JSON report remains
on disk. If the process is force-killed, cleanup cannot be guaranteed; record its
printed run prefix/result context and investigate before removing synthetic rows.

## Reporting and limitations

Use [the report template](REPORT_TEMPLATE.md) after the actual PostgreSQL run.
Record client/DB machine resources, Docker allocations, PostgreSQL version,
`synchronous_commit`, `fsync`, date, Git revision/dirty state, workload size,
concurrency, repetitions, errors and invariant results alongside the metrics.
A local Mac result is not a GCP measurement; do not compare it directly to C's
pgbench or seller HTTP throughput. Startup/restart, seller calls and cloud end-to-end
latency remain separate integration evidence.

The first local PostgreSQL run is recorded in [RESULTS.md](RESULTS.md), with its
raw JSON retained under `benchmarks/results/`. SQLite tests validate harness
behavior only; their durations are not performance evidence.
