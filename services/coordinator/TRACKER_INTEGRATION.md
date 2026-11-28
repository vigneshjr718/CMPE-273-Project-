# Coordinator and tracker integration

Updated November 28, 2026 against D's integration PR #17 at
`fb2280b132f39cd1d853bed54de9172f35ee4531`. PR #13 is now merged into main;
B's full implementation and C's seller service are present there. D's folded
Compose/tracker changes are on PR #17 until that PR merges.

## Answers to D's B-related questions

- Status definitions and all 19 event types are in
  [contracts/status-values.md](../../contracts/status-values.md).
  [workflow.events.schema.json](../../contracts/events/workflow.events.schema.json)
  describes the actual B producer. `order.created.schema.json` records B's current
  accepted A input; it does not silently adopt a proposed new shared envelope.
- D's order and line enum sets match B, with tracker-only ACCEPTED added by D.
  Preserve `payload.status` and `payload.line_status` independently. `line.cancelled`
  cancels an attempt; the line proceeds through REPLACING/QUOTING, not CANCELLED.
- UNKNOWN, RECONCILING, CANCELLATION_PENDING and RECONCILIATION_REQUIRED are
  uncertain/attention states. D's "checking, not failed" presentation is correct.
- Last delivery observation is null, IN_TRANSIT or DELIVERED. PENDING is not
  currently emitted as delivery_status. Reason/error strings are extensible;
  known categories are listed in status-values.md.
- Topics order.created/workflow.events, order_id keys, per-order versions,
  stable event IDs and consumer groups agree. B retains fail-stop input handling;
  D's local dead-letter policy does not require B to skip a poisoned record.
- A's proposed top-level order_id/state_version=0 are **not** currently accepted
  by B's strict input model. Keep the published current input or agree an adapter
  change with A/B/D first. A chooses business IDs; B allows UUID strings as IDs.
- B does not approve A's proxy-path decision or C's physical dispatch/fencing
  guarantees. Those owners still need to confirm their respective contracts.

## Resolved tracker finding and version gaps

D's PR #17 fixes the replaced flag: a CANCELLED predecessor must have a linked
successor (`replaces_attempt_id`) that reached RESERVED or DELIVERED. Cancellation
alone, failed successor selection, or a successor still RESERVING stays false.
B's actual-source compatibility tests now verify the no-successor, confirmed
successor and intermediate cancellation/replacement views against D's new code.
The previous November 22 finding remains historical evidence in VERIFICATION.md.

B events are not complete multi-line snapshots. Version gaps can leave incomplete
line/attempt history; replay retained ordered events to rebuild it. Do not infer
cross-system exactly-once delivery or rebuild-from-any-event semantics.

## Reproduce the cross-component checks

Run from the repository root. Obtain D in a separate worktree, so its `app`
package cannot overwrite B's `app` package. If the temporary directory already
exists, inspect/reuse it instead of deleting work.

```bash
git fetch origin feature/package-d-integration
git worktree add --detach /tmp/partstream-tracker-review origin/feature/package-d-integration
cd services/coordinator
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pip check
COORDINATOR_TRACKER_SOURCE=/tmp/partstream-tracker-review/services/tracker python -m pytest -q
```

The optional cross-component cases generate events through B's actual persistence,
orchestrator, reconcilers and pollers. They then start a fresh interpreter using
D's actual decoder, Projector, SQLAlchemy read model and API response builder.
Every rendered response validates against D's OpenAPI schema. No events are
hand-edited to make the services agree. All databases are disposable SQLite;
seller replies are controlled fixtures. No cloud credentials or running services
are used. Without COORDINATOR_TRACKER_SOURCE, only the 12 external-D cases skip;
the 12 emitted-event schema cases and catalog drift check still run.

Coverage: reservation, IN_TRANSIT, delivery, lateness, overdue failed poll,
unknown reservation, reconciliation success/exhaustion, confirmed replacement,
lost cancellation reply, cancellation followed by no stock, and delivery winning
the cancellation race. Each case also checks duplicate last-event delivery,
stale lower version with a new event ID, and late A creation without regression.
The resolved replaced flag is checked before and after successor confirmation,
alongside status/attempt identity, counts, reason, terminal flags and API schemas.

Set COORDINATOR_TRACKER_EVIDENCE_DIR to a scratch directory to retain each
synthetic scenario's real B events, B snapshot and D views/outcomes for inspection.
For the coordinator's real infrastructure checks, additionally enable
COORDINATOR_POSTGRES_TESTS=1 and COORDINATOR_KAFKA_TESTS=1 using the existing local
test services. These opt-ins do not turn the SQLite B/D projection test into a
live broker/cloud test. See VERIFICATION.md for recorded counts.

## Canonical deployment configuration

D's PR #17 folds B's migration/HTTP/intake/worker/relay definitions into
`infra/docker-compose.yml`. The separate B overlay has been removed to avoid
configuration drift. Use the canonical file **after PR #17 merges**, or use D's
reviewed integration branch for testing; main's older Compose layout is not the
integrated runtime. No D-owned infrastructure file is changed by this B fix.

| Process | Command | Boundary |
| --- | --- | --- |
| coordinator-migrate | python -m alembic upgrade head | One-shot, only B's DB, after D's db-init |
| coordinator | Uvicorn image default | HTTP health/docs/readiness |
| coordinator-intake | python -m app.tools.consume_orders --watch | order.created -> B acceptance/job |
| coordinator-worker | python -m app.tools.run_workflows --watch | Saved Saga jobs -> seller HTTP/state/outbox |
| coordinator-relay | python -m app.tools.publish_outbox --watch | B outbox -> workflow.events |

All long-running processes wait for B migration success and D topic initialization.
The role/DB are coordinator/coordinator_db. D supplies COORDINATOR_DATABASE_URL
from COORDINATOR_DB_PASSWORD, kafka:9092, order.created/workflow.events, group
coordinator-v1 and seller-1..5 on ports 8101..8105. No new schema/dependency change
is introduced; the required revision remains 0005_workflow_jobs. No host ports
are added for the worker processes. /ready verifies DB/schema, not worker progress.

From the repository root with D's configured infra/.env (never commit it):

```bash
coordinator_compose() {
  docker compose --env-file infra/.env -f infra/docker-compose.yml "$@"
}
coordinator_compose --profile apps config --quiet
```

Keep config output private; resolved environment values can contain passwords.
For an existing initialized group, deploy using D's runbook/script. For a new
consumer group, stop intake peers, start the migrated HTTP/publication path, and
perform one deliberate bootstrap before starting normal intake:

```bash
coordinator_compose --profile apps stop coordinator-intake
coordinator_compose --profile apps up -d --build --wait coordinator coordinator-relay
coordinator_compose --profile apps run --rm --no-deps coordinator-intake \
  python -m app.tools.consume_orders --bootstrap-earliest
coordinator_compose --profile apps up -d --build --wait coordinator-intake
```

The fixed bootstrap saves the broker's earliest retained next offset for EVERY
assigned partition lacking a group offset, including empty partitions. It never
moves existing commits and acknowledges no records. Normal restart requires no
bootstrap flag. Expired/new offsets still require this deliberate operator step;
there is no automatic reset-to-latest/earliest. D's per-partition reset-offsets
workaround is unnecessary once this B fix is deployed and bootstrap succeeds.
Do not reset partitions already containing saved progress.

The real PostgreSQL/Kafka demo now bootstraps a completely empty two-partition
topic, verifies both commits are 0 and no rows were created, then starts fresh
consumers WITHOUT bootstrap. An injected post-DB/pre-offset failure leaves the
next offset at 0 (the bootstrap position), not null; the original record still
replays. Duplicates, final offsets 3/1 and poison-input stop at offset 3 are retained.

## Worker default decision

From B's side, normal default startup of coordinator-worker in the apps profile
is acceptable for the configured team seller instances. It already runs the same
bounded durable worker with advisory ownership, persisted retry budgets,
reconciliation and terminal-fence-before-replacement checks. Default startup adds
no new state transition, polling algorithm or permission to ignore uncertainty.

Evidence: C's published contract matches B's HTTP adapter shapes and durable
idempotency/fencing requirements; D reports real B+C+D normal reservation and
slow-quote fallback tests. B's existing real-PostgreSQL restart evidence remains
recorded separately. This is not a new independent full failure-matrix/cloud test.

**C must confirm its side, and D owns the actual profile edit** from
coordinator-workflows to apps. Until that joint decision is recorded, PR #17's
worker remains opt-in; B does not silently edit D's Compose. It can be started
explicitly for testing with:

```bash
coordinator_compose --profile coordinator-workflows up -d --build --wait coordinator-worker
```

Watch worker exits/logs, due-job age, outbox backlog and consumer lag separately.
Start only one migration job before updated processes; stop B workers gracefully
for schema changes and preserve all database/Kafka volumes.

## Review status and remaining work

D's source review confirms migration/process ordering, private seller ports and
the tracker flag fix. Its own tests plus B's updated actual-source projection
checks cover API/status semantics; Compose rendering is a configuration check.
D's local RESERVED/~1.5s and slow-seller results are D-reported live evidence,
not B-measured benchmarks. No cloud deployment or teammate message was performed
by this review. A/frontend remain separate integration work. Remaining joint
verification includes live cancellation/lost-response/restart scenarios, cloud
rollout, measurements and final diagrams/report.
