# Tracker + Status API (Package D)

Consumes `order.created` (A) and `workflow.events` (B) from Kafka and builds a read model of
order, line and seller progress. Serves it at `GET /status/orders/{order_id}`
(contract: [contracts/openapi/status-api.yaml](../../contracts/openapi/status-api.yaml)).

## Guarantees
- **DB first, then offset.** Each event is applied in one DB transaction, together with its
  `event_id` in `processed_events`. Only then is the Kafka offset committed (auto-commit is off).
  A crash in between causes a redelivery, which is a no-op.
- **Dedupe:** by `event_id` (`processed_events` primary key).
- **No regression:** B's events apply only if `state_version` is newer than the last one
  applied for that order. A late `order.created` fills in creation facts and never resets progress.
- **Producer authority:** `order.created` topic accepts producer `order` only; `workflow.events`
  accepts producer `coordinator` only. Violations are recorded and ignored.
- **Timestamps are never used for ordering.**
- **Unparseable messages** (not JSON, bad envelope, invalid `order.created` lines, coordinator
  event without `state_version`): by default they are written to `dead_letter_events` and the
  consumer keeps going. That row commits before the offset, and it is keyed by
  topic/partition/offset, so a redelivery cannot create a second one. `/ready` shows the count
  in `checks.dead_letter_events` but stays ready. To halt on them instead (offset not
  committed), set `TRACKER_INVALID_EVENT_POLICY=stop`.
  Events that parse but come from the wrong producer are not dead letters. They are recorded
  in `processed_events` as `rejected_authority`.
- **Restarts:** if the consumer fails, it restarts in-process with backoff and resumes from the
  last committed offsets.

## Provisional input shapes
A's and B's event schemas are not in `contracts/` yet. `app/events.py` and `tests/mock_events.py`
copy the shapes from B's coordinator branch and B's draft `order.created` example.
Both files are marked MOCK/PROVISIONAL.

## Customer sourcing (v2 events, D-01)
The tracker reads both event versions (PartStream final design agreement, sections 6 and 7):
- **`order.created` v1**: unchanged. Lines have no approved terms (`approved_terms: null`).
- **`order.created` v2**: every v1 field plus, per line, `policy`, `timing_mode`
  (`HARD`/`FLEXIBLE`), `preferred_by`, `hard_deadline` (null when FLEXIBLE),
  `approved_seller_id`, `max_unit_price_cents`, `currency`, `latest_acceptable_delivery_at`.
  A's event is the authoritative approval, so a malformed v2 line is dead-lettered, not guessed.
  An `order.created` with an unknown `schema_version` (3+) is dead-lettered too.
- **B's v2 workflow events** repeat the approved terms on every line event. The tracker uses
  them only to fill gaps until A's `order.created` arrives (never to overwrite it). Unreadable
  fields there are dropped and the event still applies.
- **Approved vs actual:** approved terms are stored separately from the seller's actual facts.
  The actual unit price comes from `unit_price_cents` on an event for the line's **current**
  attempt. `currency` alone is not an actual fact, because B repeats the approved currency on
  every line event. A new attempt clears the previous attempt's price.
- **`PLAN_CHANGED`** (line and order) sets `flags.action_required`. It is not terminal and not
  success. `line.plan_changed` marks that attempt `REJECTED` (the seller took no stock).
- **`flags.late`** is true only when B reports a missed-deadline reason, and never for a FLEXIBLE
  line. The tracker never compares dates with its own clock.
- Dedupe, `state_version` ordering, stale and out-of-order handling and dead letters are
  unchanged. Migration `0003_sourcing_terms` only adds nullable columns to `line_status`.
- **Flat copies (v0.2.1)**: the customer UI reads the terms at the line level, so each line
  also has `policy`, `timing_mode`, `preferred_by`, `hard_deadline`, `max_unit_price_cents` and
  `latest_acceptable_delivery_at` (same values as `approved_terms`), and
  `selected_seller.unit_price_cents` (same as `actual_reservation.unit_price_cents`). They are
  null for v1 lines and before the seller confirms. Response fields only; no migration.

Response examples: [examples/](examples/). Contract: `contracts/openapi/status-api.yaml` v0.2.1.
B's example events used by the tests: [tests/fixtures/sourcing/](tests/fixtures/sourcing/).

## Run tests (no Docker needed)
```bash
cd services/tracker
python3.12 -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python -m pytest -q
```
Tests use temporary SQLite files. To run them on PostgreSQL instead, set
`TRACKER_TEST_DATABASE_URL=postgresql+asyncpg://...`. **This drops the tracker tables, so use a
disposable database only.** Setting it also enables `test_postgres_concurrency.py`, which covers
row locks and unique-key races that SQLite cannot reproduce, and the PostgreSQL run of the
0003 upgrade-on-existing-data test in `test_migrations.py`. A throwaway PostgreSQL 16 works too:
```bash
docker run -d --rm --name tracker-pg16-test -p 127.0.0.1:55416:5432 \
  -e POSTGRES_PASSWORD=test -e POSTGRES_DB=tracker_test postgres:16
TRACKER_TEST_DATABASE_URL=postgresql+asyncpg://postgres:test@127.0.0.1:55416/tracker_test python -m pytest -q
docker rm -f tracker-pg16-test
``` Example using the compose Postgres
(dev port; your local `POSTGRES_HOST_PORT` may differ):
```bash
docker exec -i partstream-postgres-1 psql -U postgres -c "CREATE DATABASE tracker_test OWNER tracker"
TRACKER_TEST_DATABASE_URL=postgresql+asyncpg://tracker:local_only@localhost:5432/tracker_test python -m pytest -q
```

## Run
- In compose (from the repo root; see "Running PartStream" in the root README):
  `docker compose -f infra/docker-compose.yml -f infra/docker-compose.dev.yml --profile apps up -d --build tracker`
- Locally: `cp .env.example .env`, then `python -m app.run`. This applies migrations, serves on
  :8004 and starts the consumer.
- Consumer only: `python -m app.consumers.event_consumer`.
- `/health` is liveness. `/ready` checks the DB, the migration version and the consumer state.
- To rebuild the projection, start a fresh consumer group (e.g. `TRACKER_CONSUMER_GROUP=tracker-v2`)
  on an empty DB. Topics keep events forever, so a full replay is possible.
