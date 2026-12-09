# Seller sprint handoff: Soumya, Package C (C-01 … C-03)

This branch implements the seller part of `PartStream_Final_Design_Agreement.md`
§4 and §8, and of `PartStream_Improvement_Sprint_Work_Plan.md` §6. All changes
are under `services/seller/`, plus the seller contract and the seller benchmark.
No coordinator, order-service, tracker or UI code was touched.

## What consumers need to know

| Who | What changes for you | Read |
|---|---|---|
| Wendy (coordinator) | Quotes add `unit_price_cents` (null if not carried), `currency`, `quoted_at`. Your quote parser must accept them (`extra="forbid"` today). Reserves accept `max_unit_price_cents`, `currency`, `latest_acceptable_delivery_at` (all or none). New rejection reasons `PRICE_CHANGED`, `ETA_CHANGED`. RESERVED replies, replays and lookups for approved operations add `unit_price_cents` + `currency`. Legacy requests and replies are unchanged | `services/seller/API_EXAMPLES.md`, `contracts/openapi/seller-api.yaml` v0.3 |
| Vignesh (order service) | `GET /catalog?search&category&limit&offset` on every seller. Each seller lists the parts it carries, so merge and dedupe by `part_id`. Seller down = 503/timeout, which means `incomplete: true` | `API_EXAMPLES.md` §catalog |
| Alicia (deploy) | Migration 003 runs automatically at seller startup (additive, keeps stock and reservations). New env `QUOTE_PRICE_FIELDS` (already in `config/seller-N.env`, default `true`). Rollout order: see the conflict below | `services/seller/README.md` §Customer sourcing release |
| Everyone (demo/T02/T13) | Repair story PART-0041 … 0044 with expected outcomes per policy. The price/lead-time change procedure is documented there | `services/seller/SCENARIOS.md` |

## Contract conflicts / notes to post (agreement §9)

1. **Route `POST /quotes`, fields `unit_price_cents`/`currency`/`quoted_at` vs. rollout order §7.**
   §7 deploys the seller first, but B's current `Quote` model uses `extra="forbid"`.
   A seller deployed alone would make every quote fail parsing, and every order
   would see "no eligible seller".
   *Proposed fix (implemented):* the seller setting `QUOTE_PRICE_FIELDS`. The default
   is `true`. Alicia sets it to `false` on the VM if the sellers go live before
   Wendy's parser. Wendy's parser update and `true` then ship together. Reserve,
   lookup and cancel are safe in any order, because their new reply fields appear
   only when a request sends approved terms.
2. **Fixture size §8 ("20–40 parts").** The catalog is 40 existing IDs (kept,
   with revised collision-repair names and categories; stock and prices unchanged)
   plus 4 new story IDs PART-0041 … 0044, plus PART-0999 for the last-unit demo.
   The story uses new IDs so it can be inserted into live DBs without overwriting
   stock or reservations. *Proposed:* accept 44 listed parts. Alternatively, mark 4
   generated parts unlisted (`listed=false`, one admin call each) if the limit is strict.
3. **Currency mismatch reason.** The agreement lists no `CURRENCY_CHANGED`. A
   currency mismatch is reported as `PRICE_CHANGED`, because the approved price no
   longer holds. Only USD is accepted (anything else gets 422 at the API).
4. **Rejection precedence** when several conditions fail: `PART_NOT_FOUND` →
   `INSUFFICIENT_STOCK` → `PRICE_CHANGED` → `ETA_CHANGED`. This makes the reason
   deterministic. Tell me if the coordinator wants a different order.
5. **Work plan C-01 "expiry timestamps / offer-version reference".** Not
   implemented. The final agreement (§4) says no binding quote token this release.
   `quoted_at` is the issue time, and the conditional reserve protects the race.

## How it works (report handoff)

- **Storage.** Catalog metadata (`name`, `description`, `category`, `listed`), the
  offer data (`unit_price_cents`, `currency`, optional per-part `lead_time_hours`) and
  stock live in each seller's own `inventory` table. Each reservation stores the
  actual price and currency, and the approved terms
  (`max_unit_price_cents`, `latest_acceptable_delivery_at`).
- **ETA.** `seller_eta(t, lead)` = `t + lead`, rounded up to the next whole UTC hour.
  Lead time = the part's `lead_time_hours`, else the seller's `DELIVERY_HOURS`
  (24/72/48/120/216 h). Quotes and reserves call the same SQL function, so seconds
  of elapsed time do not change the ETA, but crossing an hour boundary does.
- **Atomic terms.** `seller_reserve()` (PL/pgSQL, one transaction) first claims or
  replays the operation key. It then runs ONE conditional `UPDATE inventory … WHERE
  available >= qty AND price <= max AND currency = approved AND seller_eta(now(), lead)
  <= latest RETURNING …`. The row lock serialises concurrent reserves and admin
  price changes. A waiting reserve re-evaluates the condition against the committed
  row (READ COMMITTED), so there is no check-then-write gap. If nothing was updated,
  the reason is diagnosed and stored as a definitive REJECTED with zero stock
  taken. A CHECK constraint (`unit_price_cents <= max_unit_price_cents`) also makes
  overcharging impossible at the schema level.
- **Idempotency.** An existing key always replays its recorded outcome, even
  after price or stock changes. The fingerprint includes the terms only when they
  are present, so pre-upgrade keys hash identically and still replay.

## Verification (actual outputs, local container: PG 16.15, 2 vCPU)

| Command | Result |
|---|---|
| `pytest tests/test_unit.py` | 30 passed, 3 skipped (the DB tests are skipped without `TEST_DATABASE_URL`) |
| `tests/sql/run_db_race_tests.sh` | **ALL PASSED, 47 checks.** New sections 9–17: delivery window (3), approved terms (3), PRICE_CHANGED and replay (5), ETA_CHANGED (2), reasons and precedence (4), replay after a price rise and key reuse (2), concurrent price raise while a reserve waits on the row lock (2), 40 parallel conditional reserves for 1 unit: exactly 1 RESERVED, 39 INSUFFICIENT_STOCK (4), delivery delay still allowed (1), plus the invariants |
| SQL harness (exact service SQL strings run through psql, incl. the v2 → 003 upgrade on a DB with live stock and a reservation) | 25/25. Stock unchanged after upgrade, the old key replays |
| Seed regression vs. the pre-sprint generator, all 5 sellers | 0 stock/price differences for PART-0001 … 0040 and PART-0999 |
| `benchmarks/inventory/db/run_pgbench.sh` | `benchmarks/results/inventory_pgbench_20261208T234845Z.json`: reserve_uniform 2969/5120/5747 tx/s, reserve_approved 2283/4273/4429 tx/s at 1/8/32 clients, 0 failures, 0 invariant violations |
| `pytest` with `TEST_DATABASE_URL` (FastAPI + Postgres) | **Not run yet.** The container lacks FastAPI/SQLAlchemy. Run it in CI or a throwaway container before merging (command in the seller README) |

## Files

New: `app/api/catalog.py`, `migrations/003_catalog_prices_conditional_reserve.sql`,
`SCENARIOS.md`, `API_EXAMPLES.md`, `benchmarks/inventory/db/reserve_approved.sql`,
the benchmark result JSON, this file.
Changed: `app/{main,config,models,schemas,faults}.py`,
`app/api/{quotes,reservations,admin_faults}.py`,
`app/services/{inventory,idempotency}.py`, `seed/generate_seed.py`,
`config/seller-{1..5}.env`, `.env.example`, `README.md`,
`tests/{test_api,test_unit,b_contract}.py`, `tests/sql/run_db_race_tests.sh`,
`benchmarks/inventory/db/run_pgbench.sh`, `contracts/openapi/seller-api.yaml`.

## Limitations

- 44 listed parts instead of ≤ 40 (note 2).
- Fitment is sample data and unverified, and every description says so.
- No binding quote token or quote expiry (agreement §4).
- The DB/API pytest suite still has to run in a Python environment with the service
  dependencies. All DB logic is verified with psql above.
- Live VM stock differs from a fresh seed after demo orders. `SCENARIOS.md` has
  the read-only check to run before recording. PART-0002 stock is untouched (Wendy's demo).
