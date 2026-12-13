# Wendy’s customer sourcing implementation

Owner: Wendy — W-01, W-02, W-03. Baseline: `679af99` (seller sourcing PR #31).
Branch: `feature/customer-sourcing`. Per-part customization is P0; history and
additional cancellation/replacement evidence retain their P1 priority.

This implements Wendy’s boundaries against the attached final design agreement.
It does not implement Vignesh’s order backend, Alicia’s tracker/proxy/deployment,
or Soumya’s seller database. Local verification is recorded in
[evidence/RESULTS.md](evidence/RESULTS.md).

## Implemented behavior and files

| Task | Behavior | Files |
|---|---|---|
| W-01 | Public API catalog, server search/category/pagination, loading/empty/outage/partial states | `../order/web/app.js`, `index.html` |
| W-01 | Sign-in before adding; retain selected part across Google return; account-scoped carts, confirmation recovery and tracking cleanup | `../order/web/auth.js`, `app.js`, `model.js` |
| W-01 | Explicit comparison, three plans, P0 custom line policies, quantity-aware USD subtotals, expiry/change handling, separate idempotent confirmation | `../order/web/app.js`, `model.js`, `index.html`, `styles.css` |
| W-02 | Internal compare/validate, bounded seller reads, deterministic policies, accurate exclusions, incomplete-plan protection | `app/sourcing.py`, `app/api/sourcing.py`, `app/main.py`, `app/config.py` |
| W-03 | v1/v2 intake, immutable approved terms, chosen-seller execution, actual reserved price, durable request replay | `app/schemas.py`, `app/consumers/order_created.py`, `app/clients/reservations.py`, `app/models.py`, `app/saga/orchestrator.py` |
| W-03 | Same-key UNKNOWN reconciliation; PLAN_CHANGED instead of fallback; hard-only lateness; v2 automatic replacement disabled | `app/saga/reconciliation.py`, `states.py`, `replacement.py`, `app/pollers/delivery_poller.py` |
| W-03 | Additive migration/readiness and approved request evidence | `migrations/versions/0006_approved_requests.py`, `app/db.py` |
| Verification | Recovery/ranking/HTTP/wire/migration tests and legacy benchmark normalization | `tests/test_sourcing.py`, `test_approved_workflow.py`, `test_seller_sourcing_contract.py`, `test_migrations.py`, `test_tracker_compatibility.py`, `app/tools/benchmark_intake.py` |
| Verification | Customer DOM/model/browser tests, metadata-only fixture, pinned test dependencies | `../order/tests/` changed UI tests, `ui_fixture.js`, `fixtures/catalog.json`, `browser_sourcing.js`, `package.json`, `package-lock.json` |

No browser ranking algorithm exists. Changing custom policies invalidates the old
custom candidate; “Update custom comparison” requests fresh options from the API.
The returned custom option is a fourth candidate. Editing the cart invalidates
all previous plans. Missing hard dates disable hard policies; flexibility never
invents a distant deadline.

An uncertain confirmation locks its current intent and stores the same plan/body
and idempotency key in account-scoped session storage. Reload can retry that intent,
even after expiry, because the order gateway must resolve prior idempotency before
checking TTL. A definitive plan error releases the attempt for fresh comparison.
A different signed-in account never sees or reuses that intent.

The old `web/catalog.json` remains a historical asset; production UI never fetches
it. UI test metadata was captured from the current seller seed. Auth-disabled
mode allows browsing but does not permit customer list creation/confirmation.
There is no direct legacy submission fallback in the new UI.

## Internal API handoff to Vignesh

Run the existing HTTP process with `uvicorn app.main:app --host 0.0.0.0 --port 8000`
inside this service after configuring the normal environment. These routes must
remain internal. Customer sessions, CSRF, rate limits, snapshot TTL/ownership and
confirmation idempotency belong in the order gateway.

- `POST /sourcing/compare`: body is `lines` with unique `client_line_id`, `part_id`,
  integer `quantity`, UTC `preferred_by`, nullable `hard_deadline`. Optional
  `line_policies` specifies every line ID exactly once. Returns
  `comparison_incomplete`, three `options` (four with customization), and
  `exclusions` keyed by line ID. Each exclusion has `seller_id`, `code`, and an
  optional `policy` for hard-policy exclusions.
- `POST /sourcing/validate`: body is the **stored option itself**, not an envelope
  or browser terms. Returns that option with the validated earlier/cheaper selected
  offers and recomputed parts subtotal/all-parts ETA. It never reranks or reserves.
- Complete options include `currency: USD`, `parts_subtotal_cents`, `all_parts_eta`
  and per-line `policy`, original timing fields, selected `seller_id`,
  `unit_price_cents`, `currency`, `estimated_delivery_at`. Flexible candidate lines
  have `hard_deadline: null`. Incomplete baskets have null subtotal/ETA and line
  reasons; missing offers have null seller/price/ETA.
- `409 PLAN_CHANGED`: known price/stock/ETA/identity deterioration;
  `409 PLAN_INCOMPLETE`: selected option cannot fill all lines;
  `503 SELLER_UNAVAILABLE`: cannot establish the selected seller’s current state;
  `422 INVALID_REQUEST` / `INVALID_DATE`; `413 REQUEST_TOO_LARGE`.
  Error responses contain `code` and `message` without dependency traces.

Runnable request/response examples and the generated OpenAPI are in
[examples/sourcing/](examples/sourcing/). They use a controlled, frozen 2030 clock;
replace dates with future dates for live comparisons. The examples are fixtures,
not seeded production seller outcomes. Real choices always use configured sellers.

| Validated option field | v2 order line field |
|---|---|
| `client_line_id` | Stable `line_id` (preserve mapping or assign consistently) |
| `part_id`, `quantity`, `policy`, `preferred_by` | Same names |
| `policy == cheapest_flexible` | `timing_mode: FLEXIBLE`; otherwise `HARD` |
| `hard_deadline` | Hard value for HARD; null for FLEXIBLE |
| HARD deadline / FLEXIBLE preferred date | Legacy `needed_by` |
| `seller_id` | `approved_seller_id` |
| `unit_price_cents` | `max_unit_price_cents` |
| `currency` | `currency: USD` |
| `estimated_delivery_at` | `latest_acceptable_delivery_at` |

Order backend must store the comparison snapshot itself with owner/TTL, block
confirmation when `comparison_incomplete`, call validate with its stored complete
option, and atomically persist approved terms/order/outbox. The browser sends only
`{plan_id, option_id}` to `POST /api/orders`, with CSRF and Idempotency-Key.
No order or reservation is created by compare/validate.

## Seller and tracker handoffs

B accepts legacy quotes and new price-bearing quotes. New comparisons exclude
missing/invalid prices, unsupported currency, invalid identity/time/ETA, or
insufficient quantity. Basic failures and hard-deadline exclusions remain visible.
A seller outage produces provisional options; it never establishes a global best.

Conditional reservation sends the saved approved maximum price/USD/latest ETA,
and the hard deadline or null for a flexible line. The actual C request/reply
models are exercised by `test_seller_sourcing_contract.py`; atomic PostgreSQL
checks themselves remain C-owned. Successful v2 replies must prove actual price,
identity and ETA within approved terms; a malformed success stays UNKNOWN.

Alicia: v2 orders produce workflow envelopes with `schema_version: 2` and the
existing order/state-version/event-id fields. v1 orders continue producing v1.
`workflow.accepted.payload.lines` carries approved terms; later line events carry
the same terms, plus actual reservation fields when known. New event:

| Event / field | Meaning |
|---|---|
| `line.plan_changed`, line status `PLAN_CHANGED` | Definitive no-effect rejection or approved seller configuration removed; review required |
| Order status `PLAN_CHANGED` | At least one changed line, while other line states/reservations remain real |
| `reason` | Seller `PRICE_CHANGED`, `ETA_CHANGED`, `INSUFFICIENT_STOCK`, `PART_NOT_FOUND`, or B reason such as `APPROVED_OFFER_REJECTED`, `APPROVED_SELLER_UNAVAILABLE`, `DEADLINE_EXPIRED` |
| `max_unit_price_cents`, `latest_acceptable_delivery_at` | Approved ceilings; never present as actual reserved facts |
| `unit_price_cents`, `seller_id`, `estimated_delivery_at` | Actual successful reserve/delivery evidence when present |
| `UNKNOWN` → `RECONCILING` | Original write may have committed; keep original key/seller/body |
| Hard delivery late/overdue | Existing reconciliation-required reason, preserving the real reservation; no v2 automatic cancellation/replacement |
| FLEXIBLE | No hard deadline; preferred date alone never marks it late |

The shared workflow schema now supports versions 1 and 2, including line.plan_changed
and PLAN_CHANGED. The outbox encoder publishes the saved version unchanged and
rejects unsupported versions. The merged tracker reads both creation-event versions.
Legacy B-to-D projection tests and approved-v2 outbox/contract tests have different
scopes; neither alone establishes every public failure/recovery scenario.

## Migration, configuration and rollout

Normal coordinator migration: `python -m alembic upgrade head` from this directory.
Revision `0006_approved_requests` adds `attempt_requests` keyed by existing attempt
ID and does not rewrite workflows, stock, keys or outbox. Approved line terms stay
in the existing durable `workflows.payload`; no invented legacy approvals.
Each new attempt saves its exact request body in the same transaction as its key,
before seller IO. Pre-migration legacy attempts retain their legacy replay path.
Request evidence follows deliberate deletion of its owning attempt so existing
scoped synthetic-demo cleanup remains valid. A downgrade refuses to discard
populated request evidence. Keep the normal
backup and assess v2/event compatibility before rollback; code-only rollback is
not established as safe.

Existing seller URL/timeout/concurrency settings remain in use. New settings:

| Setting | Default | Purpose |
|---|---|---|
| `COORDINATOR_SOURCING_REQUEST_TIMEOUT_SECONDS` | 10 | Includes waiting for shared seller concurrency, so large/slow fanout is bounded |
| `COORDINATOR_SOURCING_MAX_REQUEST_BYTES` | 65536 | Bound internal sourcing bodies before JSON parsing |

Seller URL configuration is validated and bounded to 1–20 sellers. Customer lists
are 1–20 lines with quantity 1–10,000; legacy v1 events remain readable up to 100
lines. New sourcing/approved timestamps normalize to UTC; browser display is local time.
Legacy retry payloads preserve original timezone strings because seller operation
fingerprints include them.

Deploy C schema/conditional reserve → migrated B HTTP/intake/workers/outbox →
upgraded D → A gateways/schema and UI. Keep auth/CSRF settings and internal-only
seller/coordinator routes. This readers-before-writers rule still applies to future
upgrades; the sourcing rollout itself is complete. Coordinate VM redeploys and
fault tests with Alicia to avoid disrupting demo recordings.

## Integration status and remaining scope

The gateway, owned plan snapshots, tracker v2 and public proxy routes are merged.
Alicia reported that the integrated rehearsal passed default comparison (three
plans), customization (four plans), approved-seller reservation, same-key confirmation,
comparison without reservations, internal-route 404 responses and no stuck outbox
rows. Her subsequent public checks passed Google sign-in, comparison, confirmation,
tracking to RESERVED and cross-account access denial (404).

Order history and changed-plan re-approval remain deferred. Additional P1
cancellation evidence is not a release prerequisite. Legacy v1 cancellation/fencing
and replacement remain supported; approved v2 lines preserve original sellers,
keys and request bodies during uncertain-outcome recovery instead of substituting.
Use a hard deadline on every line when demonstrating complete by-deadline plans.

The above public results are team-reported functional observations, not measured
cloud throughput or a public fault-injection result. Keep historical PostgreSQL/Kafka
and controlled-seller evidence tied to its recorded revisions and environment.

## Report-ready explanation

Wendy implemented a customer-directed sourcing flow for multi-part repairs. The
coordinator filters current supplier offers by quantity, valid USD price and
optional hard deadline, then applies deterministic speed/cost/seller-ID tie rules.
A custom basket applies the same policy independently per line. Comparisons hold
no stock. Confirmation rechecks selected offers, while conditional seller writes
protect the later stock/price/ETA race. Durable approved terms and saved request
identities prevent a restart or lost response from silently selecting another
supplier. Definitive changes require review and preserve any other reservations;
uncertain writes reconcile the original operation. Dates remain estimates and
parts subtotal excludes shipping/taxes. This is rules-based comparison, with
simulated supplier data and no verified fitment, AI model or shipping guarantee.
