# Wendy’s local implementation evidence

Verified implementation commit: `5d9978707bd3ffd9cc7ee41856e885283d10a9ff`.
Baseline: `679af99fb80b26cf203fc079937bd97e022d315f`.
Branch: `feature/customer-sourcing`. Changes are committed locally;
no remote push, shared deployment or public fault test was performed.

W-01, W-02 and W-03 are implemented within Wendy’s coordinator and UI boundaries.
Per-part customization is P0. P1 history is deferred because its public API is
absent in this baseline. Full deployment readiness depends on the other owners’
gateways/snapshots, v2 tracking and routing. See [SOURCING.md](../SOURCING.md) for
all changed-file groups, migrations, API/event mappings, configuration and the
report-ready technical explanation.

## PostgreSQL follow-up

The coordinator full suite now passes with PostgreSQL opt-in enabled:
**325 passed, 2 skipped** on an isolated PostgreSQL **16.16** server, migrated
through `0006_approved_requests`. Only the two real-Kafka tests remain skipped.
This supersedes the PostgreSQL skips in the original run below.

Added hard/flexible v2 checks prove approved terms and the exact saved reservation
body/key survive a fresh coordinator and a lost-reply replay against PostgreSQL.
Existing advisory locking, concurrent intake, scheduler and outbox recovery checks
also pass. Seller/broker responses remain controlled fixtures; no public deployment
or real seller-stock race is claimed. The local database was shut down afterward.

Reproduction, from `services/coordinator`, with a dedicated migrated PostgreSQL
16 test database configured through `COORDINATOR_DATABASE_URL`:

```bash
COORDINATOR_POSTGRES_TESTS=1 COORDINATOR_TRACKER_SOURCE=../tracker python -m pytest -q -rs --junitxml=evidence/postgres-tests.xml
```

Evidence: [text](postgres-tests.txt), [JUnit](postgres-tests.xml).
No application behavior or deployment configuration changed in this follow-up.

## Original commands and actual outcomes

Python 3.12; Node 24.22.3; separate Python environments installed from each
component’s own `requirements-dev.txt`. UI dependencies come from its committed
npm lockfile (jsdom 31.0.1, Playwright 1.62.1). No live seller/PostgreSQL/Kafka
stack or real Google provider session was used.

| Check | Actual outcome | Evidence |
|---|---|---|
| Coordinator full suite, with actual legacy D projection | 309 passed; 16 opt-in PostgreSQL cases skipped | [text](coordinator-tests.txt), [JUnit](coordinator-tests.xml) |
| Order service Python suite, pinned A dependencies | 49 passed | [text](order-tests.txt), [JUnit](order-tests.xml) |
| Customer UI model/DOM tests | 32 passed | [text](ui-tests.txt) |
| Desktop/mobile Chromium fixture | Passed; no page errors, no 390 px horizontal overflow; 2 comparisons, 1 confirmation, 1 logical order | [result](browser-check.txt) |
| Migration checks | SQLite upgrade/data preservation/downgrade guard/scoped FK cleanup passed; PostgreSQL upgrade SQL compiles | Coordinator JUnit |
| Actual C wire models | Price-bearing quote, conditional flexible request, reserve and lookup replies parsed; legacy timezone replay string preserved | `test_seller_sourcing_contract.py` in coordinator JUnit |
| Syntax, examples and diff | JS syntax checks, Python compile, JSON request/option/v2 event parsing, `git diff --check` passed | Local command results |

Coordinator command (from `services/coordinator`):

```bash
COORDINATOR_TRACKER_SOURCE=/workspace/scratch/46107682b5af/partstream/services/tracker /tmp/partstream-venv/bin/python -m pytest -q -rs --junitxml=evidence/coordinator-tests.xml
```

For another checkout, set `COORDINATOR_TRACKER_SOURCE=../tracker` and use that
service’s installed Python environment. The 16 skips are explicitly listed in
the text log: 15 opt-in PostgreSQL reservation/workflow checks and 1 PostgreSQL
benchmark. Their existence is preserved; no new PostgreSQL/Kafka result is claimed.

Order command (from `services/order`):

```bash
env -u ALL_PROXY -u HTTPS_PROXY -u HTTP_PROXY -u all_proxy -u https_proxy -u http_proxy /tmp/partstream-order-venv/bin/python -m pytest -q --junitxml=../coordinator/evidence/order-tests.xml
```

The fresh A environment initially encountered the host’s SOCKS proxy setting,
which needs the optional socksio package. The successful run above unsets proxy
variables for controlled local tests; no A backend code or requirements changed.

UI commands (from repository root):

```bash
npm ci --prefix services/order/tests
npm test --prefix services/order/tests
PARTSTREAM_CHROMIUM_EXECUTABLE=/tmp/chromium npm run test:browser --prefix services/order/tests
```

The host browser wrapper had no binary, and the Playwright CDN download returned
403. The successful browser run used the executable unpacked from the temporary
`@sparticuz/chromium@158.0.1` npm package. This is a verification-only fallback,
not an application dependency. For normal reproduction, install Playwright’s
Chromium in `services/order/tests` with `npx playwright install chromium`, then
run `npm run test:browser`; the executable override is optional.

## Acceptance coverage and limits

| Contract checks | Local outcome | Still requires integration |
|---|---|---|
| T01/T11 browse, login return, account cleanup | Browser/DOM sign-in gating, selected-part return, CSRF use and account-scoped private state pass | Real public catalog, Google login, cross-device/new gateway ownership |
| T02/T03/T04/T05 selection, quantities, hard misses, custom | Different policies, deterministic ties, correct custom subtotal/latest ETA, invalid offer/stock exclusions and blocked incomplete plans pass | Seeded sellers through the public gateways |
| T06 review changed terms | Validate accepts cheaper/earlier terms; changed price/stock/ETA requires review; UI expiry/change handling passes | C’s live atomic database race plus A transaction |
| T07 retry idempotency | UI lost-response/reload retries preserve body/key and fixture recovers one order; existing A tests pass | New snapshot gateway’s real idempotency/TTL/concurrent confirmation |
| T08/T09 uncertainty and slow sellers | UNKNOWN→reconciliation uses same seller/key/persisted body after restart; queued fanout is bounded and provisional | Live seller lost reply and Kafka/PostgreSQL recovery |
| T10 hard/flexible behavior | Preferred date alone never marks flexible lines late; no v2 automatic cancellation/substitution; legacy safety regressions pass | Deployed late/fencing scenario |
| T12 old/new events | Legacy events project into actual D; approved v2 terms survive B restart; later v2 events retain actual reserved price | Alicia’s v2 decoder/read model/schema upgrade and replay |
| T13 data changes | Controlled supplier price update changes next computed winner with no ranking/UI change | Actual seller DB update |
| T14 public acceptance | Not performed | Alicia’s merged/deployed build, routing, migrations, backup and clean README run |

The two screenshots are explicitly labeled **LOCAL CONTRACT FIXTURE**. They show
the current UI with controlled API responses and metadata captured from C’s seed;
they are not evidence of deployed suppliers or live stock:

- [customer-sourcing-desktop.png](customer-sourcing-desktop.png)
- [customer-sourcing-mobile.png](customer-sourcing-mobile.png)

Examples in [examples/sourcing](../examples/sourcing/) include comparison,
validation, an approved v2 order, and actual serialized B workflow events for an
order whose second line changes while the first stays reserved. They use a frozen
2030 example clock and are not production data.
