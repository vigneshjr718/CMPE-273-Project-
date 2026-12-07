# Customer interface handoff

> Historical scope of UI PR #23. The later optional login, ownership and status
> proxy changes are in [Customer auth handoff](CUSTOMER_AUTH_HANDOFF.md). Wendy
> owns that follow-up; statements below about unassigned auth describe the original baseline.

Wendy's expanded frontend contribution, building on Vignesh's initial form and
Order Service. Prepared from main `a62257d` after integration #21 and docs #22.

## Scope and owners

- Wendy: public landing/catalog, search/category filters, multi-line cart with
  independent quantities/deadlines, confirmation and copyable tracking ID,
  readable per-line seller/delivery states, local recent IDs and technical details.
- Vignesh: A's validation, durable order acceptance, IDs, idempotency and outbox.
- Soumya: seller APIs/inventory and deterministic seed definitions.
- Alicia: Tracker/Status API, public proxy and shared deployment.
- Authentication: owner not assigned. No OAuth, email/SMS code, session validation
  or customer account is implemented by this frontend change.

The current anonymous order API is preserved. Browsing requires no sign-in.
The intended authenticated journey is browse -> build list -> authenticate at
checkout -> submit -> track. The authentication owner must implement that real
server-side boundary before it is described as working. No disabled social-login
buttons, pretend accounts or client-only security gates are used.

## Existing API integration

- Public `GET /` serves the page; `GET /assets/*` serves CSS, JavaScript and catalog.
  The existing Caddy fallback already routes these paths to A; no proxy change.
- `POST /api/orders` is unchanged, with `Idempotency-Key` and a `lines` array.
- `GET /api/status/orders/{id}` is unchanged and comes from D.
- HTTP requests include same-origin credentials so real server sessions can be
  connected later. This alone provides no authentication. Coordinate account/order
  ownership, session validation and any CSRF behavior with A/D before rollout.
- No B/C/D service code, runtime requirements, migrations or Compose files change.

## Catalog provenance and customer promises

`services/order/web/catalog.json` contains names and IDs generated from C's
`services/seller/seed/generate_seed.py`, seed base `20261124`: PART-0001..0040 and
PART-0999. Regenerate it from the repo root:

```bash
python3 services/order/tools/build_catalog.py
```

This is a browsing catalog, not a live inventory endpoint. It contains no stock,
price or ETA fields. The page says availability is checked after submission and
does not promise vehicle compatibility. A different seller seed/catalog requires
regeneration or a jointly agreed catalog API. Future live catalog work belongs
with C/A; do not expose seller admin endpoints through the public proxy.

## Reliability behavior

- Submission button is locked only while acceptance is in flight. Tracking runs
  separately, so a nonterminal order cannot block building another order.
- Uncertain POST responses retain the same key for the same payload, including
  across page reload and intervening cart edits when session storage is available.
  Storage-disabled browsers retain keys only during the page lifetime.
- Accepted submission clears that payload's pending key; an intentional new order
  can contain the same parts and gets a new operation key.
- The cart persists in browser local storage. Tracking IDs are recent on this
  browser, not an authenticated account history.
- A new lookup cancels the earlier polling operation. Late old responses cannot
  overwrite the current order. Requests have timeouts; polling pauses after 15 min.
- Temporary 404/503/network errors are visible and retry without inventing failure.
  Unknown manually entered IDs are not called accepted.
- RESERVED is distinct from DELIVERED/FULFILLED. Unknown/cancellation-pending
  outcomes remain visibly uncertain. Replacement is shown only from D's confirmed
  flags. Missing dates/assignments are shown as unconfirmed.
- Dates use local time zone labels. API-controlled text is escaped for HTML.

## Verification commands

```bash
node --test services/order/tests/test_customer_ui.cjs
cd services/order
python -m pytest -q
```

The Python suite covers existing A behavior, multi-line acceptance/replay, public
assets and catalog provenance using SQLite. The Node tests cover request keys,
validation, stale lookups, transient errors, terminal behavior and escaping.
Neither suite establishes cloud deployment or real seller fulfillment.

Optional DOM integration suite (tested with Node 24 and jsdom 31.0.1; no new
application/runtime dependency):

```bash
npm install --prefix /tmp/partstream-ui-dom --no-audit --no-fund jsdom@31.0.1
NODE_PATH=/tmp/partstream-ui-dom/node_modules node --test services/order/tests/test_customer_dom.cjs
```

Preparation results: 6 Python tests passed, 12 dependency-free Node tests passed,
and 5 DOM integration tests passed. DOM tests use controlled HTTP replies and
verify catalog/search/cart actions, multi-part payloads, second-order submission
while tracking, same-key retry, uncertain cancellation and escaped seller text.
The automated browser could not connect to the workspace preview server, so no
rendered browser or mobile screenshot verification is claimed. Visual rendering
and real A/B/C/D integration must be checked in Wendy's local browser.

## Wendy's isolated local rehearsal

After applying this change on a clean feature branch, use the existing `pstream`
function/project/override created during rehearsal. Rebuild/recreate A only:

```bash
pstream build order
pstream up -d --no-deps --force-recreate order
```

Reload http://localhost:8080 (a hard refresh if needed). Existing order IDs and
PostgreSQL/Kafka volumes remain. In particular, the earlier normal-path evidence
is order `ord-4e072a61-e95c-40d1-8119-208b6be2fb57`, PART-0002 quantity 1,
RESERVED at seller-1 with IN_TRANSIT observation. That was Wendy's earlier local
run against the original UI, not a test of this new interface or cloud delivery.

Rehearse the new interface explicitly:

1. Browse/search PART-0002 and another stocked part without sign-in.
2. Add both; edit quantities and separate future deadlines; remove/re-add a line.
3. Submit once. Confirm a tracking ID and readable per-line states.
4. While that order is nonterminal, add and submit another order; return using a
   recent ID and ensure the selected order stays on screen.
5. Check an existing ID, a temporary/unavailable status response and an unknown ID.
6. With C/D, run the agreed seller-fault and delivery scenarios. Do not label
   controlled frontend fixtures as real seller evidence.
7. After local success, Alicia deploys the merged revision and the team repeats
   the public journey, noting the exact deployed commit.

## Draft team update (not sent)

I’m taking over the customer-facing UI: public catalog/browsing, multi-part order
building, confirmation and readable tracking, building on Vignesh’s existing form
and APIs. I’ll update the README to reflect the expanded contribution while
preserving everyone’s existing credit. Someone else needs to own authentication:
either the chosen social provider or real email/phone code verification, including
the backend session and order-access integration. Please confirm who can own that
and the API/session contract so I can connect checkout. Browsing will stay public.
