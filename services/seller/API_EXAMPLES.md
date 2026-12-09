# Seller API examples (contract v0.3)

These are the payloads Wendy (coordinator) and Vignesh (order service) build
against. The full schema is in `contracts/openapi/seller-api.yaml`. Every seller is
internal-only: none of these routes go through the public proxy.

The values come from a fresh seed. Timestamps are illustrative, taken from a
comparison at `2026-12-08T23:12:41Z`.

## GET /catalog (Vignesh aggregates)

Each seller lists only the parts it carries, so the order service merges all five.
Fresh-seed reply from seller-1:

```http
GET /catalog?search=bumper&limit=2&offset=0
```
```json
{
  "items": [
    {"part_id": "PART-0002", "name": "Front bumper impact bar", "category": "Brackets & reinforcement",
     "description": "Front bumper impact bar. Sample collision-repair part for demonstration; vehicle fitment not verified."},
    {"part_id": "PART-0003", "name": "Front grille", "category": "Bumpers & grilles",
     "description": "Front grille. Sample collision-repair part for demonstration; vehicle fitment not verified."}
  ],
  "limit": 2, "offset": 0, "has_more": true
}
```
- Only listed parts appear. Stock and price are never in the catalog.
- Results are sorted by `part_id`. `search` is a case-insensitive substring match on ID, name, description or category, and `%` and `_` are matched literally. `category` is a case-insensitive exact match.
- Bounds: `limit` 1–100 (default 20), `offset` 0–100000, `search` ≤ 100 chars, `category` ≤ 60 chars. Anything outside these gets `422 VALIDATION_ERROR`.
- If a seller is down you get `503` (or a timeout). Mark the aggregated page `incomplete: true`. A fault rule with `endpoint: "catalog"` reproduces this.

(seller-1 has 12 parts matching "bumper", 13 across all sellers. The category "Bumpers & grilles" counts as a match.)

## POST /quotes (Wendy, comparison and validation)

Request (unchanged from v0.2; `needed_by` is required but never used to reject):
```json
{"part_id": "PART-0041", "quantity": 1, "needed_by": "2026-12-12T23:12:41Z"}
```
Reply from seller-3, `200`:
```json
{"seller_id": "seller-3", "part_id": "PART-0041", "available_quantity": 3,
 "estimated_delivery_at": "2026-12-11T00:00:00Z",
 "unit_price_cents": 14900, "currency": "USD", "quoted_at": "2026-12-08T23:12:41.507Z"}
```
Reply from seller-5 (does not carry PART-0041), `200`:
```json
{"seller_id": "seller-5", "part_id": "PART-0041", "available_quantity": 0,
 "estimated_delivery_at": "2026-12-18T00:00:00Z",
 "unit_price_cents": null, "currency": "USD", "quoted_at": "2026-12-08T23:12:41.511Z"}
```
- The ETA is `quoted_at + lead time`, rounded **up** to the next whole UTC hour (here 23:12 + 48 h gives 00:00 on Dec 11). A reserve a few seconds later computes the same ETA. Only crossing an hour boundary changes it, and that is a real change.
- `available_quantity` is the current stock, not capped at `quantity`. The coordinator decides eligibility.
- With `QUOTE_PRICE_FIELDS=false`, the last three fields are omitted (pre-sprint shape).

## POST /reservations with approved terms (Wendy, confirmation execution)

```http
POST /reservations
Idempotency-Key: op-7f3c...        (the persisted operation key; same on every retry)
```
```json
{"operation_key": "op-7f3c...", "order_id": "ord-123", "line_id": "line-1",
 "part_id": "PART-0041", "quantity": 1,
 "needed_by": "2026-12-12T23:12:41Z",
 "max_unit_price_cents": 14900, "currency": "USD",
 "latest_acceptable_delivery_at": "2026-12-11T00:00:00Z"}
```
`needed_by` is the hard deadline. Send `null` for a flexible line.

**`201` RESERVED.** `unit_price_cents` is the actual reserved price, which may be lower than approved:
```json
{"status": "RESERVED", "operation_key": "op-7f3c...", "reservation_id": "res-...",
 "seller_id": "seller-3", "part_id": "PART-0041", "quantity": 1,
 "estimated_delivery_at": "2026-12-11T00:00:00Z", "reason": null,
 "unit_price_cents": 14900, "currency": "USD"}
```
**`409` REJECTED.** This is definitive for this key, and no stock was taken:
```json
{"status": "REJECTED", "operation_key": "op-7f3c...", "reservation_id": null,
 "seller_id": "seller-3", "part_id": "PART-0041", "quantity": 1,
 "estimated_delivery_at": null, "reason": "PRICE_CHANGED"}
```

| `reason` | When (checked inside the same DB transaction that takes the stock) |
|---|---|
| `PART_NOT_FOUND` | Seller does not carry the part |
| `INSUFFICIENT_STOCK` | `available < quantity`. This is reported first if several conditions fail |
| `PRICE_CHANGED` | Current unit price > `max_unit_price_cents`, or a currency mismatch |
| `ETA_CHANGED` | Freshly computed ETA > `latest_acceptable_delivery_at` |

Retry behaviour:
- Same key with the same body returns the **recorded** outcome (`200` for a replayed RESERVED, or the same `409`), even if price or stock changed since.
- Same key with a different body (including different terms) returns a `409` error envelope with `code: IDEMPOTENCY_KEY_REUSED`.
- Partial terms (one or two of the three fields), a non-USD currency, or a non-positive max price get `422`.

Timeout or 5xx: `GET /reservations/by-key/{operation_key}` returns the same reply (with `unit_price_cents`/`currency` for approved-terms reservations), or `404 KEY_NOT_FOUND`. Retry with the same key, or fence with `POST /reservation-operations/{key}/cancel`. Both are unchanged from v0.2.

## Legacy reserve (v1 orders, unchanged)

The same body without the three term fields gives the v0.2 reply, with no `unit_price_cents`/`currency` keys. The request fingerprint is byte-identical to before the upgrade, so keys created before deployment still replay.

## Admin: change offer data (team token, internal only)

```json
POST /admin/inventory   X-Admin-Token: ...
{"part_id": "PART-0041", "add_quantity": 0, "unit_price_cents": 12000}
{"part_id": "PART-0041", "add_quantity": 0, "lead_time_hours": 48}
{"part_id": "PART-0041", "add_quantity": 0, "reset_lead_time": true}
```
The reply is the updated inventory row (`name`, `category`, `listed`, stock columns, `unit_price_cents`, `currency`, `lead_time_hours`). The next quote reflects the change. See `SCENARIOS.md` for the comparison it produces.
