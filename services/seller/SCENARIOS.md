# Seller seed scenarios (task C-02)

All parts are **sample data** for a collision-repair demo. Names are plausible, but
vehicle fitment is not verified and no OEM match is claimed. Nothing in the
application code knows which seller "should" win: the outcomes below follow from
the stored stock, prices and lead times plus the agreed policy rules
(PartStream_Final_Design_Agreement.md §5). Change a stored price or lead time and
the next comparison changes with no code edit.

## What is seeded

| Part IDs | What | Source |
|---|---|---|
| PART-0001 … PART-0040 | 40-part collision-repair catalog (bumpers, brackets, lighting, cooling, fasteners …). Each part is carried by 4 of the 5 sellers; stock and price come from the original reproducible generator (stock and prices are unchanged from earlier databases; only names and categories are new) | `CATALOG_METADATA` + `seller_rows()` in `seed/generate_seed.py` |
| PART-0041 … PART-0044 | Front-end repair story with explicit offers per seller (below) | `STORY_PARTS` |
| PART-0999 | Last-unit demo part: 1 unit at every seller | unchanged |

Lead time = each seller's `DELIVERY_HOURS` unless a part has its own stored
`lead_time_hours`. Every ETA is `now + lead time` rounded **up** to the next whole
UTC hour (`seller_eta()` in migration 003, used by quotes and reserves alike).

| Seller | Lead time | Price multiplier (generated parts) |
|---|---|---|
| seller-1 | 24 h | ×1.15 |
| seller-3 | 48 h | ×1.00 |
| seller-2 | 72 h | ×0.90 |
| seller-4 | 120 h | ×0.80 |
| seller-5 | 216 h | ×0.70 |

## The repair story: front-end collision

A body shop repairing a front-end collision needs the **bumper reinforcement bar
urgently** (the car cannot be reassembled without it), while the **retainer clips can
arrive later**. Offers as seeded (stock, unit price):

| Part | seller-1 (24 h) | seller-3 (48 h) | seller-2 (72 h) | seller-4 (120 h) | seller-5 (216 h) |
|---|---|---|---|---|---|
| PART-0041 Front bumper reinforcement bar | 4 @ $189.00 | 3 @ $149.00 | 2 @ $129.00 | 6 @ $94.00 | not carried |
| PART-0042 Front bumper energy absorber | **0** @ $99.00 | 2 @ $84.00 | 5 @ $72.00 | 3 @ $61.00 | 9 @ $48.00 |
| PART-0043 Bumper cover retainer clip kit (25 pcs) | 40 @ $18.50 | 60 @ $15.50 | 25 @ $14.00 | 15 @ $11.00 | 100 @ $8.50 |
| PART-0044 Front bumper mounting bracket, left | **0** @ $52.00 | **1** @ $49.00 | 3 @ $46.00 | 4 @ $39.00 | not carried |

### Expected policy outcomes (fresh seed)

"Deadline" = hard deadline 4 days (96 h) after comparing. Sort tuples are the
contract's: fastest `(ETA, line cost, seller)`, cheapest `(line cost, ETA, seller)`.

| Line | Fastest by deadline | Cheapest by deadline | Cheapest flexible | What it shows |
|---|---|---|---|---|
| PART-0041 × 1 | seller-1, $189.00, +1 day | seller-2, $129.00, +3 days | seller-4, $94.00, +5 days (after the deadline) | three policies, three different sellers |
| PART-0042 × 2 | seller-3, $168.00, +2 days | seller-2, $144.00, +3 days | seller-5, $96.00, +9 days | seller-1 excluded: out of stock |
| PART-0043 × 1 | seller-1, $18.50, +1 day | seller-2, $14.00, +3 days | seller-5, $8.50, +9 days | cheap line that can wait |
| PART-0044 × 2 | seller-2, $92.00, +3 days | seller-2, $92.00, +3 days | seller-4, $78.00, +5 days | seller-1 out of stock, seller-3 has only 1 (insufficient quantity), seller-5 does not carry it |
| PART-0044 × 2, deadline **2 days** | none: NO_OFFER_BEFORE_DEADLINE | none | seller-4 | incomplete hard plan, confirmation blocked (T04) |

**Worked list:** reinforcement bar × 1 (urgent, hard deadline 4 days) + retainer clips × 1:

| Plan | Lines | Parts subtotal | All parts by |
|---|---|---|---|
| Fastest by deadline | bar seller-1 $189.00 + clips seller-1 $18.50 | $207.50 | +1 day |
| Cheapest by deadline | bar seller-2 $129.00 + clips seller-2 $14.00 | $143.00 | +3 days |
| Cheapest flexible | bar seller-4 $94.00 + clips seller-5 $8.50 | $102.50 | +9 days |
| Custom: bar fastest, clips cheapest flexible | bar seller-1 $189.00 + clips seller-5 $8.50 | $197.50 | +9 days |

(The coordinator computes these; this table is what a correct implementation should
show on a fresh seed. "+N days" is approximate: ETAs round up to the hour.)

## Changing data changes the result (T13)

No code change, one admin call (team token; never through the public proxy):

```bash
# seller-1 cuts the reinforcement bar to $120.00
adm 1 POST /admin/inventory '{"part_id":"PART-0041","add_quantity":0,"unit_price_cents":12000}'
```

The next comparison picks seller-1 for **both** "fastest by deadline" and "cheapest by
deadline" ($120.00 < seller-2's $129.00). To change timing instead:

```bash
# seller-4 starts shipping the bar in 48 h -> it now meets a 4-day deadline
adm 4 POST /admin/inventory '{"part_id":"PART-0041","add_quantity":0,"lead_time_hours":48}'
# back to the seller default
adm 4 POST /admin/inventory '{"part_id":"PART-0041","add_quantity":0,"reset_lead_time":true}'
```

## Race and change scenarios for confirmation (T06, C-03)

| Scenario | How | Seller answer |
|---|---|---|
| Price rose after the customer approved | approve at $129.00, then `unit_price_cents: 13500` at seller-2, then confirm | `409 REJECTED PRICE_CHANGED`, zero stock taken |
| Price fell | approve at $129.00, price drops to $119.00 | `201 RESERVED`, reply `unit_price_cents: 11900` (actual) |
| ETA moved past approval | `lead_time_hours` raised past `latest_acceptable_delivery_at` | `409 REJECTED ETA_CHANGED` |
| Someone else took the stock | last unit reserved first by another order | `409 REJECTED INSUFFICIENT_STOCK` |
| Lost reply, then retry | `lost_reply` fault, retry with the same key and body | `200` replay of the original reservation, even if the price changed since |

## Live VM vs fresh seed

Stock on the deployed sellers changes as the team places demo orders, so check live
offers before a recording (read-only):

```bash
for n in 1 2 3 4 5; do echo -n "seller-$n: "; adm $n POST /quotes \
  '{"part_id":"PART-0041","quantity":1,"needed_by":"2026-12-31T00:00:00Z"}' \
  | grep -o '"available_quantity": [0-9]*\|"unit_price_cents": [0-9a-z]*' | tr '\n' ' '; echo; done
```

Deploying this version on an existing database is safe: the story parts are
inserted only if missing, the 40 existing parts only get new names and categories
(stock and prices untouched), and test parts created earlier (DEMO-*) stay out of
the catalog.

## Resetting a TEST database only

Never on the VM or any database with real orders. For a throwaway test database:

```sql
TRUNCATE idempotency_records, reservations, inventory;
```

then restart the seller (or run `python -m seed.generate_seed --apply`).
