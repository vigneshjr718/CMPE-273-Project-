# Tracker Status API examples (D-01)

Real `GET /status/orders/{order_id}` bodies produced by the tracker from synthetic events
(`tests/mock_events.py`). `tests/test_sourcing_v2.py` checks that each file still equals the
current output and validates it against `contracts/openapi/status-api.yaml` (v0.2.1). After an
intended change, regenerate them with:

```bash
cd services/tracker
TRACKER_WRITE_EXAMPLES=1 python -m pytest -q tests/test_sourcing_v2.py -k examples
```

Customers reach this body only through the order service's ownership gate
(`/api/status/orders/{order_id}`), never directly.

| File | Scenario | What to look at |
|---|---|---|
| [v1-legacy-fulfilled.json](v1-legacy-fulfilled.json) | Legacy v1 order, both lines delivered | `approved_terms: null`; `actual_reservation` has seller and ETA, `unit_price_cents: null` (v1 sellers reported no price); new flags false |
| [v2-reserved.json](v2-reserved.json) | Approved plan, both lines reserved | `approved_terms` (HARD urgent line, FLEXIBLE clips line with `hard_deadline: null`) next to `actual_reservation` (seller charged 11500 / 550 cents, below the approved maximums 12000 / 600) |
| [v2-plan-changed.json](v2-plan-changed.json) | Urgent line reserved; clips seller refused the approved price | Order `PLAN_CHANGED`, `flags.action_required: true`, `terminal: false`; clips line `PLAN_CHANGED` / `PRICE_CHANGED`, attempt `REJECTED`, no `selected_seller` or `actual_reservation`; urgent line keeps its real `RESERVED` state |

How a client should read a line:
- Show `approved_terms` as the customer's approved **estimate** until `actual_reservation` is
  non-null, then show the seller's actual price and ETA.
- Each line also repeats the approved terms flat (`policy`, `timing_mode`, `preferred_by`,
  `hard_deadline`, `max_unit_price_cents`, `latest_acceptable_delivery_at`), and
  `selected_seller.unit_price_cents` repeats `actual_reservation.unit_price_cents`. Same
  values; null for v1 lines and until the seller confirms. The customer UI reads these.
- `flags.action_required`: ask the customer to review the plan. It is not success and not final.
- `flags.late` is true only when B reported a missed hard deadline. A `FLEXIBLE` line is never
  late because its `preferred_by` passed; its `needed_by` is only the preferred date.
