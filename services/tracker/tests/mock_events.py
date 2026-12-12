"""Synthetic event builders for tracker tests.

Every event they produce must validate against the published schemas
(tests/test_contract_fixtures.py enforces it):
  * order.created: contracts/events/order.created.schema.json (B's current intake shape:
    order_id only inside payload, no top-level order_id or state_version).
  * workflow events: contracts/events/workflow.events.schema.json and the event catalog in
    contracts/status-values.md.
Readable attempt labels ("att-old") are mapped to deterministic UUIDs, as B uses UUIDs.
The only deliberate exception is order_created(top_level_order_id=True), which tests the
tracker's tolerance of A's proposed envelope.
"""
import json
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid4, uuid5

ORDER_TOPIC = "order.created"
WORKFLOW_TOPIC = "workflow.events"
T0 = datetime(2026, 11, 23, 17, 0, tzinfo=timezone.utc)

DEFAULT_LINES = [
    {"line_id": "line-1", "part_id": "BMP-FR-2019CIV", "quantity": 1,
     "needed_by": "2026-11-25T17:00:00Z"},
    {"line_id": "line-2", "part_id": "HDL-LH-2019CIV", "quantity": 2,
     "needed_by": "2026-11-26T17:00:00Z"},
]


def attempt_uuid(label: str | None) -> str | None:
    """Stable UUID for a readable test label (B's attempt IDs are UUIDs)."""
    return None if label is None else str(uuid5(NAMESPACE_URL, f"partstream-test-attempt/{label}"))


def encode(envelope: dict) -> bytes:
    return json.dumps(envelope).encode("utf-8")


# order.created v2 (final design agreement section 6): every v1 field plus approved terms.
# Shape copied from B's services/coordinator/examples/sourcing/order-created-v2.json.
V2_LINES = [
    {"line_id": "urgent", "part_id": "PART-0007", "quantity": 1,
     "needed_by": "2026-11-27T17:00:00Z", "policy": "fastest_by_deadline",
     "timing_mode": "HARD", "preferred_by": "2026-11-27T17:00:00Z",
     "hard_deadline": "2026-11-27T17:00:00Z", "approved_seller_id": "seller-1",
     "max_unit_price_cents": 12000, "currency": "USD",
     "latest_acceptable_delivery_at": "2026-11-24T18:00:00Z"},
    # FLEXIBLE: needed_by repeats the preferred date for v1 parsers only; it is NOT a deadline.
    {"line_id": "clips", "part_id": "PART-0012", "quantity": 4,
     "needed_by": "2026-11-26T17:00:00Z", "policy": "cheapest_flexible",
     "timing_mode": "FLEXIBLE", "preferred_by": "2026-11-26T17:00:00Z",
     "hard_deadline": None, "approved_seller_id": "seller-3",
     "max_unit_price_cents": 600, "currency": "USD",
     "latest_acceptable_delivery_at": "2026-12-01T18:00:00Z"},
]


def order_created(order_id: str, lines=None, *, event_id=None, at=T0,
                  producer="order", top_level_order_id=False,
                  schema_version=1) -> tuple[str, bytes]:
    envelope = {
        "event_id": event_id or str(uuid4()), "event_type": "order.created",
        "schema_version": schema_version, "producer": producer, "occurred_at": at.isoformat(),
        "payload": {"order_id": order_id, "lines": lines or DEFAULT_LINES},
    }
    if top_level_order_id:
        envelope["order_id"] = order_id
    return ORDER_TOPIC, encode(envelope)


def order_created_v2(order_id: str, lines=None, **kwargs) -> tuple[str, bytes]:
    return order_created(order_id, lines or V2_LINES, schema_version=2, **kwargs)


class Workflow:
    """Emits B-style events for one order with a strictly increasing state_version.

    schema_version=2 mimics B's approved-order events (orchestrator._emit on
    feature/customer-sourcing): every line event starts from the line's approved terms."""

    def __init__(self, order_id: str, *, start=T0, lines=None, schema_version=1):
        self.order_id, self.version = order_id, 0
        self.clock = start
        self.lines = lines or (V2_LINES if schema_version >= 2 else DEFAULT_LINES)
        self.schema_version = schema_version

    def _line_base(self, line_id):
        part = next(item for item in self.lines if item["line_id"] == line_id)
        if self.schema_version >= 2:
            return dict(part)
        return {"line_id": line_id, "part_id": part["part_id"], "quantity": part["quantity"]}

    def emit(self, event_type: str, payload: dict, *, producer="coordinator",
             version: int | None = None) -> tuple[str, bytes]:
        self.version = version if version is not None else self.version + 1
        self.clock += timedelta(seconds=1)
        return WORKFLOW_TOPIC, encode({
            "event_id": str(uuid4()), "event_type": event_type,
            "schema_version": self.schema_version,
            "producer": producer, "occurred_at": self.clock.isoformat(),
            "order_id": self.order_id, "state_version": self.version, "payload": payload,
        })

    def accepted(self):
        return self.emit("workflow.accepted", {"status": "PENDING", "lines": self.lines})

    def started(self):
        return self.emit("workflow.started", {"status": "PROCESSING"})

    def line(self, event_type, line_id, line_status, status, *, attempt_id=None,
             seller_id=None, reason=None, version=None, **extra):
        payload = {**self._line_base(line_id),
                   "line_status": line_status, "status": status, "reason": reason,
                   "attempt_id": attempt_uuid(attempt_id)}
        if seller_id:
            payload.update(seller_id=seller_id, operation_key=f"reserve-{uuid4().hex}",
                           reservation_id=None)
        payload.update(extra)
        return self.emit(event_type, payload, version=version)

    def reserving(self, line_id, attempt_id, seller_id, replaces=None):
        return self.emit("line.reserving", {
            **self._line_base(line_id), "line_status": "RESERVING",
            "status": "PROCESSING", "attempt_id": attempt_uuid(attempt_id), "seller_id": seller_id,
            "operation_key": f"reserve-{uuid4().hex}", "replaces_attempt_id": attempt_uuid(replaces)})


# ---------------------------------------------------------------- scenarios
def just_accepted(order_id="ord-accepted"):
    return [order_created(order_id)]


def in_progress(order_id="ord-progress"):
    wf = Workflow(order_id)
    return [
        order_created(order_id),
        wf.accepted(), wf.started(),
        wf.line("line.quoting", "line-1", "QUOTING", "PROCESSING"),
        wf.reserving("line-1", "att-1a", "seller-2"),
        wf.line("line.reserved", "line-1", "RESERVED", "PROCESSING", attempt_id="att-1a",
                seller_id="seller-2", estimated_delivery_at="2026-11-24T21:00:00+00:00"),
        wf.line("line.quoting", "line-2", "QUOTING", "PROCESSING"),
        wf.reserving("line-2", "att-2a", "seller-4"),
    ], wf


def fulfilled(order_id="ord-fulfilled"):
    events, wf = in_progress(order_id)
    events += [
        wf.line("line.reserved", "line-2", "RESERVED", "RESERVED", attempt_id="att-2a",
                seller_id="seller-4", estimated_delivery_at="2026-11-25T16:00:00+00:00"),
        wf.line("line.delivered", "line-1", "DELIVERED", "RESERVED", attempt_id="att-1a",
                seller_id="seller-2", delivery_status="DELIVERED",
                delivered_at="2026-11-24T20:40:00+00:00"),
        wf.line("line.delivered", "line-2", "DELIVERED", "FULFILLED", attempt_id="att-2a",
                seller_id="seller-4", delivery_status="DELIVERED",
                delivered_at="2026-11-25T15:10:00+00:00"),
    ]
    return events


def replaced(order_id="ord-replaced"):
    one_line = [DEFAULT_LINES[0]]
    wf = Workflow(order_id, lines=one_line)
    return [
        order_created(order_id, one_line),
        wf.accepted(), wf.started(),
        wf.line("line.quoting", "line-1", "QUOTING", "PROCESSING"),
        wf.reserving("line-1", "att-old", "seller-3"),
        wf.line("line.reserved", "line-1", "RESERVED", "RESERVED", attempt_id="att-old",
                seller_id="seller-3", estimated_delivery_at="2026-11-25T10:00:00+00:00"),
        wf.line("line.delivery_delayed", "line-1", "RESERVED", "RECONCILIATION_REQUIRED",
                attempt_id="att-old", seller_id="seller-3", reason="DELIVERY_AFTER_DEADLINE",
                delivery_status="IN_TRANSIT", estimated_delivery_at="2026-11-27T10:00:00+00:00"),
        wf.line("line.cancelling", "line-1", "CANCELLATION_PENDING", "RECONCILIATION_REQUIRED",
                attempt_id="att-old", seller_id="seller-3", reason="DELIVERY_AFTER_DEADLINE"),
        wf.line("line.cancelled", "line-1", "REPLACING", "PROCESSING", attempt_id="att-old",
                seller_id="seller-3", reason="DELIVERY_AFTER_DEADLINE"),
        # B: replacement_started puts the line in QUOTING and still names the old attempt.
        wf.line("line.replacement_started", "line-1", "QUOTING", "PROCESSING",
                attempt_id="att-old", reason="DELIVERY_AFTER_DEADLINE"),
        wf.line("line.quoting", "line-1", "QUOTING", "PROCESSING", attempt_id="att-old"),
        wf.reserving("line-1", "att-new", "seller-1", replaces="att-old"),
        wf.line("line.reserved", "line-1", "RESERVED", "RESERVED", attempt_id="att-new",
                seller_id="seller-1", estimated_delivery_at="2026-11-25T08:00:00+00:00"),
    ]


def unfulfilled(order_id="ord-unfulfilled"):
    one_line = [DEFAULT_LINES[0]]
    wf = Workflow(order_id, lines=one_line)
    return [
        order_created(order_id, one_line),
        wf.accepted(), wf.started(),
        wf.line("line.quoting", "line-1", "QUOTING", "PROCESSING"),
        wf.line("line.unfulfilled", "line-1", "UNFULFILLED", "UNFULFILLED",
                reason="NO_ELIGIBLE_SELLER"),
    ]


def reconciliation_required(order_id="ord-reconcile"):
    one_line = [DEFAULT_LINES[0]]
    wf = Workflow(order_id, lines=one_line)
    return [
        order_created(order_id, one_line),
        wf.accepted(), wf.started(),
        wf.line("line.quoting", "line-1", "QUOTING", "PROCESSING"),
        wf.reserving("line-1", "att-lost", "seller-5"),
        wf.line("line.unknown", "line-1", "UNKNOWN", "RECONCILIATION_REQUIRED",
                attempt_id="att-lost", seller_id="seller-5"),
        wf.line("line.reconciling", "line-1", "RECONCILING", "RECONCILIATION_REQUIRED",
                attempt_id="att-lost", seller_id="seller-5"),
        wf.line("reconciliation.required", "line-1", "RECONCILIATION_REQUIRED",
                "RECONCILIATION_REQUIRED", attempt_id="att-lost", seller_id="seller-5",
                reason="RETRY_BUDGET_EXHAUSTED"),
    ]


# ---------------------------------------------------------------- v2 scenarios
def v2_reserved(order_id="ord-v2-reserved"):
    """Both approved lines reserved; the seller confirmed a LOWER price than approved."""
    wf = Workflow(order_id, schema_version=2)
    return [
        order_created_v2(order_id),
        wf.accepted(), wf.started(),
        wf.line("line.quoting", "urgent", "QUOTING", "PROCESSING"),
        wf.reserving("urgent", "att-u1", "seller-1"),
        wf.line("line.reserved", "urgent", "RESERVED", "PROCESSING", attempt_id="att-u1",
                seller_id="seller-1", estimated_delivery_at="2026-11-24T17:00:00+00:00",
                unit_price_cents=11500, currency="USD"),
        wf.line("line.quoting", "clips", "QUOTING", "PROCESSING"),
        wf.reserving("clips", "att-c1", "seller-3"),
        wf.line("line.reserved", "clips", "RESERVED", "RESERVED", attempt_id="att-c1",
                seller_id="seller-3", estimated_delivery_at="2026-11-30T17:00:00+00:00",
                unit_price_cents=550, currency="USD"),
    ], wf


def v2_plan_changed(order_id="ord-v2-changed"):
    """The urgent line reserved; the clips seller refused the approved price."""
    wf = Workflow(order_id, schema_version=2)
    return [
        order_created_v2(order_id),
        wf.accepted(), wf.started(),
        wf.line("line.quoting", "urgent", "QUOTING", "PROCESSING"),
        wf.reserving("urgent", "att-u1", "seller-1"),
        wf.line("line.reserved", "urgent", "RESERVED", "PROCESSING", attempt_id="att-u1",
                seller_id="seller-1", estimated_delivery_at="2026-11-24T17:00:00+00:00",
                unit_price_cents=12000, currency="USD"),
        wf.line("line.quoting", "clips", "QUOTING", "PROCESSING"),
        wf.reserving("clips", "att-c1", "seller-3"),
        wf.line("line.plan_changed", "clips", "PLAN_CHANGED", "PLAN_CHANGED",
                attempt_id="att-c1", seller_id="seller-3", reason="PRICE_CHANGED",
                reservation_id=None),
    ], wf
