"""Builds the Status API view from the read model (no writes)."""
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.events import as_utc
from app.models import LineStatus, OrderStatus, StatusHistory
from app.models import TERM_COLUMNS
from app.schemas import (ActualReservation, ApprovedTermsView, Attempt, Flags, LineView,
                         OrderView, SelectedSeller)

# Semantics follow B's contracts/status-values.md.
TERMINAL_LINE_STATES = {"DELIVERED", "UNFULFILLED"}
# Outcome is not proven; the UI must say "checking", never "failed".
UNCERTAIN_LINE_STATES = {"UNKNOWN", "RECONCILING", "CANCELLATION_PENDING", "RECONCILIATION_REQUIRED"}
# Known late / unconfirmed-overdue reservations need attention. DELIVERED_AFTER_DEADLINE does
# not: it records lateness of a delivery that did happen.
RECONCILIATION_REASONS = {"DELIVERY_AFTER_DEADLINE", "DELIVERY_DEADLINE_PASSED_UNCONFIRMED"}
# No seller is currently committed to the line in these states.
NO_SELLER_STATES = {"ACCEPTED", "PENDING", "QUOTING", "REPLACING", "UNFULFILLED"}
# A successor in one of these states is a confirmed replacement.
CONFIRMED_OUTCOMES = {"RESERVED", "DELIVERED"}
# v2: the approved plan cannot be executed as approved; the customer must decide. Not
# terminal (the line is not finished) and not success.
ACTION_REQUIRED_STATES = {"PLAN_CHANGED"}
# Reasons B uses for a missed deadline. A FLEXIBLE line has no deadline (only a preferred
# date), so these never make it late or reconciliation-worthy.
LATE_REASONS = {"DELIVERY_AFTER_DEADLINE", "DELIVERED_AFTER_DEADLINE",
                "DELIVERY_DEADLINE_PASSED_UNCONFIRMED"}
# approved_terms fields also exposed flat on the line, because the customer UI
# (services/order/web/app.js) reads them there.
FLAT_TERM_FIELDS = ("policy", "timing_mode", "preferred_by", "hard_deadline",
                    "max_unit_price_cents", "latest_acceptable_delivery_at")


def _attempts(history: list[StatusHistory]) -> list[Attempt]:
    attempts: dict[str, dict] = {}
    for row in history:  # ordered by state_version
        item = attempts.setdefault(row.attempt_id, {
            "attempt_id": row.attempt_id, "seller_id": None, "outcome": "IN_PROGRESS",
            "reason": None, "started_at": as_utc(row.occurred_at), "updated_at": None,
            "replaces_attempt_id": None})
        item["seller_id"] = item["seller_id"] or row.seller_id
        item["updated_at"] = as_utc(row.occurred_at)
        # B names the predecessor on the successor's line.reserving event.
        replaces = (row.payload or {}).get("replaces_attempt_id")
        if isinstance(replaces, str) and replaces and not item["replaces_attempt_id"]:
            item["replaces_attempt_id"] = replaces
        if row.attempt_outcome:
            item["outcome"], item["reason"] = row.attempt_outcome, row.reason
    return [Attempt(**item) for item in attempts.values()]


def _replaced(attempts: list[Attempt]) -> bool:
    """True only if a CANCELLED attempt has a successor (replaces_attempt_id) that reached a
    confirmed reservation. Cancellation alone, or a successor still RESERVING, is not a
    replacement (B's TRACKER_INTEGRATION.md finding)."""
    cancelled = {a.attempt_id for a in attempts if a.outcome == "CANCELLED"}
    return any(a.replaces_attempt_id in cancelled and a.outcome in CONFIRMED_OUTCOMES
               for a in attempts)


def _approved_terms(line: LineStatus) -> ApprovedTermsView | None:
    values = {name: getattr(line, name) for name in TERM_COLUMNS}
    if all(value is None for value in values.values()):
        return None  # v1 line
    for name in ("preferred_by", "hard_deadline", "latest_acceptable_delivery_at"):
        values[name] = as_utc(values[name])
    return ApprovedTermsView(**values)


def _line_view(line: LineStatus, history: list[StatusHistory]) -> LineView:
    attempts = _attempts(history)
    terminal = line.status in TERMINAL_LINE_STATES
    flexible = line.timing_mode == "FLEXIBLE"
    deadline_reason = line.reason in RECONCILIATION_REASONS and not flexible
    current = next((a for a in attempts if a.attempt_id == line.current_attempt_id), None)
    selected = None
    if (line.current_attempt_id and line.seller_id and line.status not in NO_SELLER_STATES
            and not (current and current.outcome in {"CANCELLED", "REJECTED"})):
        selected = SelectedSeller(
            seller_id=line.seller_id, attempt_id=line.current_attempt_id,
            estimated_delivery_at=as_utc(line.estimated_delivery_at),
            delivery_status=line.delivery_status, delivered_at=as_utc(line.delivered_at))
    actual = None
    if (selected and current and current.outcome in CONFIRMED_OUTCOMES):
        actual = ActualReservation(
            seller_id=line.seller_id, attempt_id=line.current_attempt_id,
            unit_price_cents=line.reserved_unit_price_cents, currency=line.reserved_currency,
            estimated_delivery_at=as_utc(line.estimated_delivery_at))
        selected.unit_price_cents = actual.unit_price_cents
    terms = _approved_terms(line)
    flat_terms = {name: getattr(terms, name) if terms else None for name in FLAT_TERM_FIELDS}
    return LineView(
        line_id=line.line_id, part_id=line.part_id, quantity=line.quantity,
        needed_by=as_utc(line.needed_by), status=line.status, reason=line.reason,
        flags=Flags(
            pending=not terminal,
            reconciliation_required=line.status in UNCERTAIN_LINE_STATES or deadline_reason,
            replaced=_replaced(attempts),
            terminal=terminal,
            action_required=line.status in ACTION_REQUIRED_STATES,
            late=line.reason in LATE_REASONS and not flexible),
        selected_seller=selected, attempt_count=line.attempt_count, attempts=attempts,
        last_updated=as_utc(line.last_updated),
        approved_terms=terms, actual_reservation=actual, **flat_terms)


async def load_order_view(session: AsyncSession, order_id: str) -> OrderView | None:
    order = await session.get(OrderStatus, order_id)
    if order is None:
        return None
    lines = list(await session.scalars(
        select(LineStatus).where(LineStatus.order_id == order_id).order_by(LineStatus.line_id)))
    history = list(await session.scalars(
        select(StatusHistory)
        .where(StatusHistory.order_id == order_id, StatusHistory.attempt_id.is_not(None))
        .order_by(StatusHistory.state_version, StatusHistory.id)))
    views = [_line_view(line, [h for h in history if h.line_id == line.line_id]) for line in lines]
    terminal = bool(views) and all(v.flags.terminal for v in views)
    return OrderView(
        order_id=order.order_id, status=order.status,
        flags=Flags(
            pending=not terminal,
            reconciliation_required=(order.status == "RECONCILIATION_REQUIRED"
                                     or any(v.flags.reconciliation_required for v in views)),
            replaced=any(v.flags.replaced for v in views),
            terminal=terminal,
            action_required=(order.status in ACTION_REQUIRED_STATES
                             or any(v.flags.action_required for v in views)),
            late=any(v.flags.late for v in views)),
        order_created_seen=order.order_created_seen, state_version=order.state_version,
        created_at=as_utc(order.created_at), last_updated=as_utc(order.last_updated),
        lines=views)
