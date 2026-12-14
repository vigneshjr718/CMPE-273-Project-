"""Response models. Must match contracts/openapi/status-api.yaml (checked by tests/test_api.py)."""
from datetime import datetime

from pydantic import BaseModel


class Flags(BaseModel):
    pending: bool
    reconciliation_required: bool
    replaced: bool
    terminal: bool
    # v2 additions (additive; always present, false for v1 orders unless stated).
    action_required: bool = False  # PLAN_CHANGED: the customer must review the plan
    late: bool = False             # B reported a missed HARD deadline (never for FLEXIBLE)


class ApprovedTermsView(BaseModel):
    """What the customer approved (order.created v2). Estimates, not seller facts."""
    policy: str | None
    timing_mode: str | None
    preferred_by: datetime | None
    hard_deadline: datetime | None
    approved_seller_id: str | None
    max_unit_price_cents: int | None
    currency: str | None
    latest_acceptable_delivery_at: datetime | None


class ActualReservation(BaseModel):
    """What the seller actually confirmed for the current attempt (RESERVED or DELIVERED)."""
    seller_id: str
    attempt_id: str
    unit_price_cents: int | None
    currency: str | None
    estimated_delivery_at: datetime | None


class SelectedSeller(BaseModel):
    seller_id: str
    attempt_id: str
    estimated_delivery_at: datetime | None
    delivery_status: str | None
    delivered_at: datetime | None
    # v0.2.1 flat copy of actual_reservation.unit_price_cents (the UI reads it here).
    # Null until the seller confirmed the current attempt, and for v1 orders.
    unit_price_cents: int | None = None


class Attempt(BaseModel):
    attempt_id: str
    seller_id: str | None
    outcome: str
    reason: str | None
    started_at: datetime | None
    updated_at: datetime
    replaces_attempt_id: str | None = None


class LineView(BaseModel):
    line_id: str
    part_id: str | None
    quantity: int | None
    needed_by: datetime | None
    status: str
    reason: str | None
    flags: Flags
    selected_seller: SelectedSeller | None
    attempt_count: int
    attempts: list[Attempt]
    last_updated: datetime
    approved_terms: ApprovedTermsView | None = None
    actual_reservation: ActualReservation | None = None
    # v0.2.1 flat copies of approved_terms (the customer UI reads them at the line level).
    # Same values; all null for v1 lines. approved_terms stays the authoritative object.
    policy: str | None = None
    timing_mode: str | None = None
    preferred_by: datetime | None = None
    hard_deadline: datetime | None = None
    max_unit_price_cents: int | None = None
    latest_acceptable_delivery_at: datetime | None = None


class OrderView(BaseModel):
    order_id: str
    status: str
    flags: Flags
    order_created_seen: bool
    state_version: int
    created_at: datetime | None
    last_updated: datetime
    lines: list[LineView]


class ErrorBody(BaseModel):
    code: str
    message: str
    retry_after_seconds: int | None = None
