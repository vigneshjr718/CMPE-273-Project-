"""Pydantic request/response models.

The wire shapes match Package B's coordinator adapters
(services/coordinator/app/clients/*.py: Quote, ReservationReply,
CancellationReply, DeliveryReply). B parses with extra="forbid", so the NEW
optional reply fields (quote price fields, reserved price/currency) are only put
on the wire when they apply: replies are serialized with exclude_unset, and the
service layer adds those keys only for price-aware callers. Legacy replies are
byte-for-byte what they were. See contracts/openapi/seller-api.yaml and
PartStream_Final_Design_Agreement.md section 4.
"""
from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, model_validator

# Same identifier rule as B's schemas.Identifier and A's order.created schema.
Identifier = Annotated[str, StringConstraints(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")]


class _Request(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _Reply(BaseModel):
    model_config = ConfigDict(extra="forbid")


# ---- quotes -----------------------------------------------------------------
class QuoteRequest(_Request):
    part_id: Identifier
    quantity: int = Field(gt=0, le=100_000)
    needed_by: AwareDatetime
    order_id: Identifier | None = None
    line_id: Identifier | None = None


class QuoteReply(_Reply):
    seller_id: str
    part_id: str
    available_quantity: int
    estimated_delivery_at: datetime
    # Price-bearing quote (sprint contract). Present when QUOTE_PRICE_FIELDS=true.
    # unit_price_cents is null for a part this seller does not carry.
    unit_price_cents: int | None = None
    currency: Literal["USD"] | None = None
    quoted_at: datetime | None = None


# ---- catalog (internal; the order service aggregates it) ------------------------------
class CatalogItem(BaseModel):
    part_id: str
    name: str
    description: str
    category: str


class CatalogPage(BaseModel):
    items: list[CatalogItem]
    limit: int
    offset: int
    has_more: bool


# ---- reservations -------------------------------------------------------------
APPROVED_TERM_FIELDS = ("max_unit_price_cents", "currency", "latest_acceptable_delivery_at")


class ReservationRequest(_Request):
    order_id: Identifier
    line_id: Identifier
    part_id: Identifier
    quantity: int = Field(gt=0, le=100_000)
    # Hard deadline (legacy meaning). Flexible lines send null.
    needed_by: AwareDatetime | None = None
    # Customer-approved terms (new approved operations). All three or none.
    max_unit_price_cents: int | None = Field(default=None, gt=0, le=100_000_000)
    currency: Literal["USD"] | None = None
    latest_acceptable_delivery_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def _terms_all_or_none(self):
        given = [getattr(self, f) is not None for f in APPROVED_TERM_FIELDS]
        if any(given) and not all(given):
            raise ValueError("max_unit_price_cents, currency and latest_acceptable_delivery_at "
                             "must be sent together")
        return self

    @property
    def has_terms(self) -> bool:
        return self.max_unit_price_cents is not None


class ReservationReply(_Reply):
    """Reserve result and lookup-by-key result (B: app/clients/reservations.py)."""
    seller_id: str
    operation_key: str
    part_id: str
    quantity: int
    status: Literal["RESERVED", "REJECTED"]
    reservation_id: str | None = None
    estimated_delivery_at: datetime | None = None
    reason: str | None = None
    # Only on RESERVED replies for operations reserved WITH approved terms.
    unit_price_cents: int | None = None
    currency: Literal["USD"] | None = None


# ---- cancellation / fencing -----------------------------------------------------
class CancelOperationRequest(_Request):
    order_id: Identifier
    line_id: Identifier
    part_id: Identifier
    quantity: int = Field(gt=0, le=100_000)
    reservation_id: Identifier | None = None


class CancellationReply(_Reply):
    """B: app/clients/cancellation.py."""
    seller_id: str
    operation_key: str
    cancellation_key: str
    part_id: str
    quantity: int
    reservation_id: str | None
    status: Literal["PENDING", "CANCELLED", "DELIVERED"]
    status_version: int
    fenced: bool
    cancellation_receipt: str | None
    delivered_at: datetime | None


# ---- delivery -------------------------------------------------------------------
class DeliveryReply(_Reply):
    """B: app/clients/delivery.py."""
    seller_id: str
    operation_key: str
    reservation_id: str
    part_id: str
    quantity: int
    status: Literal["IN_TRANSIT", "DELIVERED"]
    status_version: int
    estimated_delivery_at: datetime | None
    delivered_at: datetime | None


# ---- internal / debugging view ----------------------------------------------------
class ReservationView(BaseModel):
    reservation_id: str
    seller_id: str
    operation_key: str
    order_id: str
    line_id: str
    part_id: str
    quantity: int
    unit_price_cents: int
    currency: str
    max_unit_price_cents: int | None
    latest_acceptable_delivery_at: datetime | None
    status: Literal["RESERVED", "CANCELLED", "DELIVERED"]
    delivery_status: Literal["PENDING", "SHIPPED", "DELIVERED", "CANCELLED"]
    needed_by: datetime | None
    estimated_delivery_at: datetime
    is_late: bool
    status_version: int
    cancellation_receipt: str | None
    created_at: datetime
    updated_at: datetime
    cancelled_at: datetime | None
    delivered_at: datetime | None


# ---- admin ------------------------------------------------------------------------
class DeliveryUpdate(_Request):
    delivery_status: Literal["PENDING", "SHIPPED", "DELIVERED"] | None = None
    estimated_delivery_at: AwareDatetime | None = None
    delay_hours: float | None = Field(default=None, gt=0, le=24 * 365)


class FaultRuleCreate(_Request):
    endpoint: Literal["*", "quotes", "reserve", "cancel", "lookup", "delivery", "catalog"]
    delay_ms: int = Field(0, ge=0, le=120_000)
    error_rate: float = Field(0.0, ge=0, le=1)
    lost_reply_rate: float = Field(0.0, ge=0, le=1)
    lost_reply_hang_ms: int = Field(30_000, ge=0, le=300_000)
    remaining: int | None = Field(default=None, ge=1)


class InventoryItem(BaseModel):
    part_id: str
    name: str
    description: str
    category: str
    listed: bool
    total_quantity: int
    available_quantity: int
    reserved_quantity: int
    delivered_quantity: int
    unit_price_cents: int
    currency: str
    lead_time_hours: float | None


class InventoryUpsert(_Request):
    """Admin restock / data change. Omitted fields keep their stored value.
    A NEW part made here is unlisted (not in the public catalog) unless listed=true."""
    part_id: Identifier
    add_quantity: int = Field(ge=0, le=1_000_000_000)
    description: str | None = Field(default=None, max_length=200)
    unit_price_cents: int | None = Field(default=None, ge=1)
    name: str | None = Field(default=None, min_length=1, max_length=120)
    category: str | None = Field(default=None, min_length=1, max_length=60)
    lead_time_hours: float | None = Field(default=None, gt=0, le=8760)
    reset_lead_time: bool = False          # true -> back to the seller default (DELIVERY_HOURS)
    listed: bool | None = None

    @model_validator(mode="after")
    def _lead_time_choice(self):
        if self.reset_lead_time and self.lead_time_hours is not None:
            raise ValueError("send lead_time_hours or reset_lead_time, not both")
        return self
