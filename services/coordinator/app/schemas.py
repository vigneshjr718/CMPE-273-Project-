"""Versioned order events and backward-compatible seller wire models."""
from datetime import datetime, timezone
from typing import Annotated, Literal, ClassVar
from uuid import UUID

from pydantic import (
    AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, model_validator, field_validator,
)

Identifier = Annotated[
    str, StringConstraints(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
]


class ContractModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    normalize_timestamps: ClassVar[bool] = True

    @field_validator("*", mode="after")
    @classmethod
    def normalize_time(cls, value):
        return value.astimezone(timezone.utc) if cls.normalize_timestamps and isinstance(value, datetime) and value.utcoffset() is not None else value


Policy = Literal["fastest_by_deadline", "cheapest_by_deadline", "cheapest_flexible"]


class OrderLine(ContractModel):
    # Preserve pre-upgrade v1 request offsets: seller fingerprints include that string.
    # Approved v2 terms normalize below; new sourcing input always normalizes to UTC.
    normalize_timestamps: ClassVar[bool] = False
    line_id: Identifier
    part_id: Identifier
    quantity: int = Field(strict=True, gt=0, le=10000)
    needed_by: AwareDatetime
    policy: Policy | None = None
    timing_mode: Literal["HARD", "FLEXIBLE"] | None = None
    preferred_by: AwareDatetime | None = None
    hard_deadline: AwareDatetime | None = None
    approved_seller_id: Identifier | None = None
    max_unit_price_cents: int | None = Field(default=None, strict=True, gt=0, le=100_000_000)
    currency: Literal["USD"] | None = None
    latest_acceptable_delivery_at: AwareDatetime | None = None
    # Do not reject historical deadlines here: replay must remain parseable.
    # The orchestrator will assess eligibility using the current time.

    @property
    def approved(self) -> bool:
        return self.policy is not None

    @property
    def deadline(self):
        return self.hard_deadline if self.approved else self.needed_by

    @model_validator(mode="after")
    def approved_terms(self):
        fields = (self.policy, self.timing_mode, self.preferred_by, self.approved_seller_id,
                  self.max_unit_price_cents, self.currency, self.latest_acceptable_delivery_at)
        if any(v is not None for v in (*fields, self.hard_deadline)):
            if any(v is None for v in fields):
                raise ValueError("approved terms must be complete")
            flexible = self.policy == "cheapest_flexible"
            if self.timing_mode != ("FLEXIBLE" if flexible else "HARD"):
                raise ValueError("policy and timing mode disagree")
            if flexible and self.hard_deadline is not None:
                raise ValueError("flexible approval has no hard deadline")
            if not flexible and (self.hard_deadline is None or self.latest_acceptable_delivery_at > self.hard_deadline):
                raise ValueError("hard approval requires an ETA within its deadline")
            for name in ("needed_by", "preferred_by", "hard_deadline", "latest_acceptable_delivery_at"):
                value = getattr(self, name)
                if value is not None:
                    setattr(self, name, value.astimezone(timezone.utc))
        return self


class OrderCreatedPayload(ContractModel):
    order_id: Identifier
    lines: list[OrderLine] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def unique_lines(self):
        ids = [line.line_id for line in self.lines]
        if len(ids) != len(set(ids)):
            raise ValueError("line_id must be unique within the order")
        return self


class OrderCreatedEvent(ContractModel):
    event_id: UUID
    event_type: Literal["order.created"]
    schema_version: Literal[1, 2]
    producer: Literal["order"]
    occurred_at: AwareDatetime
    payload: OrderCreatedPayload

    @model_validator(mode="after")
    def versioned_terms(self):
        if self.schema_version == 2:
            if not self.payload.order_id.startswith("ord-") or len(self.payload.lines) > 20:
                raise ValueError("v2 requires ord- ID and at most 20 lines")
            if not all(line.approved for line in self.payload.lines):
                raise ValueError("v2 requires approved terms on every line")
        elif any(line.approved for line in self.payload.lines):
            raise ValueError("v1 must not carry v2 approvals")
        return self


class Quote(ContractModel):
    seller_id: Identifier
    part_id: Identifier
    available_quantity: int = Field(strict=True, ge=0)
    estimated_delivery_at: AwareDatetime
    # Optional only for legacy v1 fulfillment. Comparison requires all three.
    unit_price_cents: int | None = Field(default=None, strict=True)
    currency: str | None = None
    quoted_at: AwareDatetime | None = None


def utc_now() -> datetime:
    from datetime import timezone
    return datetime.now(timezone.utc)
