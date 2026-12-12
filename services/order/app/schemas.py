from datetime import datetime, timezone
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)


Identifier = Annotated[
    str,
    StringConstraints(
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9_.:-]+$",
    ),
]


class ContractModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CatalogItem(ContractModel):
    part_id: Identifier
    name: str
    description: str
    category: str


class CatalogResponse(ContractModel):
    items: list[CatalogItem]
    limit: int
    offset: int
    has_more: bool
    incomplete: bool = False


class OrderLineInput(ContractModel):
    part_id: Identifier
    quantity: int = Field(strict=True, gt=0, le=10000)
    needed_by: AwareDatetime


class OrderCreateRequest(ContractModel):
    lines: list[OrderLineInput] = Field(
        min_length=1,
        max_length=100,
    )


class StoredOrderLine(OrderLineInput):
    line_id: Identifier


class StoredOrder(ContractModel):
    order_id: Identifier
    status: str
    lines: list[StoredOrderLine]
    created_at: datetime


class OrderCreatedPayload(ContractModel):
    order_id: Identifier
    lines: list[StoredOrderLine]

    @model_validator(mode="after")
    def unique_lines(self):
        ids = [line.line_id for line in self.lines]

        if len(ids) != len(set(ids)):
            raise ValueError(
                "line_id must be unique within the order"
            )

        return self


class OrderCreatedEvent(ContractModel):
    event_id: UUID
    event_type: str = "order.created"
    schema_version: int = 1
    producer: str = "order"
    occurred_at: datetime
    payload: OrderCreatedPayload


LinePolicy = Literal[
    "fastest_by_deadline",
    "cheapest_by_deadline",
    "cheapest_flexible",
]


OptionPolicy = Literal[
    "fastest_by_deadline",
    "cheapest_by_deadline",
    "cheapest_flexible",
    "custom",
]


class SourcingLineRequest(ContractModel):
    client_line_id: Identifier
    part_id: Identifier
    quantity: int = Field(strict=True, gt=0, le=10000)
    preferred_by: AwareDatetime
    hard_deadline: AwareDatetime | None = None


class SourcingCompareRequest(ContractModel):
    lines: list[SourcingLineRequest] = Field(
        min_length=1,
        max_length=20,
    )
    line_policies: dict[Identifier, LinePolicy] = Field(
        default_factory=dict,
    )

    @model_validator(mode="after")
    def validate_line_ids(self):
        line_ids = [
            line.client_line_id
            for line in self.lines
        ]

        if len(line_ids) != len(set(line_ids)):
            raise ValueError(
                "client_line_id must be unique within the request"
            )

        policy_ids = set(self.line_policies)

        if policy_ids and policy_ids != set(line_ids):
            raise ValueError(
                "line_policies must contain every client_line_id exactly once"
            )

        return self


class SourcingOptionLine(ContractModel):
    client_line_id: Identifier
    part_id: Identifier
    quantity: int = Field(strict=True, gt=0, le=10000)
    preferred_by: AwareDatetime
    hard_deadline: AwareDatetime | None = None
    policy: LinePolicy
    seller_id: Identifier | None = None
    unit_price_cents: int | None = Field(
        default=None,
        strict=True,
        gt=0,
        le=100_000_000,
    )
    currency: Literal["USD"] | None = None
    estimated_delivery_at: AwareDatetime | None = None
    reason_code: str | None = None

    @model_validator(mode="after")
    def validate_timing(self):
        if (
            self.policy == "cheapest_flexible"
            and self.hard_deadline is not None
        ):
            raise ValueError(
                "Flexible lines must have null hard_deadline"
            )

        if (
            self.estimated_delivery_at is not None
            and self.hard_deadline is not None
            and self.estimated_delivery_at > self.hard_deadline
        ):
            raise ValueError(
                "estimated delivery must be on or before hard deadline"
            )

        return self


class SourcingOption(ContractModel):
    option_id: Identifier
    policy: OptionPolicy
    complete: bool
    currency: Literal["USD"] | None = None
    parts_subtotal_cents: int | None = Field(
        default=None,
        strict=True,
        ge=0,
    )
    all_parts_eta: AwareDatetime | None = None
    lines: list[SourcingOptionLine] = Field(
        min_length=1,
        max_length=20,
    )

    @model_validator(mode="after")
    def validate_option_lines(self):
        line_ids = [
            line.client_line_id
            for line in self.lines
        ]

        if len(line_ids) != len(set(line_ids)):
            raise ValueError(
                "client_line_id must be unique within an option"
            )

        if self.complete:
            for line in self.lines:
                if line.policy == "cheapest_flexible":
                    if line.hard_deadline is not None:
                        raise ValueError(
                            "Flexible lines must have null hard_deadline"
                        )

                elif line.hard_deadline is None:
                    raise ValueError(
                        "Complete hard-policy lines require hard_deadline"
                    )

        return self


class SourcingExclusion(ContractModel):
    seller_id: Identifier
    policy: LinePolicy | None = None
    code: str


class SourcingCompareResponse(ContractModel):
    comparison_incomplete: bool
    options: list[SourcingOption]
    exclusions: dict[Identifier, list[SourcingExclusion]]


class SourcingPlanResponse(SourcingCompareResponse):
    plan_id: Identifier
    expires_at: AwareDatetime


class SourcingConfirmRequest(ContractModel):
    plan_id: Identifier
    option_id: Identifier


class SourcingValidateRequest(SourcingOption):
    pass


class SourcingValidateResponse(SourcingOption):
    pass


def utc_now() -> datetime:
    return datetime.now(timezone.utc)