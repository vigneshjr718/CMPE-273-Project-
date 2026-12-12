"""Seller conditional reservations; keep wire translations in this adapter."""
from typing import Literal, Protocol

import httpx
from pydantic import AwareDatetime, Field, model_validator

from app.clients.seller_client import HttpQuoteClient, QuoteClient
from app.schemas import ContractModel, Identifier, OrderLine


class ReservationReply(ContractModel):
    seller_id: Identifier
    operation_key: Identifier
    part_id: Identifier
    quantity: int = Field(strict=True, gt=0)
    status: Literal["RESERVED", "REJECTED"]
    reservation_id: Identifier | None = None
    estimated_delivery_at: AwareDatetime | None = None
    reason: str | None = Field(default=None, max_length=80)
    unit_price_cents: int | None = Field(default=None, strict=True, gt=0)
    currency: Literal["USD"] | None = None

    @model_validator(mode="after")
    def require_evidence(self):
        if self.status == "RESERVED" and (
            self.reservation_id is None or self.estimated_delivery_at is None
        ):
            raise ValueError("RESERVED needs reservation_id and delivery estimate")
        if self.status == "REJECTED" and self.reservation_id is not None:
            raise ValueError("REJECTED must prove no reservation was created")
        return self


class ReservationClient(QuoteClient, Protocol):
    async def reserve(
        self, seller_id: str, order_id: str, line: OrderLine, operation_key: str,
    ) -> ReservationReply: ...


def validate_reply(reply, seller_id, line, operation_key):
    if not isinstance(reply, ReservationReply):
        raise ValueError("invalid reservation reply")
    if (reply.seller_id != seller_id or reply.operation_key != operation_key
        or reply.part_id != line.part_id or reply.quantity != line.quantity):
        raise ValueError("reservation reply identity does not match persisted attempt")
    if line.approved and reply.status == "RESERVED":
        if (reply.unit_price_cents is None or reply.currency != line.currency or
            reply.unit_price_cents > line.max_unit_price_cents or
            reply.estimated_delivery_at > line.latest_acceptable_delivery_at or
            (line.deadline is not None and reply.estimated_delivery_at > line.deadline)):
            # A malformed success is uncertain, never zero-stock rejection proof.
            raise ValueError("reservation does not prove approved terms")
    return reply


def reservation_body(order_id, line):
    body = {"order_id": order_id, "line_id": line.line_id, "part_id": line.part_id,
            "quantity": line.quantity, "needed_by": line.deadline.isoformat() if line.deadline else None}
    if line.approved:
        body.update(max_unit_price_cents=line.max_unit_price_cents, currency=line.currency,
                    latest_acceptable_delivery_at=line.latest_acceptable_delivery_at.isoformat())
    return body


class HttpReservationClient(HttpQuoteClient):
    async def reserve(
        self, seller_id: str, order_id: str, line: OrderLine, operation_key: str,
    ) -> ReservationReply:
        return await self.reserve_request(seller_id, reservation_body(order_id, line), operation_key)

    async def reserve_request(self, seller_id, body, operation_key):
        response = await self.client.post(
            self.seller_urls[seller_id].rstrip("/") + "/reservations",
            headers={"Idempotency-Key": operation_key},
            json=body,
        )
        # A generic 4xx/5xx is not evidence of whether a side effect happened.
        if response.status_code not in (200, 201, 409):
            response.raise_for_status()
            raise ValueError("unexpected reservation response")
        reply = ReservationReply.model_validate(response.json())
        if response.status_code == 409 and reply.status != "REJECTED":
            raise ValueError("ambiguous conflict response")
        return reply
