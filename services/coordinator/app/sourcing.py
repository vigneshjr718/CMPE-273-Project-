"""Read-only sourcing policies shared by compare and confirmation preflight."""
import asyncio
from datetime import datetime
from typing import Literal

import httpx
from pydantic import AwareDatetime, Field, model_validator

from app.schemas import ContractModel, Identifier, OrderLine, Policy, Quote, utc_now

POLICIES = ("fastest_by_deadline", "cheapest_by_deadline", "cheapest_flexible")


class SourcingLine(ContractModel):
    client_line_id: Identifier
    part_id: Identifier
    quantity: int = Field(strict=True, ge=1, le=10_000)
    preferred_by: AwareDatetime
    hard_deadline: AwareDatetime | None = None

    def quote_line(self):
        return OrderLine(line_id=self.client_line_id, part_id=self.part_id,
                         quantity=self.quantity, needed_by=self.preferred_by)


class CompareRequest(ContractModel):
    lines: list[SourcingLine] = Field(min_length=1, max_length=20)
    line_policies: dict[Identifier, Policy] | None = None

    @model_validator(mode="after")
    def unique_policies(self):
        ids = [line.client_line_id for line in self.lines]
        if len(ids) != len(set(ids)):
            raise ValueError("client_line_id must be unique")
        if self.line_policies is not None and set(self.line_policies) != set(ids):
            raise ValueError("line_policies must specify every client_line_id exactly once")
        return self


class PlanLine(SourcingLine):
    policy: Policy
    seller_id: Identifier | None = None
    unit_price_cents: int | None = Field(default=None, strict=True, gt=0, le=100_000_000)
    currency: Literal["USD"] = "USD"
    estimated_delivery_at: AwareDatetime | None = None
    reason_code: str | None = None


class SourcingOption(ContractModel):
    option_id: Literal["fastest_by_deadline", "cheapest_by_deadline", "cheapest_flexible", "custom"]
    policy: Literal["fastest_by_deadline", "cheapest_by_deadline", "cheapest_flexible", "custom"]
    complete: bool
    currency: Literal["USD"] = "USD"
    parts_subtotal_cents: int | None = Field(default=None, strict=True, ge=0)
    all_parts_eta: AwareDatetime | None = None
    lines: list[PlanLine] = Field(min_length=1, max_length=20)

    @model_validator(mode="after")
    def consistent(self):
        if self.option_id != self.policy:
            raise ValueError("option_id and policy disagree")
        ids = [line.client_line_id for line in self.lines]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate plan lines")
        for line in self.lines:
            if self.policy != "custom" and line.policy != self.policy:
                raise ValueError("line policy disagrees with option")
            if self.complete and (line.reason_code or line.seller_id is None or
                                  line.unit_price_cents is None or line.estimated_delivery_at is None):
                raise ValueError("complete plan requires an offer for every line")
            if self.complete and line.policy != "cheapest_flexible" and (
                line.hard_deadline is None or line.estimated_delivery_at > line.hard_deadline
            ):
                raise ValueError("hard plan requires ETA within deadline")
        if self.complete:
            if self.parts_subtotal_cents != sum(l.quantity * l.unit_price_cents for l in self.lines):
                raise ValueError("invalid parts subtotal")
            if self.all_parts_eta != max(l.estimated_delivery_at for l in self.lines):
                raise ValueError("invalid all-parts ETA")
        elif self.parts_subtotal_cents is not None or self.all_parts_eta is not None:
            raise ValueError("incomplete basket cannot have a complete subtotal or ETA")
        return self


class SourcingError(Exception):
    def __init__(self, status, code, message):
        self.status, self.code, self.message = status, code, message


def offer_exclusion(quote: Quote, line: SourcingLine, seller_id: str, now: datetime):
    if quote.seller_id != seller_id or quote.part_id != line.part_id:
        return "INVALID_QUOTE_IDENTITY"
    if quote.currency != "USD":
        return "UNSUPPORTED_CURRENCY"
    if quote.quoted_at is None:
        return "INVALID_QUOTE_TIME"
    if quote.unit_price_cents is None:
        return "PART_NOT_FOUND" if quote.available_quantity == 0 else "INVALID_PRICE"
    if not 0 < quote.unit_price_cents <= 100_000_000:
        return "INVALID_PRICE"
    if quote.estimated_delivery_at < now:
        return "INVALID_ETA"
    if quote.available_quantity < line.quantity:
        return "OUT_OF_STOCK" if quote.available_quantity == 0 else "INSUFFICIENT_STOCK"
    return None


def policy_exclusion(quote, line, policy):
    if policy != "cheapest_flexible":
        if line.hard_deadline is None:
            return "HARD_DEADLINE_REQUIRED"
        if quote.estimated_delivery_at > line.hard_deadline:
            return "NO_OFFER_BEFORE_DEADLINE"
    return None


def rank_key(quote, quantity, policy):
    cost = quantity * quote.unit_price_cents
    return ((quote.estimated_delivery_at, cost, quote.seller_id)
            if policy == "fastest_by_deadline" else (cost, quote.estimated_delivery_at, quote.seller_id))


def option(option_id, lines):
    complete = all(line.seller_id is not None for line in lines)
    return SourcingOption(
        option_id=option_id, policy=option_id, complete=complete, lines=lines,
        parts_subtotal_cents=sum(l.quantity * l.unit_price_cents for l in lines) if complete else None,
        all_parts_eta=max(l.estimated_delivery_at for l in lines) if complete else None,
    )


class SourcingService:
    def __init__(self, client, seller_ids, *, timeout_seconds=2, concurrency=5, request_timeout_seconds=10, clock=utc_now):
        if not seller_ids or len(set(seller_ids)) != len(seller_ids) or timeout_seconds <= 0 or request_timeout_seconds <= 0 or concurrency < 1:
            raise ValueError("invalid sourcing configuration")
        self.client, self.seller_ids = client, sorted(seller_ids)
        self.timeout, self.clock = timeout_seconds, clock
        self.request_timeout = request_timeout_seconds
        # Shared across requests/lines, rather than one semaphore per seller fanout.
        self.semaphore = asyncio.Semaphore(concurrency)

    async def _quote(self, seller, line):
        try:
            # Includes time queued behind concurrent requests, so fanout stays bounded overall.
            async with asyncio.timeout(self.request_timeout):
                async with self.semaphore:
                    result = await asyncio.wait_for(self.client.quote(seller, line.quote_line()), self.timeout)
            quote = Quote.model_validate(result)
            return quote, offer_exclusion(quote, line, seller, self.clock())
        except (TimeoutError, httpx.HTTPError):
            return None, "SELLER_UNAVAILABLE"
        except (ValueError, TypeError):
            return None, "INVALID_QUOTE"

    async def compare(self, request: CompareRequest):
        now = self.clock()
        if any(l.preferred_by <= now or (l.hard_deadline is not None and l.hard_deadline <= now) for l in request.lines):
            raise SourcingError(422, "INVALID_DATE", "Choose future preferred and hard dates.")
        offers, exclusions, incomplete = {}, {}, False
        results_by_line = await asyncio.gather(*(
            asyncio.gather(*(self._quote(s, line) for s in self.seller_ids)) for line in request.lines))
        for line, results in zip(request.lines, results_by_line):
            offers[line.client_line_id] = []
            exclusions[line.client_line_id] = []
            for seller, (quote, reason) in zip(self.seller_ids, results):
                if reason:
                    exclusions[line.client_line_id].append({"seller_id": seller, "code": reason})
                    incomplete |= reason in {"SELLER_UNAVAILABLE", "INVALID_QUOTE", "INVALID_QUOTE_IDENTITY",
                                             "INVALID_PRICE", "UNSUPPORTED_CURRENCY", "INVALID_QUOTE_TIME", "INVALID_ETA"}
                else:
                    offers[line.client_line_id].append(quote)
        def choose(line, policy):
            valid, rejected = [], []
            for quote in offers[line.client_line_id]:
                reason = policy_exclusion(quote, line, policy)
                if reason:
                    rejected.append(reason)
                else:
                    valid.append(quote)
            values = line.model_dump()
            if policy == "cheapest_flexible":
                values["hard_deadline"] = None
            if valid:
                best = min(valid, key=lambda q: rank_key(q, line.quantity, policy))
                return PlanLine(**values, policy=policy, seller_id=best.seller_id,
                                unit_price_cents=best.unit_price_cents, estimated_delivery_at=best.estimated_delivery_at)
            reasons = rejected + [e["code"] for e in exclusions[line.client_line_id]]
            reason = ("HARD_DEADLINE_REQUIRED" if policy != "cheapest_flexible" and line.hard_deadline is None
                      else "SELLER_UNAVAILABLE" if any(r in {"SELLER_UNAVAILABLE", "INVALID_QUOTE"} for r in reasons)
                      else "NO_OFFER_BEFORE_DEADLINE" if "NO_OFFER_BEFORE_DEADLINE" in reasons
                      else "INSUFFICIENT_STOCK" if "INSUFFICIENT_STOCK" in reasons
                      else "OUT_OF_STOCK" if "OUT_OF_STOCK" in reasons
                      else reasons[0] if reasons else "NO_ELIGIBLE_SELLER")
            return PlanLine(**values, policy=policy, reason_code=reason)
        options = [option(policy, [choose(l, policy) for l in request.lines]) for policy in POLICIES]
        if request.line_policies is not None:
            options.append(option("custom", [choose(l, request.line_policies[l.client_line_id]) for l in request.lines]))
        # Include policy-specific exclusions as well as basic invalid/unavailable offers.
        for line in request.lines:
            for quote in offers[line.client_line_id]:
                for policy in POLICIES:
                    reason = policy_exclusion(quote, line, policy)
                    if reason:
                        exclusions[line.client_line_id].append({"seller_id": quote.seller_id, "policy": policy, "code": reason})
        return {"comparison_incomplete": incomplete, "options": [p.model_dump(mode="json") for p in options],
                "exclusions": exclusions}

    async def validate(self, selected: SourcingOption):
        if not selected.complete:
            raise SourcingError(409, "PLAN_INCOMPLETE", "Choose a complete plan.")
        results = await asyncio.gather(*(self._quote(l.seller_id, l) if l.seller_id in self.seller_ids
                                         else self._unavailable() for l in selected.lines))
        if any(reason == "SELLER_UNAVAILABLE" for _, reason in results):
            raise SourcingError(503, "SELLER_UNAVAILABLE", "A selected seller is unavailable. Retry this plan.")
        lines = []
        for line, (quote, reason) in zip(selected.lines, results):
            if (reason or quote.unit_price_cents > line.unit_price_cents or
                quote.estimated_delivery_at > line.estimated_delivery_at or policy_exclusion(quote, line, line.policy)):
                raise SourcingError(409, "PLAN_CHANGED", "Options changed—review the updated plan.")
            lines.append(line.model_copy(update={"unit_price_cents": quote.unit_price_cents,
                                                "estimated_delivery_at": quote.estimated_delivery_at}))
        return option(selected.option_id, lines).model_dump(mode="json")

    @staticmethod
    async def _unavailable():
        return None, "SELLER_UNAVAILABLE"
