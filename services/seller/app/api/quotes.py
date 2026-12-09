from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from app.api.deps import before
from app.schemas import QuoteReply, QuoteRequest
from app.services import inventory

router = APIRouter(tags=["quotes"])


@router.post("/quotes", response_model=QuoteReply)
def create_quote(body: QuoteRequest, request: Request):
    """Advisory, read-only: holds no stock, safe to retry. One line per request.

    The coordinator decides eligibility itself (stock, price, ETA vs its deadline).
    `needed_by` (the customer's preferred or hard date) never rejects a quote.
    With QUOTE_PRICE_FIELDS=true the reply also carries unit_price_cents (null for
    an unknown part), currency "USD" and quoted_at.
    """
    before(request, "quotes")
    reply = QuoteReply(**inventory.quote(request.app.state.engine, request.app.state.settings, body.part_id))
    return JSONResponse(jsonable_encoder(reply, exclude_unset=True))
