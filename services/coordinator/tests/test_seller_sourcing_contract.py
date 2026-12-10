"""Use C's actual request/reply models (not a copied fixture) at B's HTTP boundary."""
import importlib.util
from pathlib import Path
import sys
from datetime import timedelta

import httpx

from app.clients.reconciliation import HttpReconciliationClient
from app.clients.reservations import validate_reply
from app.schemas import OrderLine
from test_approved_workflow import approved_event

spec = importlib.util.spec_from_file_location('seller_wire_contract', Path(__file__).resolve().parents[2] / 'seller/app/schemas.py')
wire = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = wire
spec.loader.exec_module(wire)


async def test_price_quote_and_conditional_flexible_reserve_parse_actual_seller_models(now):
    line = approved_event(now, flexible=True).payload.lines[0]
    calls = []
    def handle(request):
        import json
        body = json.loads(request.content) if request.content else None
        calls.append((request.url.path, body, request.headers.get('Idempotency-Key')))
        if request.url.path == '/quotes':
            parsed = wire.QuoteRequest(**body)
            assert parsed.needed_by == line.preferred_by
            return httpx.Response(200, json=wire.QuoteReply(seller_id='s2', part_id=line.part_id,
                available_quantity=10, estimated_delivery_at=now + timedelta(days=3),
                unit_price_cents=8000, currency='USD', quoted_at=now).model_dump(mode='json', exclude_unset=True))
        if body:
            parsed = wire.ReservationRequest(**body)
            assert parsed.needed_by is None and parsed.max_unit_price_cents == 8500 and parsed.currency == 'USD'
        return httpx.Response(200, json=wire.ReservationReply(seller_id='s2', operation_key='saved-key',
            part_id=line.part_id, quantity=line.quantity, status='RESERVED', reservation_id='res-1',
            estimated_delivery_at=now + timedelta(days=3), unit_price_cents=8000, currency='USD').model_dump(mode='json', exclude_unset=True))
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
        client = HttpReconciliationClient(http, {'s2': 'http://seller'})
        quote = await client.quote('s2', line)
        assert quote.unit_price_cents == 8000
        reply = await client.reserve('s2', 'ord-approved', line, 'saved-key')
        validate_reply(reply, 's2', line, 'saved-key')
        replay = await client.lookup('s2', 'saved-key')
        assert replay == reply
        assert calls[1][2] == 'saved-key' and calls[1][1]['latest_acceptable_delivery_at']


async def test_legacy_reserve_replay_keeps_original_timezone_string_in_seller_fingerprint():
    # Old accepted payloads can retain a non-UTC offset. Normalizing it on upgrade
    # would alter C's request hash for an already-issued key, even for the same instant.
    from app.clients.reservations import reservation_body
    line = OrderLine(line_id='legacy-line', part_id='legacy-part', quantity=1,
                     needed_by='2030-01-02T12:00:00-08:00')
    body = reservation_body('old-order', line)
    assert body['needed_by'] == '2030-01-02T12:00:00-08:00'
    stored = line.model_dump(mode='json', exclude_none=True)
    restarted = OrderLine.model_validate(stored)
    assert reservation_body('old-order', restarted) == body
    assert wire.ReservationRequest(**body).model_dump(mode='json')['needed_by'] == body['needed_by']
