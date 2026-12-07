"""Public status gate preserves the tracker's validation and availability contract."""
import secrets
from datetime import timedelta
from urllib.parse import quote

import httpx
import pytest

from app.auth import SESSION_COOKIE, digest, now
from app.config import Settings
from app.db import create_tables, make_engine
from app.main import create_app
from app.models import CustomerSession, Order


@pytest.fixture(params=[False, True], ids=["auth-off", "auth-on"])
async def gateway(request, tmp_path):
    enabled = request.param
    settings = Settings(_env_file=None, database_url=f"sqlite+aiosqlite:///{tmp_path/'gateway.db'}",
                        auth_enabled=enabled, auth_public_url="http://localhost:8080",
                        supabase_url="https://identity.example", supabase_publishable_key="sb_publishable_test")
    engine = make_engine(settings.database_url.get_secret_value())
    await create_tables(engine)
    await engine.dispose()
    app = create_app(settings)
    token = secrets.token_urlsafe(32)
    calls, upstream = [], {"status": 200, "body": {"status": "RESERVED"}, "headers": {}}

    def tracker(request):
        calls.append(request)
        if upstream.get("timeout"):
            raise httpx.ReadTimeout("tracker timeout", request=request)
        if upstream.get("invalid_json"):
            return httpx.Response(200, text="not JSON")
        return httpx.Response(upstream["status"], json=upstream["body"], headers=upstream["headers"])

    async with app.router.lifespan_context(app):
        await app.state.auth_http.aclose()
        app.state.auth_http = httpx.AsyncClient(transport=httpx.MockTransport(tracker))
        async with app.state.sessions.begin() as db:
            db.add(CustomerSession(token_hash=digest(token), user_id="owner", display_name="Owner",
                                   csrf_token="test-csrf", expires_at=now()+timedelta(hours=1)))
            for oid, uid in [("ord-owner_1.:a", "owner"), ("ord-other", "another-customer")]:
                db.add(Order(order_id=oid, idempotency_key=oid, request_fingerprint="fp",
                             status="PROCESSING", payload={}, created_at=now(), owner_id=uid if enabled else None))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://localhost:8080") as client:
            if enabled:
                client.cookies.set(SESSION_COOKIE, token)
            yield client, calls, upstream, enabled


@pytest.mark.parametrize("oid", ["bad id", "bad?id", "bad#id", "bad%id", "bad+id", "é", "a"*129])
async def test_malformed_id_returns_400_without_contacting_tracker(gateway, oid):
    client, calls, _, _ = gateway
    response = await client.get("/status/orders/"+quote(oid, safe=""))
    assert response.status_code == 400
    assert response.json()["code"] == "INVALID_ORDER_ID"
    assert response.headers["cache-control"] == "no-store"
    assert not calls


@pytest.mark.parametrize("status,body,headers", [
    (200, {"order_id": "ord-owner_1.:a", "status": "RESERVED"}, {}),
    (400, {"code": "INVALID_ORDER_ID", "message": "Invalid order ID."}, {}),
    (404, {"code": "ORDER_NOT_YET_VISIBLE", "retry_after_seconds": 2}, {"Retry-After": "2"}),
    (503, {"code": "STATUS_UNAVAILABLE", "retry_after_seconds": 5}, {"Retry-After": "5"}),
])
async def test_expected_tracker_responses_are_preserved(gateway, status, body, headers):
    client, calls, upstream, _ = gateway
    upstream.update(status=status, body=body, headers=headers)
    response = await client.get("/status/orders/ord-owner_1.:a")
    assert response.status_code == status
    assert response.json() == body
    assert len(calls) == 1
    if headers:
        assert response.headers["retry-after"] == headers["Retry-After"]


@pytest.mark.parametrize("failure", ["timeout", "invalid_json", "server_error"])
async def test_real_upstream_failures_remain_503(gateway, failure):
    client, _, upstream, _ = gateway
    upstream[failure] = True
    if failure == "server_error":
        upstream["status"] = 500
    response = await client.get("/status/orders/ord-owner_1.:a")
    assert response.status_code == 503


async def test_owner_gate_is_not_bypassed(gateway):
    client, calls, _, enabled = gateway
    if not enabled:
        return
    assert (await client.get("/status/orders/ord-other")).status_code == 404
    client.cookies.clear()
    assert (await client.get("/status/orders/ord-owner_1.:a")).status_code == 401
    assert not calls
