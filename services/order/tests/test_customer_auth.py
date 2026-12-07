"""Actual API/database checks; only the identity provider and tracker are mocked."""
import base64
import hashlib
import json
from datetime import timedelta
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from sqlalchemy import select, update

from app.auth import FLOW_COOKIE, SESSION_COOKIE, digest, now
from app.config import Settings
from app.db import create_tables, make_engine
from app.main import create_app
from app.models import CustomerSession, LoginFlow, OutboxEvent

ALICE = "11111111-1111-4111-8111-111111111111"
BOB = "22222222-2222-4222-8222-222222222222"
ORIGIN = "http://localhost:8080"


def body():
    return {"lines": [{"part_id": "PART-0005", "quantity": 1,
                       "needed_by": (now()+timedelta(days=7)).isoformat()}]}


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=ORIGIN)


@pytest.fixture
async def harness(tmp_path):
    settings = Settings(_env_file=None, database_url=f"sqlite+aiosqlite:///{tmp_path / 'auth.db'}",
                        auth_enabled=True, auth_public_url=ORIGIN,
                        supabase_url="https://identity.example", supabase_publishable_key="sb_publishable_test")
    engine = make_engine(settings.database_url.get_secret_value())
    await create_tables(engine)
    await engine.dispose()
    app = create_app(settings)
    calls, mode = [], {"token_failure": False, "identity_failure": False}

    def upstream(request):
        calls.append(request)
        if request.url.path == "/auth/v1/token":
            payload = json.loads(request.content)
            assert request.url.params["grant_type"] == "pkce"
            assert request.headers["apikey"] == "sb_publishable_test"
            assert len(payload["code_verifier"]) >= 43
            if mode["token_failure"]:
                return httpx.Response(400, json={"error": "secret-provider-details"})
            return httpx.Response(200, json={"access_token": payload["auth_code"], "expires_in": 3600,
                                           "user": {"id": BOB, "user_metadata": {"name": "Untrusted"}}})
        if request.url.path == "/auth/v1/user":
            if mode["identity_failure"]:
                return httpx.Response(401, json={"error": "invalid token"})
            uid = request.headers["authorization"].split()[-1]
            return httpx.Response(200, json={"id": uid, "user_metadata": {"name": "Alice" if uid==ALICE else "Bob"}})
        if request.url.path.startswith("/status/orders/"):
            return httpx.Response(200, json={"order_id": request.url.path.split("/")[-1], "status": "RESERVED", "lines": []})
        raise AssertionError(str(request.url))
    async with app.router.lifespan_context(app):
        await app.state.auth_http.aclose()
        app.state.auth_http = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        yield app, settings, calls, mode


async def sign_in(c, uid=ALICE):
    assert (await c.get("/auth/login/google")).status_code == 303
    response = await c.get("/auth/callback", params={"code": uid})
    assert "auth=success" in response.headers["location"]
    info = (await c.get("/auth/session")).json()
    assert info["user"]["id"] == uid
    return {"Origin": ORIGIN, "X-CSRF-Token": info["csrf_token"], "Idempotency-Key": "same-key"}


async def test_public_browsing_but_private_apis_and_forged_cookie_rejected(harness):
    app, _, calls, _ = harness
    async with client(app) as c:
        for path in ["/", "/assets/catalog.json", "/assets/auth.js"]:
            assert (await c.get(path)).status_code == 200
        assert (await c.get("/auth/session")).json()["user"] is None
        assert (await c.post("/orders", json=body())).status_code == 401
        c.cookies.set(SESSION_COOKIE, "x"*43)
        for path in ["/orders/ord-guessed", "/status/orders/ord-guessed"]:
            assert (await c.get(path)).status_code == 401
    assert not calls


async def test_pkce_binding_single_use_and_remote_verified_identity(harness):
    app, _, calls, _ = harness
    async with client(app) as c:
        login = await c.get("/auth/login/google")
        binding = c.cookies[FLOW_COOKIE]
        async with app.state.sessions() as db:
            flow = await db.get(LoginFlow, digest(binding))
            challenge = base64.urlsafe_b64encode(hashlib.sha256(flow.verifier.encode()).digest()).decode().rstrip("=")
        query = parse_qs(urlsplit(login.headers["location"]).query)
        assert query["code_challenge"] == [challenge]
        assert query["code_challenge_method"] == ["s256"]
        assert query["redirect_to"] == [ORIGIN+"/auth/callback"]
        async with client(app) as other:
            assert "auth=retry" in (await other.get("/auth/callback", params={"code": ALICE})).headers["location"]
        assert not calls
        response = await c.get("/auth/callback", params={"code": ALICE})
        assert "auth=success" in response.headers["location"]
        assert "HttpOnly" in response.headers["set-cookie"] and "SameSite=lax" in response.headers["set-cookie"]
        info = (await c.get("/auth/session")).json()
        assert info["user"] == {"id": ALICE, "name": "Alice"}
        assert "access_token" not in json.dumps(info)
        count = len(calls)
        c.cookies.set(FLOW_COOKIE, binding, domain="localhost.local", path="/auth")
        assert "auth=retry" in (await c.get("/auth/callback", params={"code": ALICE})).headers["location"]
        assert len(calls) == count


@pytest.mark.parametrize("failure", ["token_failure", "identity_failure", "expired", "denied"])
async def test_invalid_login_never_creates_session(harness, failure):
    app, _, _, mode = harness
    async with client(app) as c:
        await c.get("/auth/login/google")
        if failure in mode:
            mode[failure] = True
        if failure == "expired":
            async with app.state.sessions.begin() as db:
                await db.execute(update(LoginFlow).values(expires_at=now()-timedelta(seconds=1)))
        params = {"error": "access_denied"} if failure=="denied" else {"code": ALICE}
        response = await c.get("/auth/callback", params=params)
        assert "auth=retry" in response.headers["location"]
        assert "secret-provider-details" not in response.text
        assert (await c.get("/auth/session")).json()["user"] is None


async def test_csrf_owner_gate_scoped_idempotency_and_no_pii_in_kafka(harness):
    app, _, calls, _ = harness
    payload = body()
    async with client(app) as alice, client(app) as bob:
        ah = await sign_in(alice)
        for bad in [{}, {**ah,"Origin":"http://evil.example"}, {**ah,"X-CSRF-Token":"bad"}]:
            assert (await alice.post("/orders", json=payload, headers=bad)).status_code == 403
        first = await alice.post("/orders", json=payload, headers=ah)
        replay = await alice.post("/orders", json=payload, headers=ah)
        assert first.status_code == replay.status_code == 202
        oid = first.json()["order_id"]
        assert replay.json()["order_id"] == oid
        bh = await sign_in(bob, BOB)
        count = len(calls)
        for path in [f"/orders/{oid}", f"/status/orders/{oid}"]:
            assert (await bob.get(path)).status_code == 404
        assert len(calls)==count
        assert (await alice.get(f"/orders/{oid}")).status_code == 200
        assert (await alice.get(f"/status/orders/{oid}")).json()["status"] == "RESERVED"
        assert (await bob.post("/orders", json=payload, headers=bh)).json()["order_id"] != oid
        changed = body(); changed["lines"][0]["quantity"] = 2
        assert (await alice.post("/orders", json=changed, headers=ah)).status_code == 409
    async with app.state.sessions() as db:
        events = (await db.scalars(select(OutboxEvent))).all()
        assert len(events)==2
        assert all(ALICE not in json.dumps(e.payload) and BOB not in json.dumps(e.payload) for e in events)


async def test_logout_revokes_cookie_replay_and_expiry_is_checked(harness):
    app, _, _, _ = harness
    async with client(app) as c:
        headers = await sign_in(c); token = c.cookies[SESSION_COOKIE]
        assert (await c.post("/auth/logout")).status_code == 403
        assert (await c.post("/auth/logout", headers=headers)).status_code == 200
        c.cookies.set(SESSION_COOKIE, token, domain="localhost.local", path="/")
        assert (await c.get("/auth/session")).json()["user"] is None
        await sign_in(c)
        async with app.state.sessions.begin() as db:
            await db.execute(update(CustomerSession).values(expires_at=now()-timedelta(seconds=1)))
        assert (await c.get("/auth/session")).json()["user"] is None
        assert (await c.get("/status/orders/ord-guessed")).status_code == 401


async def test_restart_persists_sessions_and_legacy_orders_are_never_claimed(harness):
    app, settings, _, _ = harness
    async with client(app) as c:
        await sign_in(c); token=c.cookies[SESSION_COOKIE]
    restarted = create_app(settings)
    async with restarted.router.lifespan_context(restarted), client(restarted) as c:
        c.cookies.set(SESSION_COOKIE, token)
        assert (await c.get("/auth/session")).json()["user"]["id"]==ALICE
    public = create_app(settings.model_copy(update={"auth_enabled":False}))
    async with public.router.lifespan_context(public), client(public) as c:
        oid=(await c.post("/orders",json=body(),headers={"Idempotency-Key":"legacy"})).json()["order_id"]
    async with client(app) as c:
        await sign_in(c)
        for path in [f"/orders/{oid}",f"/status/orders/{oid}"]:
            assert (await c.get(path)).status_code==404


async def test_disabling_auth_does_not_expose_owned_orders(harness):
    app, settings, _, _=harness
    async with client(app) as c:
        headers=await sign_in(c)
        oid=(await c.post("/orders",json=body(),headers=headers)).json()["order_id"]
    public=create_app(settings.model_copy(update={"auth_enabled":False}))
    async with public.router.lifespan_context(public), client(public) as c:
        for path in [f"/orders/{oid}",f"/status/orders/{oid}"]:
            assert (await c.get(path)).status_code==404


async def test_provider_allowlist_and_new_login_replaces_old_flow(harness):
    app, _, _, _=harness
    async with client(app) as c:
        assert (await c.get("/auth/login/facebook")).status_code==404
        await c.get("/auth/login/google"); old=c.cookies[FLOW_COOKIE]
        await c.get("/auth/login/google")
        async with app.state.sessions() as db:
            assert await db.get(LoginFlow,digest(old)) is None


def test_public_http_requires_explicit_demo_configuration():
    args=dict(_env_file=None,auth_enabled=True,auth_public_url="http://136.66.25.184",
              supabase_url="https://identity.example",supabase_publishable_key="sb_publishable_test")
    with pytest.raises(ValueError,match="INSECURE_HTTP"):
        Settings(**args)
    assert Settings(**args,auth_allow_insecure_http=True).auth_enabled
