"""Supabase social login, server-held PKCE and opaque, revocable local sessions.

HTTP demo mode does not protect browser sessions from network interception.
"""
import base64
import hashlib
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode
from uuid import UUID

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from sqlalchemy import delete

from app.models import CustomerSession, LoginFlow

router = APIRouter(prefix="/auth")
SESSION_COOKIE = "partstream_session"
FLOW_COOKIE = "partstream_login"


def now():
    return datetime.now(timezone.utc)


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def aware(value):
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def private(response):
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


def cookie(response, settings, name, value, seconds, path="/"):
    response.set_cookie(name, value, max_age=seconds, path=path, httponly=True,
                        samesite="lax", secure=settings.auth_public_url.startswith("https://"))


async def current_session(request):
    token = request.cookies.get(SESSION_COOKIE, "")
    if len(token) != 43:
        return None
    async with request.app.state.sessions() as db:
        row = await db.get(CustomerSession, digest(token))
        if row and aware(row.expires_at) > now():
            return row
    return None


async def require_customer(request, mutation=False):
    if not request.app.state.settings.auth_enabled:
        return None
    row = await current_session(request)
    if not row:
        raise HTTPException(401, "Sign in to continue.")
    if mutation and (request.headers.get("origin") != request.app.state.settings.auth_public_url
                     or not secrets.compare_digest(request.headers.get("x-csrf-token", "").encode(), row.csrf_token.encode())):
        raise HTTPException(403, "Refresh this page and try again.")
    return row


def scoped_key(key, user_id):
    if not key or len(key) > 256:
        raise HTTPException(400, "Idempotency-Key is required and must be 1-256 characters")
    return "customer:" + digest(user_id + "\0" + key) if user_id else key


@router.get("/session")
async def session_info(request: Request):
    settings = request.app.state.settings
    row = await current_session(request) if settings.auth_enabled else None
    return private(JSONResponse({"enabled": settings.auth_enabled,
        "providers": settings.providers if settings.auth_enabled else [],
        "user": {"id": row.user_id, "name": row.display_name} if row else None,
        "csrf_token": row.csrf_token if row else None}))


@router.get("/login/{provider}")
async def login(provider: str, request: Request):
    settings = request.app.state.settings
    if not settings.auth_enabled or provider not in settings.providers:
        raise HTTPException(404, "Sign-in provider is not enabled")
    verifier, binding = secrets.token_urlsafe(48), secrets.token_urlsafe(32)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    async with request.app.state.sessions.begin() as db:
        await db.execute(delete(LoginFlow).where(LoginFlow.expires_at <= now()))
        await db.execute(delete(CustomerSession).where(CustomerSession.expires_at <= now()))
        previous = request.cookies.get(FLOW_COOKIE, "")
        if previous:
            await db.execute(delete(LoginFlow).where(LoginFlow.token_hash == digest(previous)))
        db.add(LoginFlow(token_hash=digest(binding), verifier=verifier, expires_at=now()+timedelta(minutes=10)))
    query = urlencode({"provider": provider, "redirect_to": settings.auth_public_url+"/auth/callback",
                       "code_challenge": challenge, "code_challenge_method": "s256"})
    response = private(RedirectResponse(settings.supabase_url+"/auth/v1/authorize?"+query, status_code=303))
    cookie(response, settings, FLOW_COOKIE, binding, 600, "/auth")
    return response


@router.get("/callback")
async def callback(request: Request):
    settings = request.app.state.settings
    if not settings.auth_enabled:
        raise HTTPException(404, "Sign-in is not enabled")

    def finish(result):
        response = private(RedirectResponse(settings.auth_public_url+"/?auth="+result+"#order-builder", status_code=303))
        response.delete_cookie(FLOW_COOKIE, path="/auth")
        return response

    binding = request.cookies.get(FLOW_COOKIE, "")
    if len(binding) != 43:
        return finish("retry")
    # Atomically consume the flow, including across API replicas.
    async with request.app.state.sessions.begin() as db:
        verifier = await db.scalar(delete(LoginFlow).where(LoginFlow.token_hash == digest(binding),
                                   LoginFlow.expires_at > now()).returning(LoginFlow.verifier))
    code = request.query_params.get("code", "")
    if not verifier or not code or len(code)>2048 or "error" in request.query_params:
        return finish("retry")
    try:
        client = request.app.state.auth_http
        headers = {"apikey": settings.supabase_publishable_key}
        result = await client.post(settings.supabase_url+"/auth/v1/token?grant_type=pkce",
                                   headers=headers, json={"auth_code": code, "code_verifier": verifier})
        result.raise_for_status()
        tokens = result.json()
        verified = await client.get(settings.supabase_url+"/auth/v1/user",
                                   headers={**headers, "Authorization": "Bearer "+tokens["access_token"]})
        verified.raise_for_status()
        user = verified.json()
        user_id = str(UUID(user["id"]))
        if user.get("is_anonymous") is True:
            return finish("retry")
        metadata = user.get("user_metadata") or {}
        name = metadata.get("full_name") or metadata.get("name") or "Customer"
        ttl = min(settings.auth_session_seconds, int(tokens["expires_in"]))
        if ttl <= 0:
            return finish("retry")
    except (httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError):
        # Do not leak codes, tokens or provider error bodies into responses/logs.
        return finish("retry")
    token = secrets.token_urlsafe(32)
    async with request.app.state.sessions.begin() as db:
        previous = request.cookies.get(SESSION_COOKIE, "")
        if previous:
            await db.execute(delete(CustomerSession).where(CustomerSession.token_hash == digest(previous)))
        db.add(CustomerSession(token_hash=digest(token), user_id=user_id, display_name=str(name)[:200],
                               csrf_token=secrets.token_urlsafe(32), expires_at=now()+timedelta(seconds=ttl)))
    response = finish("success")
    cookie(response, settings, SESSION_COOKIE, token, ttl)
    return response


@router.post("/logout")
async def logout(request: Request):
    row = await require_customer(request, mutation=True)
    if row:
        async with request.app.state.sessions.begin() as db:
            await db.execute(delete(CustomerSession).where(CustomerSession.token_hash == row.token_hash))
    response = private(JSONResponse({"signed_out": True}))
    response.delete_cookie(SESSION_COOKIE, path="/")
    return response
