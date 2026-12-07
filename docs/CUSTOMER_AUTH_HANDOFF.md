# PartStream customer social authentication

Wendy's expanded contribution, coordinating A's API with Vignesh and shared proxy
and deployment with Alicia. Built on main `f6464fb`, preserving #26/#27 VM evidence.
Google is the first configured provider. Facebook and LinkedIn OIDC are supported
by the provider allowlist but require separate provider-account setup and testing.

## Customer behavior

Browsing, catalog search and cart building stay public. Checkout asks for real
sign-in and preserves the cart. The return from login never automatically submits
an order. Authenticated orders belong to the verified customer. Other customers
and legacy anonymous orders return 404; legacy orders are never silently claimed.
Recent browser IDs are scoped by user, and logout clears visible tracking. Cart
contents remain shared on this browser; this is not an account-synced private cart.

Auth defaults off to preserve the existing anonymous demo/acceptance workflow.
Enabling it changes the API access requirements. Run the old VM acceptance suite
with auth off, or extend it for real authenticated sessions. Disabling auth does
not expose already owned orders. The migration does not delete existing data.

## Authentication and ownership boundary

1. `GET /auth/login/google` creates a ten-minute database login flow, generates
   PKCE S256 on the server, and sets an HttpOnly/SameSite=Lax browser binding cookie.
2. Supabase redirects to Google. The provider returns to the hosted HTTPS URL
   `https://<project-ref>.supabase.co/auth/v1/callback`. Supabase then returns an
   authorization code to PartStream's separately allowlisted `/auth/callback`.
3. A atomically consumes the bound flow and exchanges the code with Supabase over
   HTTPS. It independently calls `/auth/v1/user` with the returned access token.
   Browser assertions and unverified JWT profiles are not trusted.
4. A creates an opaque random local session cookie. Only its SHA-256 hash is
   stored in A's database. Provider access/refresh tokens are not stored in the
   browser, cookies, application database or Kafka. No service-role key is needed.
5. Sessions survive API restarts and expire within one hour by default, bounded
   by the returned access-token lifetime. Logout revokes this local session; it
   does not sign the user out of Google. Provider-wide revocation is not rechecked
   on every request; the bounded local session expires independently.
6. POST requires the session, exact configured Origin and session-specific
   X-CSRF-Token. GET `/auth/session` supplies display name, stable Supabase user ID
   and CSRF token, with no-store caching. The CSRF token is not a login bearer token.
7. A stores nullable `orders.owner_id` atomically with order acceptance. Request
   idempotency keys are scoped per customer; the Kafka `order.created` contract
   remains unchanged and contains no added identity. A checks ownership before D
   is contacted for tracking.

The catch-all remains **order:8001**, which serves the UI and `/auth/*`. There is
no frontend container. `/api/status/*` now goes through A (strip `/api`) before the
internal tracker at `ORDER_TRACKER_BASE_URL=http://tracker:8004`. Leaving a direct
public route to D would bypass ownership. No new public ports are added. Caddy
skips `/auth/*` access logs to avoid logging callback codes; the image already
disables uvicorn access logs. Additional proxies/tracing must also avoid logging
codes, tokens, cookies and auth response bodies.

## Provider configuration

Google OAuth Web client: its authorized redirect URI is the Supabase **HTTPS**
callback, not PartStream's HTTP origin. The client ID/secret stay in Supabase's
Google provider settings. This implementation uses the server redirect flow,
not browser Google One Tap or GIS. Keep nonce skipping off.

Supabase URL Configuration for local rehearsal:
- Site URL: `http://localhost:8080`
- Redirect allowlist: `http://localhost:8080/auth/callback`

Use that exact host/port in the browser; localhost and 127.0.0.1 differ. Google
Auth Platform > Audience controls test accounts. Provider consent/browser cookies
must still be verified with an actual login. Supabase Data API can remain off.
Existing PartStream databases continue to store application data.

Only enable Facebook after creating its developer app, configuring the hosted
Supabase HTTPS callback and profile/email permissions, and enabling the Supabase
provider. Set `ORDER_AUTH_PROVIDERS=google,facebook`. Development-mode login is
limited to authorized app-role users; broader access can require Meta setup/review.
LinkedIn OIDC can be configured separately and enabled as `linkedin_oidc`.
Neither additional provider has been verified by this change.

## Configuration and local rollout

The API reads ORDER-prefixed variables from its existing environment. A public
project URL and publishable key are sufficient; never put the Google client
secret or a Supabase secret/service-role key into the frontend or repository.

The handoff's `local-auth.override.yml` supplies the user's public project config
only to the local order service. It adds no ports, credentials, mounts or volumes.
Use the existing isolated rehearsal function (`partstream-rehearsal`, infra/.env,
base Compose, port-8080 override and apps profile). From the repository root:

```bash
AUTH_UPDATE=/Users/wendynguyen/Desktop/273-Project/PartStream_Auth_Update
pstream -f "$AUTH_UPDATE/local-auth.override.yml" build order order-migrate
pstream -f "$AUTH_UPDATE/local-auth.override.yml" run --rm order-migrate
pstream exec -T proxy caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
pstream -f "$AUTH_UPDATE/local-auth.override.yml" up -d --no-deps --force-recreate order
pstream restart proxy
curl -fsS http://localhost:8080/auth/session
```

The session response should show enabled true, Google, and user null before login.
Keep the auth override when recreating the local order service. The new migration
must complete before the API starts. There is no automatic API schema creation.
Do not reset databases, volumes, Kafka offsets or seller seeds for authentication.
Existing anonymous orders remain stored and can be viewed again in the auth-off
legacy rehearsal. They are not assigned to the first person who logs in.

## HTTP demonstration limitation

The provider and Supabase portions use HTTPS, but PartStream's HTTP connection
is still unencrypted and can be tampered with, including session theft. PKCE and
HttpOnly do not fix transport security. This is a demonstration configuration;
real customer traffic requires HTTPS throughout. HTTPS automatically enables
Secure cookies in this implementation.

The public HTTP VM needs explicit `ORDER_AUTH_ALLOW_INSECURE_HTTP=true`,
`ORDER_AUTH_PUBLIC_URL=http://136.66.25.184`, and the exact
`http://136.66.25.184/auth/callback` allowlisted in Supabase. The code refuses
public HTTP auth without that explicit demo setting. Alicia should coordinate
deployment of the API, migration, proxy and flag after local acceptance. This
package does not access or deploy to the VM.

## Verification and evidence

Automated checks exercise the actual API and database with mocked provider and
tracker replies: PKCE binding/replay, remote verified identity, denied/expired
login, failed token/user checks, forged sessions, CSRF, cross-account ownership,
customer-scoped idempotency, unchanged Kafka identity payload, logout/replayed
cookie, expiry, restart persistence, old-order handling, auth-off ownership,
provider allowlist and additive migrations. DOM tests check the real UI scripts,
public cart/login gates, CSRF headers, logout clearing, retained cart on return,
no auto-submission, escaped names and fail-closed auth outages.

```bash
cd services/order
python -m pip install -r requirements-dev.txt
python -m pytest -q
node --test tests/test_customer_ui.cjs
# Install jsdom outside the repo, as with the earlier UI checks:
NODE_PATH=/path/to/node_modules node --test tests/test_customer_dom.cjs tests/test_auth_dom.cjs
```

Real acceptance still required on the user's local stack:
1. Browse and build a cart while signed out; submission opens login without a POST.
2. Complete actual Google consent; return signed in with the same cart.
3. Review/submit, confirm real order ID and seller reservation through B/C/D.
4. Submit a second order and verify independent tracking.
5. Sign out; private tracking disappears and protected APIs reject unauthenticated calls.
6. Sign in with a second account; the first account's order returns 404.
7. Check the layout on desktop and mobile. DOM tests do not verify rendered layout.

Browser rendering and real Google consent were not completed in the agent's
workspace. Passing automated tests is not proof of a real Google or cloud login.

References: Supabase social Google/Facebook guides, redirect URL guide, PKCE flow
guide, auth-getuser reference, and supabase/auth openapi.yaml; Caddy log_skip docs.
