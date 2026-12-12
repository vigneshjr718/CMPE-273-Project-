# PartStream / ApexParts

### Compare repair-part suppliers on price and delivery

**CMPE 273 — Enterprise Distributed Systems · Fall 2026 · Section 01**

**San José State University · Instructor: Rakesh Ranjan**

**Team:** Soumya Atluri · Vignesh Jetty Ravi · Wendy Nguyen · Alicia Kim

## What PartStream is

PartStream helps body shops and people repairing their own vehicles source several
collision-repair parts at once. It asks five supplier services for stock, price and
delivery estimates, reserves the stock, and tracks every line in one order view. An urgent part
can come from a fast supplier while a part needed later comes from a cheaper one. The supplier
data is **simulated**: it is stored in and served by live services, but the parts, prices and
delivery times are sample data. There is no AI model, no verified vehicle fitment, and no real
shipping guarantee. Delivery dates are estimates from the simulated suppliers.

When a supplier is slow or an operation has an uncertain outcome, the coordinator saves the
evidence and follows bounded recovery rules. A timeout does not prove that a reservation
failed. Replacement requires a confirmed cancellation and a durable fence, so the original
operation can never reserve or deliver later. If safe recovery is not possible, the system
shows that outcome instead of promising success or retrying forever.

### What is on `main` today, and what is pending

| Feature | Status |
|---|---|
| Public catalog page, multi-part order form, order tracking page | On `main`. The page's catalog is a static file (`services/order/web/catalog.json`) that is out of date with the sellers' part names |
| Placing an order on `main` | Needs a one-line seller setting until PR #33 merges (see step 3) |
| Supplier stock, **price** and delivery estimate per quote; price-checked reservations | On `main` (sellers, PR #31) |
| Coordinator picks a seller per line by **earliest delivery** before the needed-by date | On `main` |
| Optional Google sign-in and per-customer order ownership | On `main`, off by default |
| **Sourcing flow:** live catalog API, **Compare price & delivery** (three plans, plus a custom one), confirm a plan, order history | **Available after PRs #32/#33 merge** (order service: Vignesh; UI and coordinator: Wendy) |
| Tracker shows approved terms, actual price and "action required" for changed plans | Available after PR #34 merges (Alicia) |
| `deploy.sh` backs up before migrations and checks the coordinator relay | Available after PR #35 merges (Alicia) |

## Architecture

Every request from outside goes through one Caddy proxy. Services talk to each other over
HTTP on an internal Docker network, and pass events through Kafka. Each service has its own
PostgreSQL database and role.

| Service (compose name) | Internal port | Owner | What it does |
|---|---|---|---|
| `proxy` (Caddy) | 80 → host `PUBLIC_HTTP_PORT` | Alicia (D) | The only published port. Sends everything to `order`. Routes: [infra/proxy/Caddyfile](infra/proxy/Caddyfile) |
| `order` | 8001 | Vignesh (A); web UI and sign-in: Wendy | Web page, `POST /api/orders`, sign-in, and the ownership check in front of the tracker |
| `coordinator`, `coordinator-intake`, `coordinator-worker`, `coordinator-relay` | 8002 (API only) | Wendy (B) | Reads `order.created`, gets quotes, reserves, recovers, polls delivery, and publishes `workflow.events` |
| `seller-1` … `seller-5` | 8101 … 8105 | Soumya (C) | Five simulated suppliers: one codebase, five configs, five databases |
| `tracker` | 8004 | Alicia (D) | Reads both topics and serves the customer status view |
| `postgres` (16), `kafka` (4.1, KRaft) | 5432, 9092 | Alicia (D) | Data stores. Databases: `order_db`, `coordinator_db`, `tracker_db`, `seller1_db` … `seller5_db` |

One-shot jobs run before the apps start and then exit:
- `db-init` creates roles and databases from [infra/db-init/](infra/db-init/) on **every** start; it is idempotent.
- `kafka-init` creates the topics.
- `order-migrate` and `coordinator-migrate` apply Alembic migrations.
- Sellers and the tracker apply their own migrations when they start.

Kafka topics ([contracts/events/topics.md](contracts/events/topics.md)):
- `order.created`: the order service publishes it and the coordinator and tracker read it.
- `workflow.events`: the coordinator publishes it and the tracker reads it.

Both are keyed by `order_id`.

### Components and ownership

| Package | Owner | Responsibility |
|---|---|---|
| A · Order Service | Vignesh | Accept orders durably, validate inputs, retain order/line IDs, and publish creation events through an outbox. Vignesh supplied the initial customer form and lookup UI. |
| B · Coordinator | Wendy | Consume orders, compare seller quotes, manage reservations, reconcile uncertain outcomes, poll delivery, and safely replace affected reservations. |
| Customer interface · expanded contribution | Wendy | Public catalog browsing/search, multi-part order building, confirmation, readable tracking and interaction improvements, building on A's initial form and existing APIs. |
| C · Five seller instances | Soumya | Provide quotes, protect inventory, handle idempotent reservations, and retain cancellation/fencing evidence. One codebase runs with five configurations and separate databases. |
| D · Tracker, Status API and infrastructure | Alicia | Project Kafka events into customer status; integrate Compose, proxy routing, and cloud deployment. |
| Customer authentication · expanded contribution | Wendy | Supabase social OAuth, server-held PKCE, expiring/revocable sessions, CSRF checks and order ownership; coordinate Order API with Vignesh and shared deployment with Alicia. |

### Request flow

This is the logical application flow. Solid arrows show HTTP requests, dashed arrows
show Kafka event publication/consumption. Responses return to the requesting caller.
Storage and deployment boundaries are detailed in [Architecture](docs/ARCHITECTURE.md).

```mermaid
flowchart TD
    Browser["Customer browser"]
    subgraph Runtime["Application runtime · internal service network"]
        Proxy["Public proxy · port 80"]
        Order["A · Order Service and landing page"]
        Kafka["Kafka · order.created and workflow.events"]
        Coordinator["B · Intake, workflow worker and outbox relay"]
        Sellers["C · Seller instances 1–5"]
        Tracker["D · Tracker and Status API"]
        Proxy -->|"1 · Submit order"| Order
        Order -.->|"2 · Publish order"| Kafka
        Kafka -.->|"3 · Accept order"| Coordinator
        Coordinator -->|"4 · Seller calls"| Sellers
        Coordinator -.->|"5 · Publish updates"| Kafka
        Kafka -.->|"6 · Project status"| Tracker
        Proxy -->|"7 · Customer status gate"| Order
        Order -->|"Read internal status"| Tracker
    end
    Browser -->|"Use application"| Proxy
```

1. The browser submits `POST /api/orders`; the proxy forwards to A's `/orders`.
   A commits the order and its creation outbox event before returning acceptance.
2. A's publisher sends the saved event to `order.created`, using `order_id` as the key.
3. B atomically stores the workflow, inbox record, initial outbox event, and durable
   job before committing the Kafka offset. Intake does not contact sellers.
4. B's separate worker queries sellers concurrently and attempts reservations with
   selected sellers. It persists attempt keys before writes, polls delivery, and
   reconciles uncertainty. Sellers do not publish Kafka events in this version.
5. Workflow changes and their outbox events commit together. B's relay publishes
   saved events, retaining event IDs and per-order state versions on replay.
6. D consumes both topics and builds a persistent status projection. Topics can
   arrive in different orders; creation must not reset newer workflow progress.
7. The UI polls `GET /api/status/orders/{order_id}` through the proxy and A's ownership gate to D's
   internal `/status/orders/{order_id}`. Status is eventually consistent; the agreed UI
   behavior treats `404 ORDER_NOT_YET_VISIBLE` as processing and stops polling
   when `flags.terminal` is true.

For the coordinator's numbered lost-response and safe-replacement diagrams, see
[Coordinator recovery](docs/COORDINATOR_RECOVERY.md).

### Reliability and persistent state

- PostgreSQL stores authoritative orders, workflows, inventory, and tracker state
  in separate service databases. Kafka retains events and consumer offsets.
- Named Docker volumes preserve PostgreSQL and Kafka files across container
  replacement. A volume is not a backup and does not guarantee host availability.
- Transactional outboxes bridge database changes and Kafka publication. Delivery
  is at least once; consumers must tolerate duplicates. This is not an end-to-end
  exactly-once claim.
- B commits intake offsets after its database transaction and recognizes duplicate
  event IDs and duplicate order IDs with matching business data.
- Unknown reservation outcomes reuse the saved operation key during reconciliation.
  A new replacement attempt requires validated terminal fencing of its predecessor.
- Work schedules and retry budgets survive worker restarts. Exhaustion remains
  visible for investigation; failure does not imply automatic replacement is safe.

## Run it locally: from clone to first order

Run every command from the repository root in a **bash** shell. On Windows, use **Git Bash**
(installed with Git for Windows) or a WSL terminal, not PowerShell or cmd.

### 1. Prerequisites

| Need | Version / size | Check |
|---|---|---|
| Docker with Compose v2 | Engine 24+ and **Compose 2.24 or newer**. The compose file uses `env_file: required:`, which needs 2.24 | `docker compose version` |
| Memory for Docker | About 1.5–2.5 GB while running (measured 2.3 GiB on the VM; Kafka about 1 GB). Give Docker at least **4 GB**. A machine with 8 GB of RAM is comfortable | Docker Desktop → Settings → Resources |
| Disk | About 3 GB for images | |
| git, openssl, curl | any recent version | `git --version`, `openssl version`, `curl --version` |
| Python 3.12 and Node 18+ | only for running the tests (section "Tests") | |

OS notes:
- **macOS:** Docker Desktop (Apple silicon or Intel). openssl and curl are already installed.
- **Windows:** Docker Desktop with the WSL 2 backend, plus Git for Windows. Git Bash includes
  openssl and curl. Before running commands that contain container paths in Git Bash, run
  `export MSYS_NO_PATHCONV=1`; otherwise Git Bash rewrites paths like `/opt/kafka/...`.
  A Windows checkout converts line endings to CRLF. The init scripts strip them, so that is fine.
- **Linux:** Docker Engine plus the compose plugin. Add your user to the `docker` group, or prefix
  the `docker` commands with `sudo`.

### 2. Clone

The repository name ends with a hyphen. Keep it in both the URL and the folder name:

```bash
git clone https://github.com/vigneshjr718/CMPE-273-Project-.git
cd CMPE-273-Project-
```

### 3. Configure `infra/.env`

`infra/.env` holds every password and setting. It is git-ignored: never commit it.

```bash
cp infra/.env.example infra/.env
for v in POSTGRES_PASSWORD ORDER_DB_PASSWORD COORDINATOR_DB_PASSWORD TRACKER_DB_PASSWORD \
         SELLER1_DB_PASSWORD SELLER2_DB_PASSWORD SELLER3_DB_PASSWORD SELLER4_DB_PASSWORD \
         SELLER5_DB_PASSWORD SELLER_ADMIN_TOKEN; do
  sed -i.bak "s/^$v=.*/$v=$(openssl rand -hex 16)/" infra/.env
done
rm infra/.env.bak
grep -c local_only infra/.env   # prints 0: no placeholder passwords left
```

- Use hex values (`openssl rand -hex 16`) because the passwords go into database URLs.
- `POSTGRES_PASSWORD` is applied only when the Postgres volume is **first created**. Changing it
  later does not change the database. See "Troubleshooting".
- **Port:** the app is served on `PUBLIC_HTTP_PORT` (default 80). If port 80 is taken, or you
  prefer not to use it, pick another. The rest of this guide uses `$URL`:
  ```bash
  sed -i.bak 's/^PUBLIC_HTTP_PORT=.*/PUBLIC_HTTP_PORT=8080/' infra/.env && rm infra/.env.bak
  URL=http://localhost:8080      # or URL=http://localhost if you keep port 80
  ```

**Required on `main` until PR #33 merges:** the sellers (PR #31) add price fields to every quote,
and the coordinator on `main` rejects quotes with fields it doesn't know. Without the next line,
every order ends in `RECONCILIATION_REQUIRED` with reason `QUOTES_UNAVAILABLE`. The setting turns
the new fields off. It changes tracked files locally, so don't commit it; undo it with
`git checkout -- services/seller/config` once #33 is on `main`.

```bash
for n in 1 2 3 4 5; do echo "QUOTE_PRICE_FIELDS=false" >> services/seller/config/seller-$n.env; done
```

**Customer sign-in is off by default** (`ORDER_AUTH_ENABLED=false`). For a quick local try,
leave it off: you can then place and track orders without logging in. To turn on Google
sign-in, see [Customer sign-in](#customer-sign-in-google-via-supabase) below.

### 4. Build and start

```bash
C="docker compose -f infra/docker-compose.yml --profile apps"
$C build                                                     # first time: several minutes
$C run --rm coordinator-intake python -m app.tools.consume_orders --bootstrap-earliest
$C up -d --wait
```

- `build` builds the images for the order service, coordinator, sellers and tracker.
- The `run` line is needed **once per fresh data volume**. It starts the infrastructure and the
  one-shot jobs (Postgres, Kafka, `db-init`, `kafka-init`, `coordinator-migrate`). It then sets
  the coordinator's Kafka starting position, because the coordinator never guesses where to
  start reading. If you skip it, `coordinator-intake` keeps restarting with
  `NoOffsetForPartitionError`. Never run it again on a volume that already has orders
  ([runbook](docs/runbook.md#coordinator-first-start-once-per-new-consumer-group)).
- `up -d --wait` starts everything. The apps wait for healthy Postgres, a finished `db-init` and
  `kafka-init`, and their migrations. The command returns once every service with a healthcheck
  is healthy.

**How long:** measured on a Windows laptop (Docker Desktop, 8 CPUs, 8 GB for Docker) that was
also running another stack. From `git clone` to all services healthy took **about 8 minutes**:
- `build`: 41 s, with base images and Python packages already cached. Allow a few more minutes on
  a machine that has never pulled them.
- the bootstrap `run`: about 4 minutes, mostly Postgres and Kafka starting for the first time;
- `up --wait`: about 3 minutes.

A later `$C up -d --wait` on existing volumes took under 2 minutes.

**Shell variable:** `C` only exists in this terminal. In a new terminal, set it again (and `URL`).

**Faster inner loop for developers:** add `-f infra/docker-compose.dev.yml` after the first
`-f`. It also publishes Postgres (5432), Kafka (9092) and every API (8001, 8002, 8004,
8101–8105) on `127.0.0.1`, so you can open `/docs` pages and run DB tests. Those ports must be
free. Never use it on the cloud VM.

### 5. Check that everything is up

```bash
$C ps -a          # every long-running service "Up" and, where it has a check, "(healthy)";
                  # db-init, kafka-init, order-migrate, coordinator-migrate "Exited (0)"
curl -s $URL/health; echo     # through the proxy: {"service":"order","status":"alive"}
curl -s $URL/ready;  echo     # {"service":"order","status":"ready"}
```

Internal health and readiness, from inside the network (the API ports are not published):

```bash
for s in order:8001 coordinator:8002 tracker:8004 seller-1:8101 seller-2:8102 \
         seller-3:8103 seller-4:8104 seller-5:8105; do
  for p in health ready; do
    printf '%-12s /%-6s ' "${s%%:*}" "$p"
    $C exec -T "${s%%:*}" python -c "import sys,urllib.request as u
try: print(u.urlopen(sys.argv[1], timeout=3).read().decode()[:110])
except Exception as e: print(getattr(e,'code',e))" "http://localhost:${s##*:}/$p"
  done
done
```

- Every `/health` should answer. `/ready` exists on order, coordinator and tracker; sellers
  answer 404 there, which is expected.
- The tracker's `/ready` also checks that its migrations are at the expected revision and that its
  Kafka consumer is running.
- `coordinator-intake`, `coordinator-worker` and `coordinator-relay` have no HTTP port. Check them
  with `$C ps` (Up, not Restarting) and `$C logs --tail=20 coordinator-relay`.

### 6. Sample data (sellers)

Each seller fills its own database with reproducible sample inventory **when it starts**, using a
fixed seed (`SEED_BASE` in [services/seller/config/](services/seller/config/)). It inserts only
rows that are missing, and refreshes part names and categories. Stock, prices and reservations are
never reset, so a restart or redeploy keeps live data. The catalog has 40 collision-repair parts
(`PART-0001`…`PART-0040`) and a front-end repair story (`PART-0041`…`PART-0044`), described
with expected comparison results in [services/seller/SCENARIOS.md](services/seller/SCENARIOS.md).

You do not need to run anything. To run the same seed explicitly (same rules: missing rows only):

```bash
for n in 1 2 3 4 5; do $C exec -T seller-$n python -m seed.generate_seed --apply; done
$C exec -T seller-1 python -m seed.generate_seed --print | head -15    # look, no DB change
```

Resetting stock is for throwaway test databases only. See "Resetting a TEST database only" in
[SCENARIOS.md](services/seller/SCENARIOS.md#resetting-a-test-database-only).

### 7. Place your first order

**In the browser:** open `$URL` (for example <http://localhost:8080/>).
1. Search or browse the catalog, then add one or more parts to the order. On `main`, the page's
   catalog is an older static list: its part names differ from the sellers' current names, and it
   doesn't include the repair-story parts `PART-0041`…`PART-0044`. The part IDs still work.
2. For each line, set a quantity and a needed-by date a few days ahead.
3. Submit. The page shows a tracking ID and then each line's status. Within a few seconds the
   lines go from *accepted/processing* to **RESERVED** with a seller and an estimated delivery.

**With the API instead** (sign-in off):

```bash
curl -s -X POST $URL/api/orders \
  -H 'Content-Type: application/json' -H "Idempotency-Key: first-order-$(date +%s)" \
  -d '{"lines":[{"part_id":"PART-0041","quantity":1,"needed_by":"2030-01-15T17:00:00Z"},
               {"part_id":"PART-0043","quantity":2,"needed_by":"2030-01-15T17:00:00Z"}]}'; echo
```

The reply is `202` with `"order_id": "ord-…"`. Read its status, repeating for a few seconds:

```bash
ORDER=ord-...        # paste the order_id from the reply
curl -s $URL/api/status/orders/$ORDER; echo
```

How to read the status ([contract](contracts/openapi/status-api.yaml),
[tracker guide](services/tracker/README.md)):
- `404 ORDER_NOT_YET_VISIBLE` right after submitting means "still processing": the tracker has
  not seen the order yet.
- Top-level `status`: the order as a whole, e.g. `ACCEPTED` → `PENDING` → `RESERVED`, and later
  `DELIVERED`. `UNFULFILLED` means no seller could safely fill a line.
- `lines[].status`, `lines[].selected_seller` (seller, estimated delivery, delivery status) and
  `lines[].attempts` show what happened per line, including retries and replacements.
- `flags.pending` means work is still in progress: keep polling. `flags.terminal` means the order
  is finished: stop polling.

### 8. Stop, restart, wipe

```bash
$C down          # stop and remove containers; data volumes are kept
$C up -d --wait  # start again later (no bootstrap needed: the volume already has it)
```

> ⚠️ `$C down -v` **permanently deletes** the Postgres and Kafka volumes: every order, workflow,
> inventory row, tracker row, topic and consumer offset. It cannot be undone. After it, the next
> start is a fresh volume again (repeat step 4, including the bootstrap line). Never run it on
> the cloud VM without a verified backup.

## Customer sign-in (Google via Supabase)

Owned by Wendy; details in [docs/CUSTOMER_AUTH_HANDOFF.md](docs/CUSTOMER_AUTH_HANDOFF.md).
Browsing stays public. With sign-in on, placing and tracking orders requires a signed-in
customer, and each order belongs to that customer.

Set these in `infra/.env`. Use names only here: never commit real values.

| Variable | Value |
|---|---|
| `ORDER_AUTH_ENABLED` | `true` |
| `ORDER_AUTH_PROVIDERS` | `google` |
| `ORDER_AUTH_PUBLIC_URL` | The exact origin you open in the browser, without a path: `http://localhost:8080` locally, `http://<STATIC_IP>` on the VM. `localhost` and `127.0.0.1` count as different origins |
| `ORDER_AUTH_ALLOW_INSECURE_HTTP` | `true` only for a non-localhost `http://` origin (the VM demo); not needed for localhost |
| `ORDER_SUPABASE_URL` | `https://<project-ref>.supabase.co` |
| `ORDER_SUPABASE_PUBLISHABLE_KEY` | The Supabase **publishable** key. Never a secret or service-role key |

Provider settings (outside this repo):
- **Supabase → Authentication → URL Configuration:**
  - Site URL = `ORDER_AUTH_PUBLIC_URL`
  - Redirect allowlist = `<ORDER_AUTH_PUBLIC_URL>/auth/callback`, for example `http://localhost:8080/auth/callback`
- **Google Cloud → OAuth client (Web application):** authorized redirect URI =
  `https://<project-ref>.supabase.co/auth/v1/callback`. Enter the Google client ID and secret in
  Supabase's Google provider settings, never in `infra/.env`.

Apply and check:

```bash
$C up -d --wait --force-recreate order proxy
curl -s $URL/auth/session; echo     # "enabled": true and the google provider; user null until you log in
```

## Cloud deployment (GCP VM)

The public deployment is one VM with Docker on a LUKS-encrypted data disk. Only the proxy port
is public. Never put the real IP, keys or passwords in the repository; docs use `<STATIC_IP>`.

- **First-time VM setup:** [infra/cloud/provision.md](infra/cloud/provision.md) covers the VM,
  firewall, encrypted disk, Docker data-root, secrets and the first start.
- **Deploying:** [infra/cloud/deploy.sh](infra/cloud/deploy.sh). On the VM it checks
  `infra/.env`, the encrypted disk and the sign-in settings, then pulls the branch and builds and
  starts the services. It uses only `infra/docker-compose.yml`, never the dev file, and recreates
  the proxy so Caddy loads the current routes.
  ```bash
  infra/cloud/deploy.sh --list                     # what would be deployed
  DEPLOY_BRANCH=main infra/cloud/deploy.sh tracker # one service (plus its dependencies)
  ```
- **Operations:** [docs/runbook.md](docs/runbook.md) covers backups and restore, the coordinator
  first start, reboot checks, the acceptance run and troubleshooting.

Rules for a deploy that changes schemas:
1. **Back up before migrations:** `scripts/backup.sh`. Services migrate their databases when they
   start. After PR #35, `deploy.sh` does this automatically.
2. **Rollout order** (team design agreement §7): sellers and coordinator together
   (the old coordinator rejects the new quote fields), then the tracker, then the order service
   and UI (which start sending new events), then the proxy. Check health between steps.
3. **Rollback:** never roll back code alone without checking that the old code accepts the new
   schema. Options, in order of preference:
   - downgrade a migration that is known to be reversible (tracker: `alembic downgrade` to the
     previous revision, see [services/tracker/README.md](services/tracker/README.md));
   - otherwise restore the backup from step 1 with `scripts/restore.sh` (runbook "Restore").
     Orders placed after that backup are lost.

## Tests

Component tests need no running stack. Run each block from the repository root. The examples use
the macOS/Linux venv path; on Windows (Git Bash) use `py -3.12 -m venv .venv` and
`source .venv/Scripts/activate`.

```bash
# Tracker (D)
cd services/tracker && python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt && python -m pytest -q; deactivate; cd ../..

# Order service (A) + customer UI (B): Python tests, then the UI logic tests (Node 18+)
cd services/order && python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt && python -m pytest -q; deactivate; cd ../..
node --test services/order/tests/test_customer_ui.cjs

# Coordinator (B)
cd services/coordinator && python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt && python -m pytest -q; deactivate; cd ../..

# Sellers (C): unit tests (no DB)
cd services/seller && python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt && python -m pytest -q; deactivate; cd ../..
```

Results from a fresh clone of `main` at `679af99` (Windows, Python 3.12):

| Suite | Result |
|---|---|
| tracker | 47 passed, 3 skipped |
| seller (unit) | 33 passed, 48 skipped (DB tests need `TEST_DATABASE_URL`) |
| order | 48 passed, **1 failed**: `test_web_catalog.py::test_catalog_is_generated_from_c_seed…`. The page's `catalog.json` was not regenerated after the seller names changed in PR #31 |
| coordinator | 250 passed, 28 skipped, **2 failed**: `test_kafka_orders.py::test_ack_is_explicit_next_offset_after_real_database_commit` and `test_workflow_scheduler.py::test_due_scan_bounds_parallel_orders_and_stops_before_queued_jobs`. Both are timing-sensitive and failed in most reruns, on Windows and in a Linux container, while the machine was busy |
| UI logic (node) | 0 failed |

PostgreSQL- and Kafka-backed tests are opt-in; each component guide explains how:
[tracker](services/tracker/README.md), [coordinator](services/coordinator/VERIFICATION.md),
[seller](services/seller/README.md#tests).

**Acceptance run** against a running stack. It needs python3 and docker only. It creates its own
`ACC-*` test parts, and it **restarts containers and restores `tracker_db`**, so don't run it during a demo:

```bash
PARTSTREAM_URL=$URL scripts/acceptance/run.sh normal_order    # one check, about a minute
PARTSTREAM_URL=$URL scripts/acceptance/run.sh                 # all checks, 15-25 minutes
```

It writes evidence to `docs/evidence/acceptance-<UTC stamp>/`. It drives orders without
sign-in, so run it with `ORDER_AUTH_ENABLED=false`. Its checks need working orders, so on `main`
apply the `QUOTE_PRICE_FIELDS` line from step 3 first. On Windows, run it from Git Bash. Some
checks call bash scripts: if they fail, set `PARTSTREAM_BASH` to Git Bash's `bash.exe`, and set
`PYTHON=python` if `python3` is not found.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Bind for 0.0.0.0:80 failed: port is already allocated` | Another program (or another PartStream copy) uses the port. Set `PUBLIC_HTTP_PORT=8080` in `infra/.env`, then `$C up -d --wait`. With the dev file, 5432/9092/8001… must be free too (`POSTGRES_HOST_PORT`, `KAFKA_HOST_PORT`) |
| Two PartStream copies on one machine interfere | The compose network is named `partstream` on purpose, so stacks with different project names still share it and see each other's `postgres`/`kafka`. Run **one** PartStream stack per Docker host: `$C down` the other copy first |
| `coordinator-intake` keeps restarting, `NoOffsetForPartitionError` | The step 4 bootstrap line was skipped on a fresh volume. Run it once, then `$C up -d coordinator-intake` |
| Every order ends in `RECONCILIATION_REQUIRED`, reason `QUOTES_UNAVAILABLE` | The coordinator can't parse the sellers' quotes: apply the `QUOTE_PRICE_FIELDS=false` line from step 3, then `$C up -d --wait seller-1 seller-2 seller-3 seller-4 seller-5`. Orders that already failed stay failed; place a new one |
| Orders stay ACCEPTED/PENDING | `$C ps`: are `coordinator-worker` and `coordinator-relay` Up (not Restarting)? `$C logs --tail=20 coordinator-relay`. `outbox_relay_stopped` means the relay cannot publish, so the tracker never sees updates (coordinator owner: Wendy) |
| `db-init` exits non-zero, no app starts | `$C logs db-init`. `password authentication failed for user "postgres"`: `POSTGRES_PASSWORD` was changed after the volume was created; restore the old value. `variable ... not set`: a `*_DB_PASSWORD` is missing from `infra/.env` |
| `backup.sh`: `cannot write to /mnt/data` (VM) | One-time: `sudo install -d -m 700 -o "$USER" -g "$USER" /mnt/data/backups` (runbook "Backups") |
| A route change in `infra/proxy/Caddyfile` has no effect | Caddy reads the file only at start: `$C up -d --force-recreate proxy` (`deploy.sh` does this) |
| Windows: `docker: command not found`, or containers can't start | Start Docker Desktop and wait until it says "running". WSL 2 must be enabled (`wsl --status`). Run commands in Git Bash or WSL |
| Windows Git Bash: `/opt/kafka/...: no such file` | `export MSYS_NO_PATHCONV=1` |
| `env_file ... required` / unknown key error from compose | Compose older than 2.24: update Docker |

More in the [runbook's troubleshooting table](docs/runbook.md#troubleshooting).

## Known limitations

- **Public HTTP is not encrypted.** The VM serves plain `http://` on port 80; sign-in over HTTP
  needs an explicit demo opt-in. HTTPS needs a domain name (Caddyfile comment shows how).
- **Simulated suppliers.** Parts, stock, prices and delivery times are sample data. There is no
  real shipping, no verified fitment and no AI.
- **Sourcing flow pending:** catalog API, Compare price & delivery, plan confirmation and order
  history arrive with PRs #32/#33. Until then the page's catalog is a static list, and sellers are
  chosen by earliest delivery.
- Status is eventually consistent: it can lag the order by a few seconds.
- One VM, one Postgres, one Kafka broker: no high availability. Backups are on the same disk
  unless copied off (runbook "Backups").

## Scope and evidence

Core scenarios are normal fulfillment, bounded seller failure handling, late-delivery
replacement when safely fenced, duplicate-message handling, and recovery after a
coordinator worker restart. Full application scenarios must be rehearsed against the
integrated runtime, including the customer UI.

| Evidence | Where to find it | What it establishes |
|---|---|---|
| Coordinator tests and controlled demos | [B verification](services/coordinator/VERIFICATION.md) | Recorded component checks; each entry states its database, broker, and seller limitations. |
| Coordinator deployment and B/D checks | [Integration guide](services/coordinator/TRACKER_INTEGRATION.md) | Bootstrap, separate processes, and tracker compatibility instructions. |
| Seller implementation and tests | [Seller guide](services/seller/README.md) | Seller API, configuration, persistence, and test instructions. |
| Tracker implementation and tests | [Tracker guide](services/tracker/README.md) | Projection, Status API, and test instructions. |
| Operational procedures | [Runbook](docs/runbook.md) | Runtime diagnosis and recovery procedures. |
| Cloud acceptance run (D) | [docs/evidence/acceptance-20261207T025101Z](docs/evidence/acceptance-20261207T025101Z/summary.md) | 14/14 checks on the GCP VM through the proxy: normal, multi-seller, invalid input, last-unit race, duplicates, lost reply, slow seller, restart, recreation, backup/restore, tracker replay. |
| Storage encryption benchmark (D) | [Storage analysis §2.5](docs/storage-analysis.md#25-measured-encryption-overhead) | LUKS vs plain disk on the VM: no measurable cost for sequential (bulk) I/O, random reads or pgbench; random 4 KB writes 1.9% slower; synced 8 KB writes 18.6% slower (about +0.6 ms each, 2.47 → 3.03 ms). |

Still to record: the deployed customer sourcing flow, real Google sign-in on the VM, and final
report/demo evidence. B's measured local intake results are in
[benchmarks/coordinator/RESULTS.md](benchmarks/coordinator/RESULTS.md). Instana observability is
an extra-credit enhancement.

## Technology

| Area | Implementation |
|---|---|
| Services | Python 3.12 and FastAPI |
| Service calls | REST over HTTP on the internal network |
| Events | Apache Kafka; `order.created` and `workflow.events` |
| Database | PostgreSQL 16; separate databases and roles per service |
| Runtime | Docker Compose; one GCP VM with an encrypted data disk |
| Tests | pytest and node:test, with explicit PostgreSQL/Kafka opt-ins |
