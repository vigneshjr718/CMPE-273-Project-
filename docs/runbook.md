# PartStream operations runbook (Package D)

For whoever keeps the cloud deployment running during the presentation (Dec 7) and the grading
window afterwards. How the VM was built: [infra/cloud/provision.md](../infra/cloud/provision.md).
The public IP is written as `<STATIC_IP>` because the repository is public. Get it with
`gcloud compute addresses describe partstream-ip --region us-west1 --format='value(address)'`.

## Access and contacts

| | |
|---|---|
| Public URL | `http://<STATIC_IP>/` (static address `partstream-ip`) |
| VM | `partstream-vm`, `us-west1-b`, project `partstream`, e2-standard-2, Ubuntu 24.04 LTS |
| SSH | `gcloud compute ssh partstream-vm --zone us-west1-b --project partstream` |
| Repo on VM | `~/CMPE-273-Project-` (trailing hyphen) |
| Deployed branch | `feature/package-d-tracker` |
| Secrets | `~/partstream-secrets.txt` on the VM (mode 600), never in git. Postgres superuser: `postgres` |
| Grading access must last until | **TBD: confirm with instructor** |
| Primary contact after Dec 7 | **TBD** |
| Backup contact after Dec 7 | **TBD** |

The people listed need SSH access (project IAM) and must know where `~/partstream-secrets.txt`
lives. Never paste its contents into chat, issues or git.

## What runs where

- One VM runs everything with Docker Compose (`infra/docker-compose.yml` only, **no** dev
  override).
- **Published:** only the Caddy `proxy` on port 80 (routes in `infra/proxy/Caddyfile`). The
  firewall also allows 443 (for TLS later) and SSH. Seller `/admin/*` has no proxy route.
  - Every public path goes to the order service.
  - `/api/status/*` passes the order service's ownership check before being forwarded to the
    tracker. The tracker is not reached directly.
  - `/auth/*` is customer sign-in. Caddy leaves it out of its access log, so login codes are
    never logged.
- **Customer sign-in** (Google via Supabase) is controlled by `ORDER_AUTH_*` and
  `ORDER_SUPABASE_*` in `infra/.env` and is off by default (see `infra/.env.example`).
  - When it is on, `deploy.sh` refuses to start unless the public origin, the https Supabase URL
    and the publishable key are set.
  - The session cookie is not `Secure` over plain HTTP. HTTP login is a demo limitation.
- **Internal only:** Postgres 5432 and Kafka 9092 on the `partstream` network. Services: order
  8001 (+ one-shot `order-migrate`), coordinator 8002, tracker 8004, sellers 8101-8105.
- **Coordinator (B) = one image, five processes:** `coordinator-migrate` (one-shot Alembic, after
  db-init), `coordinator` (HTTP), `coordinator-intake` (order.created → B), `coordinator-relay`
  (B → workflow.events) and `coordinator-worker` (calls the sellers, on by default).
- **Persistent state:** Docker named volumes `postgres-data` and `kafka-data` under
  `/mnt/data/docker`, on the LUKS2-encrypted data disk `partstream-data` (20 GB balanced,
  deletion rule "keep disk", default snapshot schedule).
- **Disk snapshots** are a second, block-level backup. They are crash-consistent copies of the
  LUKS ciphertext. Restoring one means creating a disk from it, attaching it, and unlocking it
  with the same keyfile. They complement `scripts/backup.sh`; they don't replace it.
- **Single points of failure (state these honestly in the report):** one VM, one Kafka broker,
  one Postgres. Durable disks are not backups.

## Everyday commands (on the VM, from `~/CMPE-273-Project-`)

```bash
C="docker compose -f infra/docker-compose.yml --profile apps"
$C ps                                   # status and health
$C logs -f --tail=100 tracker           # JSON logs (also shipped by the Ops Agent)
infra/cloud/deploy.sh                   # pull the checked-out branch; build + start every app service
infra/cloud/deploy.sh --list            # only show what would be deployed / skipped
infra/cloud/deploy.sh tracker           # exactly this service (plus dependencies)
DEPLOY_BRANCH=main infra/cloud/deploy.sh tracker   # switch branches (e.g. after the PR merges)
infra/cloud/deploy.sh --no-pull tracker # deploy the checkout as it is (local rehearsal branches)
```
Every deploy first runs `scripts/backup.sh` while Postgres is up, because services apply their
schema migrations on start. Set `SKIP_BACKUP=1` only when you know you don't need it. After
startup it watches `coordinator-relay` for 20 s (`RELAY_CHECK_SECONDS`). The deploy fails if the
relay is crash-looping or logged `outbox_relay_stopped`: the containers look up, but the tracker
gets no new events. For local rehearsals only, `ALLOW_LOCAL_ONLY_ENV=1 SKIP_DATA_DISK_CHECK=1`
accepts the placeholder passwords and a machine without the encrypted disk.
The default deploys proxy, order, coordinator, coordinator-intake, coordinator-relay,
coordinator-worker, seller-1..5 and tracker.
Each deploy recreates the proxy, so Caddy loads the checked-out `infra/proxy/Caddyfile`. Caddy
reads that file only at start. Expect a few seconds without port 80.
Internal health checks (the ports are not published, so run them inside the network):
```bash
$C exec tracker python -c "import urllib.request as u; print(u.urlopen('http://localhost:8004/ready').read().decode())"
curl -s http://<STATIC_IP>/api/status/orders/<order_id>     # public path, through the proxy
```
`/ready` → `checks.dead_letter_events` > 0 means some producer sent a message the tracker could
not parse. The tracker keeps running. Inspect the messages with:
```bash
$C exec -T postgres psql -U postgres -d tracker_db -c \
  "SELECT id, topic, kafka_partition, kafka_offset, reason, event_id, received_at FROM dead_letter_events ORDER BY id DESC LIMIT 20"
```

## Coordinator first start (once per new consumer group)

B's intake never guesses where to start reading (`auto_offset_reset=none`). A brand-new group
`coordinator-v1` (fresh volume) must be initialized deliberately, once:
```bash
C="docker compose -f infra/docker-compose.yml --profile apps"
$C run --rm coordinator-intake python -m app.tools.consume_orders --bootstrap-earliest
$C exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092   --group coordinator-v1 --describe   # every order.created partition shows a CURRENT-OFFSET
$C up -d coordinator-intake
```
Since B's PR #18 this also commits offsets for empty partitions, so no manual reset is needed.
Symptom if skipped: `coordinator-intake` keeps restarting with `NoOffsetForPartitionError`.
Never reset partitions that already have an offset; that would re-deliver old orders.

## Seller fault injection (demos)

Seller ports are internal on the VM, so call `/admin/faults` from inside a seller container.
The token is `SELLER_ADMIN_TOKEN` from `infra/.env`; empty disables `/admin/*`.
```bash
fault() {  # fault <seller-N> <port> '<json>'   e.g. fault seller-3 8103 '{"endpoint":"quotes","delay_ms":3000}'
  $C exec -T "$1" python -c "import os,sys,urllib.request as u; r=u.Request('http://localhost:$2/admin/faults', data=sys.argv[1].encode(), method='POST', headers={'X-Admin-Token': os.environ['ADMIN_TOKEN'], 'content-type': 'application/json'}); print(u.urlopen(r).read().decode())" "$3"
}
```
Clear with the same request using `method='DELETE'` and no body. Endpoints and options are in
`services/seller/README.md` ("Fault injection").

## Reboot test (after any VM change)

**Done 2026-12-07** (main at e3f2cce):
- The VM was rebooted at 2026-12-07 03:56:04 UTC (`uptime -s`).
- The LUKS data disk unlocked and mounted automatically: `partstream_data` crypt on `/mnt/data`.
- All 14 services came back with no manual steps. Every service with a health check was
  healthy within about 1 minute.
- `coordinator-intake` and `coordinator-relay` restarted once, about 2 minutes later, then
  stayed up. `restart: unless-stopped` handled it.

Repeat the test after any change to the VM, disk or Compose file.

```bash
sudo reboot
# reconnect, then:
findmnt /mnt/data && sudo cryptsetup status partstream_data | head -2   # unlocked + mounted
docker info --format '{{.DockerRootDir}}'                         # /mnt/data/docker
docker compose -f infra/docker-compose.yml --profile apps ps     # all Up / healthy
```
Containers come back by themselves (`restart: unless-stopped`). Then, from another computer with
all team laptops off, open `http://<STATIC_IP>/` and look up an existing order. Each owner then
checks their own data (orders, workflows, inventory, tracker status).

**If `/mnt/data` is not mounted after the reboot:** Docker will not start (by design). Check
`journalctl -b -u systemd-cryptsetup@partstream_data` and that `/etc/luks/partstream-data.key` exists,
then run `sudo systemctl start systemd-cryptsetup@partstream_data && sudo mount /mnt/data &&
sudo systemctl start docker`.

## Backups

One-time setup (provision.md §4): `/mnt/data` is root-owned, so create the backup directory for
your user first. `backup.sh` stops with this hint if it can't write there:
`sudo install -d -m 700 -o "$USER" -g "$USER" /mnt/data/backups`

```bash
scripts/backup.sh                 # -> /mnt/data/backups/<UTC timestamp>/
KEEP_BACKUPS=14 scripts/backup.sh # same, then keep only the newest 14
```
- Contents: `pg_dump` (custom format) per database, `globals.sql` (roles and password hashes)
  and `SHA256SUMS`. Files are mode 600.
- Each database is consistent on its own. Databases are dumped one after another, not as one
  global snapshot.
- **Kafka is not backed up.** Topics keep events forever on the `kafka-data` volume. The
  Postgres databases of the producers (order, coordinator) are the system of record.
- `/mnt/data/backups` is on the **same disk** as the data. Before the presentation, and after
  important demos, copy the newest backup off the VM (e.g. `gcloud storage cp -r` to a
  private bucket, or `gcloud compute scp` to a laptop). Treat the copy as sensitive. It holds
  role password hashes.
- Suggested schedule: one backup before each demo, plus a daily cron during the grading window:
  `0 9 * * * cd ~/CMPE-273-Project- && KEEP_BACKUPS=14 scripts/backup.sh >> ~/backup.log 2>&1`

## Restore (rehearse once before Dec 7)

Stop the services that use the databases you restore; everything else may keep running.
`restore.sh` refuses (and names them) while one is still running.
```bash
C="docker compose -f infra/docker-compose.yml --profile apps"
# everything: stop every app (infra keeps running)
$C stop && scripts/restore.sh --yes --replay-tracker /mnt/data/backups/<stamp> && $C up -d --wait
# only the tracker's projection (rebuilt from Kafka): the rest of the stack keeps serving
$C stop tracker && scripts/restore.sh --yes --replay-tracker /mnt/data/backups/<stamp> tracker_db && $C start tracker
```
| Database | Stop first |
|---|---|
| `order_db` | `order` |
| `coordinator_db` | `coordinator`, `coordinator-intake`, `coordinator-worker`, `coordinator-relay` |
| `tracker_db` | `tracker` |
| `sellerN_db` | `seller-N` |

- Each restored database is dropped and recreated from the dump. Restoring `globals.sql` sets
  role passwords back to their values at backup time. The next `up` (db-init) re-applies the
  passwords from `infra/.env`. Database privileges (CONNECT only for the owner) come back with
  the dump.
- **Kafka offsets:** a restored database is older than the consumer offsets saved in Kafka.
  - `--replay-tracker` rewinds the tracker's consumer group to the earliest offset. The tracker
    then re-reads every event. Events it already has are skipped by `event_id`, and the missing
    ones are applied again.
  - Other consumers (e.g. the coordinator's `coordinator-v1` group) have the same issue.
    Their owners decide how to rewind them, so ask before restoring their databases.
- Tested locally with the full stack: all 8 databases backed up and restored with identical
  row counts per database, and the stack took orders again afterwards. The acceptance run
  (`scripts/acceptance/run.sh`) repeats this on the VM without touching live data (it
  restores into a throwaway container and compares row counts per table), and runs
  `tests/e2e/test_tracker_replay.py`, which restores an older `tracker_db` with
  `--replay-tracker` and checks that an order placed after the backup comes back.
- **VM result (2026-12-07, main at e3f2cce):** both checks passed. All 8 databases restored
  with matching row counts in 64.6 s. The tracker replay brought back the newer order, with
  0 missing, 0 regressed and 0 duplicate rows, in 175.1 s. See
  [Acceptance run](#acceptance-run-on-the-vm).
- After a restore, each owner verifies their own data.

## Acceptance run on the VM

```bash
scripts/acceptance/run.sh          # ~15 min; pauses/recreates containers, so not during a demo
scripts/acceptance/pack-evidence.sh   # tars the results to ~/partstream-evidence-<stamp>.tgz
```
Latest result: [docs/evidence/acceptance-20261207T025101Z/](evidence/acceptance-20261207T025101Z/summary.md)
(2026-12-07, main at e3f2cce, through the proxy at `http://localhost`). **14/14 passed**, about
13 min in total:

| Check | Result | Time |
|---|---|---|
| proxy_blocks_fault_endpoints | 9 admin/fault paths → 404/405; no rule reached a seller | 6.0 s |
| normal_order | RESERVED at seller-1 in 3.7 s | 7.6 s |
| multi_seller_order | line 1 → seller-2, line 2 → seller-4 | 4.9 s |
| invalid_input | 8 invalid requests → 4xx, no order created | 1.0 s |
| no_eligible_seller | UNFULFILLED (NO_ELIGIBLE_SELLER), 0 reservations | 25.3 s |
| concurrent_last_unit | 6 concurrent orders for 1 unit → 1 RESERVED, 5 UNFULFILLED | 37.1 s |
| duplicate_request | same key → same order (1 row, 1 event, 1 reservation); different body → 409 | 9.4 s |
| duplicate_event | re-sent order.created + 2 workflow.events: no state change | 95.7 s |
| lost_reply_reconciled | lost reply → UNKNOWN → RECONCILING → RESERVED, 1 reservation | 36.4 s |
| slow_seller_fallback | seller-1 +3 s → RESERVED at seller-3 in 3.6 s | 14.4 s |
| restart_recovery | down: 502, lag 1 → RESERVED after start; SIGKILL mid-quote → 1 reservation | 149.5 s |
| container_recreation_keeps_data | 14 containers recreated; 17 orders and all counts intact | 163.6 s |
| backup_restore_per_database | 8 databases restored, row counts match per table | 64.6 s |
| tracker_restore_and_replay | restart catch-up + `--replay-tracker` rebuild, 0 missing / 0 duplicates | 175.1 s |

Storage encryption benchmark (`scripts/bench/storage-encryption.sh`): results and analysis in
[storage-analysis.md §2.5](storage-analysis.md#25-measured-encryption-overhead).

## LUKS key

- The keyfile `/etc/luks/partstream-data.key` (root, mode 400) is on the boot disk, so the VM
  can reboot unattended.
- **Make an offline copy now.** If the boot disk is lost, the data disk cannot be decrypted:
  ```bash
  sudo cat /etc/luks/partstream-data.key | base64 > partstream-data.key.b64   # copy off-VM, then delete here
  ```
  Store it in a password manager or other private place, not in git or the team chat.
- Add a second key slot (e.g. a long passphrase) as a break-glass option:
  `sudo cryptsetup luksAddKey /dev/disk/by-id/google-partstream-data --key-file /etc/luks/partstream-data.key`
- What it protects against, and what it doesn't: see provision.md §3, "Security tradeoff".

## Database roles and databases (db-init)

- On **every** `up`, the one-shot `db-init` service runs `infra/db-init/*.sql` (owner C) as
  the `postgres` superuser, before any app starts. Apps wait for it to succeed. This is why
  new roles and databases also reach the VM's existing volume. Postgres's own "first start
  only" init folder is not used.
- The SQL is idempotent: it creates what is missing and re-applies passwords and ownership.
  Each database is owned by its service role only, and PUBLIC cannot connect.
- Passwords: each `<NAME>_DB_PASSWORD` in `infra/.env` becomes the psql variable
  `<name>_db_password`. Compose also builds each service's `DATABASE_URL` from the same value.
- Run it by hand (safe to repeat):
  ```bash
  docker compose -f infra/docker-compose.yml run --rm db-init
  ```
- If it fails, no app starts. `docker compose -f infra/docker-compose.yml logs db-init` names the
  file and error (passwords are never printed). The usual cause is a `*_DB_PASSWORD` missing from
  `infra/.env`. `deploy.sh` checks for that before starting.

### One-time migration of the VM's infra/.env

Older `infra/.env` files held `TRACKER_DATABASE_URL` / `COORDINATOR_DATABASE_URL`. Now one
password per role is needed. On the VM:
```bash
cd ~/CMPE-273-Project-
# 1. Make sure ~/partstream-secrets.txt has every role. Add the missing ones without
#    touching existing values (TRACKER_DB_PASSWORD must stay what the tracker role uses today):
for v in ORDER COORDINATOR TRACKER SELLER1 SELLER2 SELLER3 SELLER4 SELLER5; do
  grep -q "^${v}_DB_PASSWORD=" ~/partstream-secrets.txt \
    || echo "${v}_DB_PASSWORD=$(openssl rand -hex 16)" >> ~/partstream-secrets.txt
done
# 2. Copy those lines into infra/.env and drop the old URL lines:
sed -i '/_DATABASE_URL=/d; /_DB_PASSWORD=/d' infra/.env
grep '_DB_PASSWORD=' ~/partstream-secrets.txt >> infra/.env
# 3. Seller fault-injection token (team only). Leave it empty to disable /admin/*:
grep -q '^SELLER_ADMIN_TOKEN=' infra/.env || echo "SELLER_ADMIN_TOKEN=$(openssl rand -hex 16)" >> infra/.env
infra/cloud/deploy.sh tracker
```

## Secrets

- Created by `openssl rand -hex 16` into `~/partstream-secrets.txt` (mode 600, outside git)
  and copied into `infra/.env` (mode 600, git-ignored). `deploy.sh` refuses to run while
  `infra/.env` still contains the `local_only` placeholders or lacks a password the SQL needs.
- **Rotate a service password:** generate a new value, put it in the secrets file and
  `infra/.env`, then run `infra/cloud/deploy.sh <service>`. db-init applies it to the role, and
  the service gets the new URL. Tested locally: the old password stops working.
- `POSTGRES_PASSWORD` in `infra/.env` only takes effect when the volume is first created.
  Changing it later needs `ALTER ROLE postgres` as well, because db-init logs in with it.

## Troubleshooting

| Symptom | Check |
|---|---|
| Site down from outside | `$C ps`; is the proxy running; firewall tags `http-server`; static IP still attached |
| coordinator-intake restarting | `NoOffsetForPartitionError` → see "Coordinator first start" |
| Orders stay ACCEPTED/PENDING | Is `coordinator-worker` running? Is the relay up? `$C logs coordinator-intake coordinator-worker coordinator-relay` |
| No app starts after deploy | `$C logs db-init kafka-init`: missing `*_DB_PASSWORD`, SQL error, or topic problem |
| Tracker not ready | `/ready` checks: `database_and_migrations` failed → Postgres/credentials; consumer `restarting` → `$C logs kafka tracker` |
| Kafka unhealthy | `$C logs --tail=200 kafka`; disk space; never delete `kafka-data` to "fix" it |
| Disk full | `df -h /mnt/data`; `docker system df`; prune old images (`docker image prune`), old backups (`KEEP_BACKUPS`) |
| Status shows "processing" for a long time | Coordinator is behind or stopped (`$C logs coordinator`); the tracker only shows what B has published |

## Shutting down after grading

Only after the grading window is confirmed over: take a final backup, copy it off-VM, then stop
or delete the VM. The data disk has `auto-delete=no`, so delete it separately if it is no longer
needed. Release the static IP (it is billed while reserved).
