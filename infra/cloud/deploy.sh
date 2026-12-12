#!/usr/bin/env bash
# Deploy or update PartStream on the cloud VM. Owner: D. Run on the VM from anywhere.
#
#   infra/cloud/deploy.sh                       # every app service that can be built (see below)
#   infra/cloud/deploy.sh tracker coordinator   # exactly these (plus their dependencies)
#   infra/cloud/deploy.sh --list                # only print what the default would deploy/skip
#   infra/cloud/deploy.sh --no-pull tracker     # deploy the checkout as it is (no fetch/pull)
#
# Default (no service names): deploys every long-running service in the "apps" profile: image
# services (the proxy) and those whose build context has its Dockerfile; it skips the rest. Placeholders, whose code doesn't exist yet, can't be
# built. A service that depends on a skipped one is skipped too. Skipped services are printed.
# Explicit service names are passed to compose unchanged.
#
#   DEPLOY_BRANCH=<branch>   branch to deploy (default: the branch currently checked out)
#   SKIP_DATA_DISK_CHECK=1   skip the encrypted-disk checks (never on the real VM)
#   SKIP_BACKUP=1            skip the backup taken before services (and their migrations) start
#   ALLOW_LOCAL_ONLY_ENV=1   accept the local_only placeholder passwords (local rehearsals only)
#   RELAY_CHECK_SECONDS=N    how long to watch coordinator-relay after startup (default 20, 0 = off)
#
# --no-pull deploys exactly what is checked out (e.g. a local-only rehearsal branch). It still
# refuses uncommitted changes, so the deployed commit is always known.
#
# Uses ONLY infra/docker-compose.yml. The dev override (which publishes Postgres/Kafka/API
# ports) is never loaded, so only the proxy port is exposed.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
COMPOSE=(docker compose -f infra/docker-compose.yml --profile apps)
PYTHON="${PYTHON:-python3}"

die() { echo "deploy: ERROR: $*" >&2; exit 1; }

# Prints "DEPLOY <service>" / "SKIP <service> <reason>" for every buildable app service.
plan_default_services() {
  local config
  config="$("${COMPOSE[@]}" config --format json)" || die "docker compose config failed"
  COMPOSE_CONFIG="$config" "$PYTHON" - <<'PY'
import json, os

services = json.loads(os.environ["COMPOSE_CONFIG"])["services"]
skipped = {}

def missing_dockerfile(name):
    build = services[name].get("build")
    if not build:
        return None                       # image-only (postgres, kafka, ...): always available
    context = build.get("context", "")
    dockerfile = os.path.join(context, build.get("dockerfile") or "Dockerfile")
    if not os.path.isdir(context):
        return f"no code yet ({os.path.relpath(context)} does not exist)"
    if not os.path.isfile(dockerfile):
        return f"no Dockerfile in {os.path.relpath(context)}"
    return None

def deployable(name, path=()):
    if name in skipped:
        return False
    reason = missing_dockerfile(name)
    if reason:
        skipped[name] = reason
        return False
    for dep in services[name].get("depends_on") or {}:
        if dep not in path and not deployable(dep, path + (name,)):
            skipped[name] = f"depends on skipped service {dep}"
            return False
    return True

for name in sorted(services):
    # One-shot jobs (restart "no", e.g. coordinator-migrate) run as dependencies; naming them
    # under `up --wait` would treat their normal exit as a failure.
    one_shot = services[name].get("restart") == "no"
    in_apps = "apps" in (services[name].get("profiles") or [])
    if in_apps and not one_shot and deployable(name):
        print("DEPLOY", name)
for name in sorted(skipped):
    print("SKIP", name, skipped[name])
PY
}

# Turns the plan into the service list; prints what is skipped.
select_default_services() {
  local plan kind name reason
  plan="$(plan_default_services)" || die "could not work out which services can be built"
  SELECTED=()
  while read -r kind name reason; do
    case "$kind" in
      DEPLOY) SELECTED+=("$name") ;;
      SKIP)   echo "deploy: skipping $name: $reason" ;;
    esac
  done <<< "$plan"
}

NO_PULL=0
if [[ "${1:-}" == "--no-pull" ]]; then NO_PULL=1; shift; fi

if [[ "${1:-}" == "--list" ]]; then
  select_default_services
  echo "deploy: would deploy: ${SELECTED[*]:-(nothing)}"
  exit 0
fi

BRANCH="${DEPLOY_BRANCH:-$(git rev-parse --abbrev-ref HEAD)}"
[[ "$BRANCH" != "HEAD" ]] || die "detached HEAD; set DEPLOY_BRANCH"

# --- preflight -------------------------------------------------------------------------
[[ -f infra/.env ]] || die "infra/.env is missing (see infra/cloud/provision.md section 6)"
if grep -q 'local_only' infra/.env; then
  [[ "${ALLOW_LOCAL_ONLY_ENV:-0}" == "1" ]] \
    || die "infra/.env still contains local_only placeholder passwords"
  echo "deploy: WARNING: local_only placeholder passwords accepted (ALLOW_LOCAL_ONLY_ENV=1)" >&2
fi
# Every :'<name>_db_password' used by infra/db-init/*.sql needs <NAME>_DB_PASSWORD in infra/.env,
# otherwise db-init fails and no application starts.
missing=()
for var in $(cat infra/db-init/*.sql 2>/dev/null | grep -oE ":'[a-z0-9_]+_db_password'" | tr -d ":'" | sort -u); do
  upper="${var^^}"
  grep -qE "^${upper}=.+" infra/.env || missing+=("$upper")
done
[[ ${#missing[@]} -eq 0 ]] || die "infra/.env is missing: ${missing[*]} (create with: openssl rand -hex 16)"
if grep -qE '^[A-Z_]+_DATABASE_URL=' infra/.env; then
  echo "deploy: WARNING: *_DATABASE_URL lines in infra/.env are ignored; compose builds the URLs" \
       "from *_DB_PASSWORD. Remove them to avoid confusion." >&2
fi
# Customer sign-in: when on, A's settings refuse to start without these, so fail here with a
# clear message instead of a crash-looping order-migrate. Values are never printed.
env_val() { grep -E "^$1=" infra/.env | tail -1 | cut -d= -f2- | tr -d '"'"'"' \r'; }
if [[ "$(env_val ORDER_AUTH_ENABLED | tr 'A-Z' 'a-z')" == "true" ]]; then
  pub="$(env_val ORDER_AUTH_PUBLIC_URL)"; supa="$(env_val ORDER_SUPABASE_URL)"
  [[ "$pub" =~ ^https?://[^/]+/?$ ]] || die "ORDER_AUTH_PUBLIC_URL must be the public origin, e.g. http://<STATIC_IP>"
  if [[ "$pub" == http://* && ! "$pub" =~ ^http://(localhost|127\.0\.0\.1)(:[0-9]+)?/?$ \
        && "$(env_val ORDER_AUTH_ALLOW_INSECURE_HTTP | tr 'A-Z' 'a-z')" != "true" ]]; then
    die "auth over plain HTTP needs ORDER_AUTH_ALLOW_INSECURE_HTTP=true in infra/.env"
  fi
  [[ "$supa" =~ ^https://[^/]+/?$ ]] || die "ORDER_SUPABASE_URL must be https://<project>.supabase.co"
  [[ -n "$(env_val ORDER_SUPABASE_PUBLISHABLE_KEY)" ]] || die "ORDER_SUPABASE_PUBLISHABLE_KEY is empty"
  echo "deploy: customer sign-in ON for $pub"
else
  echo "deploy: customer sign-in off (ORDER_AUTH_ENABLED is not true)"
fi
if [[ "${SKIP_DATA_DISK_CHECK:-0}" != "1" ]]; then
  mountpoint -q /mnt/data || die "/mnt/data is not mounted (did the LUKS unlock fail?)"
  root_dir="$(docker info --format '{{.DockerRootDir}}')"
  [[ "$root_dir" == "/mnt/data/docker" ]] || die "Docker data-root is $root_dir, expected /mnt/data/docker"
fi
[[ -z "$(git status --porcelain --untracked-files=no)" ]] \
  || die "uncommitted changes in $ROOT; commit or discard them before deploying"

# --- update code -----------------------------------------------------------------------
if [[ "$NO_PULL" == 1 ]]; then
  echo "deploy: --no-pull: using the checkout as it is"
else
  git fetch --prune origin
  git checkout "$BRANCH"
  git pull --ff-only origin "$BRANCH"
fi
echo "deploy: code at $(git rev-parse --short HEAD) on $(git rev-parse --abbrev-ref HEAD)"

# --- choose services (after the pull, so newly added service code counts) ---------------
if [[ $# -eq 0 ]]; then
  select_default_services
  [[ ${#SELECTED[@]} -gt 0 ]] || die "no app service can be built yet"
  set -- "${SELECTED[@]}"
fi
echo "deploy: services: $*"

# --- backup before migrations ---------------------------------------------------------
# Services apply their schema migrations when they start (sellers, tracker) or through their
# one-shot migrate job (order, coordinator). Back up first while Postgres is up, so a bad
# migration can be undone with scripts/restore.sh. First deploy (no Postgres yet): nothing to save.
if [[ "${SKIP_BACKUP:-0}" == "1" ]]; then
  echo "deploy: WARNING: no backup before deploy (SKIP_BACKUP=1)" >&2
elif [[ -n "$("${COMPOSE[@]}" ps -q --status running postgres 2>/dev/null)" ]]; then
  scripts/backup.sh || die "pre-deploy backup failed (fix it, or set SKIP_BACKUP=1 knowingly)"
else
  echo "deploy: Postgres is not running; no pre-deploy backup (first deploy?)"
fi

# --- build and start -------------------------------------------------------------------
STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
# Apps wait for healthy Postgres, a successful db-init (roles/databases from infra/db-init/)
# and a successful kafka-init (topics). --wait fails if a service does not become healthy.
if ! "${COMPOSE[@]}" up -d --build --wait --remove-orphans "$@"; then
  echo "deploy: ERROR: startup failed. db-init / kafka-init output:" >&2
  "${COMPOSE[@]}" logs --no-log-prefix --tail=20 db-init kafka-init >&2 || true
  exit 1
fi
# Caddy reads infra/proxy/Caddyfile only at start (its admin API is off, so no reload), and
# compose does not recreate the proxy when only the bind-mounted file changes. Recreate it so
# the routes always match the checked-out Caddyfile (a few seconds without the public port).
if [[ " $* " == *" proxy "* ]]; then
  "${COMPOSE[@]}" up -d --no-deps --force-recreate --wait proxy || die "proxy did not come back healthy"
fi
# A stuck relay is easy to miss: it has no healthcheck, logs outbox_relay_stopped, exits and is
# restarted (with growing back-off) forever, so the stack looks up while the tracker gets no new
# events. Watch it briefly so that fails the deploy instead of the demo.
relay_wait="${RELAY_CHECK_SECONDS:-20}"
relay_id="$("${COMPOSE[@]}" ps -a -q coordinator-relay 2>/dev/null || true)"
if [[ "$relay_wait" != 0 && -n "$relay_id" ]]; then
  echo "deploy: watching coordinator-relay for ${relay_wait}s"
  sleep "$relay_wait"
  relay_state="$(docker inspect --format '{{.State.Status}} restarts={{.RestartCount}}' "$relay_id")"
  relay_log="$("${COMPOSE[@]}" logs --no-log-prefix --since "$STARTED_AT" coordinator-relay 2>&1 || true)"
  if [[ "$relay_state" != running* || "$relay_log" == *outbox_relay_stopped* ]]; then
    "${COMPOSE[@]}" logs --no-log-prefix --tail=5 coordinator-relay >&2 || true
    die "coordinator-relay is not publishing ($relay_state), so the tracker will not update." \
        "Owner: coordinator (B). Roll back or get it fixed before the demo."
  fi
  echo "deploy: coordinator-relay OK ($relay_state)"
fi
"${COMPOSE[@]}" ps
echo "deploy: done"
