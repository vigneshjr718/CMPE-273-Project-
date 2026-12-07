#!/usr/bin/env bash
# Cloud acceptance run. Owner: D. Run on the VM from the repo root (or anywhere):
#
#   scripts/acceptance/run.sh                    # every check (~15-25 min)
#   scripts/acceptance/run.sh normal_order slow_seller_fallback   # only these
#
# Drives the deployed stack through http://localhost (the proxy) and verifies with internal
# `docker compose exec` commands. Creates its own ACC-* test parts at chosen sellers, so it
# never depends on seed stock. It restarts/recreates containers, briefly pauses the apps for
# a consistent backup, and restores tracker_db (rebuilt from Kafka): run it outside demos.
# Evidence: docs/evidence/acceptance-<UTC stamp>/summary.md (+ one JSON per check).
# Needs only python3 (standard library) and docker. Secrets are never written to evidence.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
[[ -f infra/.env ]] || { echo "run.sh: infra/.env missing" >&2; exit 1; }
exec "${PYTHON:-python3}" scripts/acceptance/acceptance.py "$@"
