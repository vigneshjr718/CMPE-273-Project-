#!/usr/bin/env bash
# Pack the VM's new benchmark and acceptance results for download. Owner: D.
#
#   scripts/acceptance/pack-evidence.sh      # -> ~/partstream-evidence-<stamp>.tgz
#
# Takes every untracked file under benchmarks/results/storage-encryption/ and docs/evidence/,
# writes a tarball to $HOME, then removes those files from the checkout so later
# `git pull`s (and deploy.sh) never conflict with them. Commit the results from a laptop.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
DIRS=(benchmarks/results/storage-encryption docs/evidence)
mapfile -t files < <(git ls-files --others --exclude-standard -- "${DIRS[@]}")
[[ ${#files[@]} -gt 0 ]] || { echo "pack: no new results under ${DIRS[*]}"; exit 1; }
OUT="$HOME/partstream-evidence-$(date -u +%Y%m%dT%H%M%SZ).tgz"
tar czf "$OUT" "${files[@]}"
git clean -fdq -- "${DIRS[@]}"
echo "pack: ${#files[@]} files -> $OUT"
