#!/usr/bin/env bash
# Storage encryption benchmark. Owner: D. Run on the VM from anywhere:
#
#   scripts/bench/storage-encryption.sh            # 3 runs, ~30 min; run when the stack is idle
#
# Compares the LUKS2-encrypted data disk (/mnt/data, where Docker keeps the stack's data)
# with an unencrypted directory on the boot disk. Per location and run:
#   fio   4k random read / 4k random write (O_DIRECT, iodepth 32)
#         1M sequential read / write (O_DIRECT, iodepth 8)
#         WAL-like: 8k sequential writes, fdatasync after every write, iodepth 1
#   pgbench  TPC-B-like, 8 clients, on a throwaway postgres:16 whose data directory is in
#            that location
# Locations alternate order every run to spread drift. Everything runs in throwaway
# containers (--network none, own bind-mounted directories, names partstream-bench-*):
# the running stack's containers, volumes and network are never touched.
# Results: benchmarks/results/storage-encryption/<UTC stamp>/ (summary.md, summary.json, raw/).
#
#   RUNS=3  FIO_RUNTIME=30  FIO_SIZE=2G  PGBENCH_TIME=60  PGBENCH_SCALE=50  PGBENCH_CLIENTS=8
#   ENC_DIR=/mnt/data/bench-storage   PLAIN_DIR=/var/tmp/partstream-bench
#   SKIP_VM_CHECK=1   only for a dry run off the VM (then both dirs may be unencrypted)
set -euo pipefail
export MSYS_NO_PATHCONV=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUNS="${RUNS:-3}"; FIO_RUNTIME="${FIO_RUNTIME:-30}"; FIO_SIZE="${FIO_SIZE:-2G}"
PGBENCH_TIME="${PGBENCH_TIME:-60}"; PGBENCH_SCALE="${PGBENCH_SCALE:-50}"; PGBENCH_CLIENTS="${PGBENCH_CLIENTS:-8}"
ENC_DIR="${ENC_DIR:-/mnt/data/bench-storage}"; PLAIN_DIR="${PLAIN_DIR:-/var/tmp/partstream-bench}"
PYTHON="${PYTHON:-python3}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="$ROOT/benchmarks/results/storage-encryption/$STAMP"
FIO_IMAGE=partstream-bench-fio
PG_IMAGE=postgres:16

die() { echo "bench: ERROR: $*" >&2; exit 1; }
log() { echo "bench: $*"; }

# --- preflight -------------------------------------------------------------------------
command -v docker >/dev/null || die "docker not found"
if [[ "${SKIP_VM_CHECK:-0}" != 1 ]]; then
  mountpoint -q /mnt/data || die "/mnt/data is not mounted"
  [[ "$(findmnt -no SOURCE --target "$(dirname "$ENC_DIR")")" == /dev/mapper/* ]] \
    || die "$ENC_DIR is not on the LUKS device"
  [[ "$(findmnt -no SOURCE --target "$(dirname "$PLAIN_DIR")")" != /dev/mapper/* ]] \
    || die "$PLAIN_DIR is on an encrypted device"
fi
mkdir -p "$OUT/raw"

# Directories are created and removed from a container (root), so no sudo is needed.
in_box() { docker run --rm --network none --mount "type=bind,src=$1,dst=/b" "$PG_IMAGE" sh -c "$2"; }
docker image inspect "$PG_IMAGE" >/dev/null 2>&1 || docker pull -q "$PG_IMAGE" >/dev/null
for d in "$ENC_DIR" "$PLAIN_DIR"; do
  parent="$(dirname "$d")"
  in_box "$parent" "mkdir -p /b/$(basename "$d") && chmod 777 /b/$(basename "$d")"
done
cleanup() {
  docker rm -f partstream-bench-pg >/dev/null 2>&1 || true
  for d in "$ENC_DIR" "$PLAIN_DIR"; do in_box "$(dirname "$d")" "rm -rf /b/$(basename "$d")" || true; done
}
trap cleanup EXIT

if ! docker image inspect "$FIO_IMAGE" >/dev/null 2>&1; then
  log "building $FIO_IMAGE (one time)"
  docker build -q -t "$FIO_IMAGE" - >/dev/null <<'EOF'
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends fio && rm -rf /var/lib/apt/lists/*
EOF
fi

# --- environment record ----------------------------------------------------------------
{
  echo "date_utc: $STAMP"
  md() { curl -s -m 2 -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/$1" 2>/dev/null || true; }
  echo "machine_type: $(md machine-type | sed 's|.*/||')"
  echo "zone: $(md zone | sed 's|.*/||')"
  echo "cpu: $(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | xargs) ($(nproc 2>/dev/null) vCPU)"
  echo "aes_ni: $(grep -qw aes /proc/cpuinfo 2>/dev/null && echo yes || echo no)"
  echo "memory: $(free -h 2>/dev/null | awk '/Mem:/ {print $2}')"
  echo "kernel: $(uname -r)"
  echo "fio: $(docker run --rm "$FIO_IMAGE" fio --version)"
  echo "postgres: $(docker run --rm "$PG_IMAGE" postgres --version)"
  echo "runs: $RUNS  fio_runtime_s: $FIO_RUNTIME  fio_size: $FIO_SIZE  pgbench: -s $PGBENCH_SCALE -c $PGBENCH_CLIENTS -T $PGBENCH_TIME"
  echo "encrypted_dir: $ENC_DIR on $(findmnt -no SOURCE,FSTYPE --target "$(dirname "$ENC_DIR")" 2>/dev/null | xargs)"
  echo "plain_dir: $PLAIN_DIR on $(findmnt -no SOURCE,FSTYPE --target "$(dirname "$PLAIN_DIR")" 2>/dev/null | xargs)"
  echo "--- lsblk"; lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT 2>/dev/null || true
  echo "--- cryptsetup status (sudo -n)"; sudo -n cryptsetup status partstream_data 2>/dev/null | grep -E 'type|cipher|keysize|sector|mode' || echo "(not available)"
  echo "--- cryptsetup benchmark aes-xts (sudo -n)"; sudo -n cryptsetup benchmark -c aes-xts -s 512 2>/dev/null | tail -2 || echo "(not available)"
  echo "--- running stack (not touched)"; docker ps --format '{{.Names}}\t{{.Status}}' | grep -v partstream-bench || true
} > "$OUT/environment.txt" 2>&1
log "environment recorded in $OUT/environment.txt"

# --- fio -------------------------------------------------------------------------------
FIO_JOBS=(
  "rand4k_read  --rw=randread  --bs=4k --iodepth=32 --direct=1"
  "rand4k_write --rw=randwrite --bs=4k --iodepth=32 --direct=1"
  "seq1m_read   --rw=read      --bs=1M --iodepth=8  --direct=1"
  "seq1m_write  --rw=write     --bs=1M --iodepth=8  --direct=1"
  "wal8k_fdatasync --rw=write  --bs=8k --iodepth=1  --direct=0 --fdatasync=1"
)
run_fio() {   # run_fio <loc> <dir> <run>
  local loc="$1" dir="$2" run="$3" spec name
  for spec in "${FIO_JOBS[@]}"; do
    name="${spec%% *}"
    # shellcheck disable=SC2086
    docker run --rm --network none --name partstream-bench-fio --mount "type=bind,src=$dir,dst=/bench" \
      "$FIO_IMAGE" fio --name="$name" --directory=/bench --filename="fio-$name" --ioengine=libaio \
      --size="$FIO_SIZE" --runtime="$FIO_RUNTIME" --ramp_time=5 --time_based --group_reporting \
      --output-format=json ${spec#* } > "$OUT/raw/fio_${loc}_${name}_run${run}.json"
    docker run --rm --network none --mount "type=bind,src=$dir,dst=/bench" "$FIO_IMAGE" rm -f "/bench/fio-$name"
    log "  fio $loc $name run $run done"
  done
}

# --- pgbench ---------------------------------------------------------------------------
run_pgbench() {   # run_pgbench <loc> <dir> <run>
  local loc="$1" dir="$2" run="$3" pw
  pw="$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  in_box "$dir" "rm -rf /b/pgdata"
  docker run -d --name partstream-bench-pg --network none --shm-size=256m \
    --mount "type=bind,src=$dir,dst=/var/lib/postgresql/data" -e POSTGRES_PASSWORD="$pw" \
    -e PGDATA=/var/lib/postgresql/data/pgdata "$PG_IMAGE" \
    -c shared_buffers=256MB -c max_wal_size=2GB >/dev/null
  for _ in $(seq 1 60); do
    docker exec partstream-bench-pg pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1 && break; sleep 1
  done
  sleep 2
  docker exec partstream-bench-pg pgbench -U postgres -h 127.0.0.1 -i -q -s "$PGBENCH_SCALE" postgres >/dev/null 2>&1
  docker exec partstream-bench-pg psql -U postgres -h 127.0.0.1 -qc CHECKPOINT postgres
  docker exec partstream-bench-pg sh -c "cd /tmp && pgbench -U postgres -h 127.0.0.1 -c $PGBENCH_CLIENTS -j 2 \
      -T $PGBENCH_TIME -l --log-prefix=/tmp/pgb postgres" > "$OUT/raw/pgbench_${loc}_run${run}.txt" 2>&1
  # per-transaction latency (microseconds, column 3) -> sorted list for percentiles
  docker exec partstream-bench-pg sh -c "cat /tmp/pgb.* | awk '{print \$3}' | sort -n" \
    | gzip > "$OUT/raw/pgbench_${loc}_run${run}_latency_us.txt.gz"
  docker rm -f partstream-bench-pg >/dev/null
  in_box "$dir" "rm -rf /b/pgdata"
  log "  pgbench $loc run $run: $(grep -E '^tps' "$OUT/raw/pgbench_${loc}_run${run}.txt" | head -1)"
}

# --- main ------------------------------------------------------------------------------
for run in $(seq 1 "$RUNS"); do
  if (( run % 2 )); then order="encrypted plain"; else order="plain encrypted"; fi
  for loc in $order; do
    dir="$ENC_DIR"; [[ "$loc" == plain ]] && dir="$PLAIN_DIR"
    log "run $run/$RUNS: $loc ($dir)"
    run_fio "$loc" "$dir" "$run"
    run_pgbench "$loc" "$dir" "$run"
  done
done

"$PYTHON" "$ROOT/scripts/bench/storage_summary.py" "$OUT"
log "done: $OUT/summary.md"
