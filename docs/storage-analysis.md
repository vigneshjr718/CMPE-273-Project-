# Storage analysis

> Shared document (C + D). **Part 1 (seller DB workload and schema) is Package C.**
> Part 2 (deployed volumes, encryption, key handling, backup/restore) is D's to fill in.

## Part 1 — Seller database workload and schema (Package C)

### 1.1 What the seller stores and why

| Table | Purpose | Write pattern | Growth |
|---|---|---|---|
| `inventory` | Current stock per part: `total`, `available`, `reserved`, `delivered` | In-place UPDATE of one row per reserve, cancel or deliver | Fixed: ~40 rows per seller |
| `reservations` | One row per successful reserve; status + delivery state | INSERT once, then 1–3 UPDATEs (ship, deliver, cancel) | Append-mostly: 1 row per reservation |
| `idempotency_records` | Durable truth per operation key: outcome (`RESERVED`/`REJECTED`/`FENCED`), `status_version`, cancellation receipt | INSERT once; UPDATE on rejection, version bump or fence, always in the same transaction as the change | Append-mostly: 1 row per key ever seen |

Nothing is deleted. The idempotency guarantee ("same key → same outcome, even
after restart") is only as long as the record exists. Keeping records forever is
fine at our scale (§1.4). If we ever add a retention purge, it must be longer
than the coordinator's longest retry and reconciliation window.

### 1.2 Why a relational DB with row-level locking (and not, e.g., a KV store)

The seller's correctness requirements map directly onto PostgreSQL features:

| Requirement | Mechanism |
|---|---|
| Two requests for the last unit → only one succeeds | `UPDATE inventory … WHERE available_quantity >= q` takes the row lock; under READ COMMITTED the second transaction re-evaluates the predicate after the first commits and updates 0 rows |
| Stock never negative; units never created or lost | `CHECK (available >= 0)` and `CHECK (available + reserved + delivered = total)`. A buggy code path aborts instead of corrupting data |
| ≤ 1 stock effect per operation key, concurrent duplicates included | `idempotency_records.operation_key` PRIMARY KEY + `INSERT … ON CONFLICT DO NOTHING`: the second inserter **blocks** until the first commits, then sees its outcome |
| Reserve, stock change and idempotency record agree after a crash | All three in **one transaction** (one DB function call). There is no state where stock moved but the key has no record, or the reverse |
| Repeated cancel restores stock once | `SELECT … FOR UPDATE` on the reservation; the status check and restore run under the lock |
| Late reserve after the coordinator gave up | Tombstone row (`outcome = FENCED`, receipt) occupies the key, so the late request hits the conflict path |
| Stale or reordered observations are detectable | `status_version` bumped in the same transaction as each change; never derived from clocks |

All stock-changing logic lives in three PL/pgSQL functions
(`seller_reserve`, `seller_cancel_operation`, `seller_set_delivery`).
Each API write is **one round-trip and one transaction**. The exact production code
path is what the race tests exercise.

Lock order is always `idempotency_records` → `reservations` → `inventory`, so the
paths cannot deadlock each other. Across 1.05 M mixed concurrent operations
(1–64 clients, including concurrent cancel and deliver) there were 0 failed
transactions and 0 deadlocks.

### 1.3 Durability assumptions

* A `201`/`200` is sent only after COMMIT. With Postgres defaults
  (`synchronous_commit = on`, `fsync = on`) the WAL is flushed first, so an
  acknowledged reservation survives a crash or VM reboot **as long as the data
  directory is on a persistent volume** (D: Part 2).
* A 503 from the seller is only sent before commit (injected errors, DB down,
  statement timeout → rollback). A **timeout** may hide either outcome. That is why
  lookup-by-key exists.
* Fault rules are in memory on purpose. They are test scaffolding, not state.

### 1.4 Size estimate

Measured on PostgreSQL 16 after a 118k-operation stress run (so including
update bloat and all indexes):

| Table | Bytes per row (heap + indexes) |
|---|---|
| `reservations` | ~525 B |
| `idempotency_records` | ~195 B with an empty body; ~350 B with a real request body |
| `inventory` | negligible (40 rows) |

≈ **0.9 KB per reservation attempt** on the chosen seller. Even 100,000 attempts
per seller is < 100 MB. Storage volume is not a concern for this project. Durability
and isolation are.

### 1.5 Measured throughput (DB layer only)

From `benchmarks/inventory/db/run_pgbench.sh` (see `benchmarks/inventory/README.md`
for method, hardware and the full table). Short version:

* Reserves spread over many parts scale with clients until CPU-bound.
* Reserves on **one hot part** plateau at a single row's commit rate, whatever the
  concurrency. That is the expected cost of strict last-unit correctness: one
  serialization point per part. Latency rises with concurrency, throughput does not.
* Every run ended with **0 invariant violations** (no oversell, no lost units,
  no duplicate per key, no fenced key holding stock).

### 1.6 Isolation between services

`infra/db-init/init.sql` creates one role per service (`order_svc`, `coordinator`,
`tracker`, `seller1` … `seller5`), makes it
the owner of exactly one database, and revokes `CONNECT` from `PUBLIC`.
Verified through D's db-init runner: `seller1` → `seller2_db` and `coordinator` →
`seller3_db` give `FATAL: permission denied for database`. Passwords come from `infra/.env` as psql
variables (never in the repo) and are re-applied on every deploy, so rotation =
edit `.env` + redeploy. An empty or missing password aborts the role
transaction, so nothing changes.

---

## Part 2 — Deployment storage (Package D)

Provisioning steps: [infra/cloud/provision.md](../infra/cloud/provision.md). Operations
(backup, restore, reboot test, key handling): [docs/runbook.md](runbook.md).

### 2.1 Where the data lives

One GCP VM (`e2-standard-2`, 2 vCPU / 8 GB, `us-west1-b`) runs the whole stack with Docker
Compose. Two persistent disks:

| Disk | Type / size | Holds | Encryption |
|---|---|---|---|
| Boot `partstream-vm` | pd-balanced, 30 GB, Ubuntu 24.04 | OS, repo checkout, `infra/.env`, `~/partstream-secrets.txt`, LUKS keyfile | GCP default (Google-managed keys) |
| Data `partstream-data` | pd-balanced, 20 GB, deletion rule "keep disk", snapshot schedule | `/mnt/data`: Docker data-root, so every image, container and named volume; `/mnt/data/backups` | LUKS2 inside the VM **plus** GCP default |

| Named volume | Contents | Recreated from |
|---|---|---|
| `postgres-data` | One Postgres 16 server, 8 databases: `order_db`, `coordinator_db`, `tracker_db`, `seller1_db` … `seller5_db` | `scripts/backup.sh` dumps |
| `kafka-data` | `order.created`, `workflow.events` (`retention.ms=-1`), consumer offsets | Not backed up; producers' databases are the system of record (2.6) |
| `caddy-data` | Proxy state (no TLS certificates while serving plain HTTP) | Nothing to restore |

Durability inside the VM: Postgres keeps its defaults (`fsync=on`, `synchronous_commit=on`), so
a commit is acknowledged only after its WAL is flushed to the data disk. Kafka runs with
`acks=all` producers on a single broker (replication factor 1).

### 2.2 Encryption design

- **Layering.** GCP already encrypts every persistent disk at rest with Google-managed keys. On
  top of that, the data disk is a LUKS2 volume opened inside the guest (`dm-crypt`,
  `aes-xts-plain64` with a 512-bit key, the LUKS2 default), formatted ext4 and mounted at
  `/mnt/data`. Google's storage layer only ever receives ciphertext for this disk.
- **What it protects.** Anyone who obtains the data disk or one of its snapshots *without* the
  boot disk: a detached or cloned disk, a snapshot shared by mistake, a disk reused after
  deletion. They get ciphertext only.
- **Unattended boot.** A random 4 KiB keyfile (`/etc/luks/partstream-data.key`, root, mode 400)
  is on the boot disk and referenced in `/etc/crypttab`, so the VM unlocks and mounts the disk
  by itself after a reboot.
- **Fail closed.** Docker's systemd unit has `RequiresMountsFor=/mnt/data`, and its data-root is
  `/mnt/data/docker`. If the unlock fails, Docker does not start, so no service writes data to
  the unencrypted boot disk by mistake. `deploy.sh` refuses to deploy unless `/mnt/data` is
  mounted and Docker's root is on it. `nofail` keeps the VM bootable and reachable over SSH.
- **Everything stateful is covered** because the Docker data-root is on the encrypted disk:
  Postgres, Kafka, container logs and the backup directory.

### 2.3 Key handling

- The keyfile is the only LUKS key slot in use, and it sits on the boot disk. Root on the
  running VM, or anyone holding both the boot disk (or its snapshots) and the data disk, can
  decrypt. This is the price of unattended reboots (see 2.4 for the alternatives).
- An offline copy of the keyfile is kept outside GCP (runbook "LUKS key"). Losing both the boot
  disk and that copy makes the data disk and its snapshots unrecoverable. The logical backups in
  `/mnt/data/backups` are on the same disk, so they should also be copied off the VM.
- Rotation: `cryptsetup luksAddKey` with a new keyfile, update `/etc/crypttab`, reboot test,
  then `luksKillSlot` the old slot. This changes the key that unlocks the volume key, not the
  volume key itself; re-encrypting the data needs `cryptsetup reencrypt`.
- Service secrets (Postgres superuser, one password per service role, seller admin token) are
  `openssl rand -hex 16` values in `~/partstream-secrets.txt` and `infra/.env` (mode 600, never
  in git). `db-init` re-applies the role passwords on every start, so rotation is "edit
  `infra/.env`, redeploy".

### 2.4 Alternatives considered

| Option | Protects against | Cost / why not chosen |
|---|---|---|
| GCP default encryption only | Physical media theft at Google | No protection if a disk or snapshot is exposed inside the project; nothing to show for the course requirement |
| CMEK (Cloud KMS key on the disk) | Same as default, plus key revocation and audit in KMS | Key custody stays in GCP; data is still plaintext to the guest and to anyone who can attach the disk in the project |
| CSEK (customer-supplied key) | Disk unusable without the key we supply | Key must be supplied on every start through the API; easy to lock ourselves out |
| LUKS, passphrase typed at boot | Also against boot-disk theft | No unattended reboot; the demo VM must come back on its own |
| LUKS, key fetched from Secret Manager / KMS at boot | Separates the key from the disks; access is logged and revocable | More moving parts (service account, boot script, network before mount) for a one-VM class project |
| **LUKS, keyfile on the boot disk (chosen)** | Data disk or its snapshots exposed on their own | Does not protect against root on the VM or against the boot and data disks together |
| Postgres-level encryption (pgcrypto columns) | Specific fields, even from DB admins | Application changes in every service; Kafka and logs stay plaintext |

### 2.5 Measured encryption overhead

**Method** ([scripts/bench/storage-encryption.sh](../scripts/bench/storage-encryption.sh)):
the same tests run against a directory on the LUKS data disk (`/mnt/data`) and one on the
unencrypted boot disk. Both are pd-balanced, so the main difference is dm-crypt. Each test runs
in a throwaway container with no network and its own bind-mounted directory, so the running
stack is not touched. Defaults: 3 runs, and each run alternates which location goes first.

| Test | What it stands for |
|---|---|
| fio 4k random read / write, O_DIRECT, iodepth 32 | Index and heap page access |
| fio 1M sequential read / write, O_DIRECT, iodepth 8 | Dumps, restores, Kafka segment reads |
| fio 8k sequential writes, `fdatasync` after each, iodepth 1 | Postgres WAL commit path (the latency every acknowledged order waits for) |
| pgbench TPC-B-like, scale 50, 8 clients, 60 s, on a throwaway postgres:16 | Whole-database transaction throughput and per-transaction latency |

Reported per test and location: every run's throughput, mean ± sample stdev, mean latency and
p95 latency. Overhead = (plain − encrypted) / plain.

**Results** (VM run `20261207T021810Z`, raw data and per-run values in
[benchmarks/results/storage-encryption/20261207T021810Z/](../benchmarks/results/storage-encryption/20261207T021810Z/summary.md)):

- VM: GCP e2-standard-2 (2 vCPU Intel Xeon @ 2.20 GHz, 7.7 GiB), us-west1-b, kernel 7.0.0-1017-gcp.
  The CPU has AES-NI.
- Encrypted: `/mnt/data` on `/dev/mapper/partstream_data` (LUKS2, aes-xts-plain64, 512-bit key,
  4096-byte sectors), 20 GB pd-balanced. Plain: `/var/tmp` on `/dev/sda1`, the 30 GB pd-balanced
  boot disk. Both ext4.
- `cryptsetup benchmark` aes-xts 512b: 837 MiB/s encrypt, 1017 MiB/s decrypt (in memory). That
  is more than 5× the disk's throughput cap.
- Settings: 3 runs, alternating which location goes first. fio 30 s per test (5 s ramp) on a
  2 GiB file; pgbench `-s 50 -c 8 -T 60`. fio 3.36, PostgreSQL 16.16.

| Test | Unit | Plain (boot disk) | Encrypted (LUKS) | Overhead | Mean latency plain / enc (ms) | p95 latency plain / enc (ms) |
|---|---|---|---|---|---|---|
| fio 4k random read | IOPS | 3281.7 ± 2.9 | 3280.5 ± 3.6 | 0.0 % | 9.72 / 9.73 | 10.55 / 10.55 |
| fio 4k random write | IOPS | 3272.1 ± 12.8 | 3210.5 ± 15.3 | 1.9 % | 9.75 / 9.93 | 10.68 / 10.95 |
| fio 1M sequential read | MiB/s | 153.9 ± 0.1 | 154.0 ± 0.0 | 0.0 % | 51.8 / 51.8 | 52.9 / 52.7 |
| fio 1M sequential write | MiB/s | 153.7 ± 0.1 | 153.8 ± 0.0 | 0.0 % | 51.7 / 51.0 | 53.4 / 72.9 |
| fio 8k write + fdatasync (WAL-like) | writes/s | 397.4 ± 16.9 | 323.4 ± 14.7 | **18.6 %** | 2.47 / 3.03 | 4.00 / 5.53 |
| pgbench TPC-B-like | TPS | 572.7 ± 69.4 | 587.9 ± 126.6 | −2.7 % (noise) | 14.1 / 14.1 | 33.3 / 32.8 |

Mean ± sample stdev over 3 runs. Overhead = (plain − encrypted) / plain, so a negative value
means encrypted was faster.

What the numbers say:

- **Throughput-bound I/O: no measurable cost.**
  - Random 4k reads and both sequential tests land on the same ceiling on both disks:
    about 3,280 IOPS and 154 MiB/s. That ceiling is the disks' provisioned limit, not dm-crypt.
  - Random 4k writes lose 1.9 % (about 60 IOPS), which is just outside run-to-run spread.
  - With AES-NI, the cipher is far faster than the disk, so encryption never becomes the
    bottleneck.
- **Sync-write latency: the one clear cost.**
  - Single 8k writes with `fdatasync` drop from 397 to 323 writes/s (18.6 %). Mean latency per
    write plus sync rises from 2.5 to 3.0 ms (+0.56 ms), and p95 from 4.0 to 5.5 ms.
  - The three runs do not overlap: plain 379–411, encrypted 308–337. At iodepth 1, every
    write waits for encryption and for dm-crypt's extra queueing before the flush.
  - Postgres commits follow this path, so each acknowledged commit waits about 0.5 ms longer.
  - Sequential 1M writes also show a longer tail (p95 53 → 73 ms) at the same throughput.
- **Whole database: no measurable difference.**
  - pgbench averages 573 vs 588 TPS, but runs vary by ±69 and ±127 TPS (442–667 across all
    six runs). The 2.7 % gap is well inside that noise.
  - With 8 clients, Postgres groups commits, so the extra sync latency is spread over several
    transactions. Checkpoint timing and the shared vCPUs dominate the variation.
  - Mean transaction latency is 14.1 ms on both disks.
  - For this workload (a few orders per second), the encryption cost is not visible.

### 2.6 Backup and restore

- `scripts/backup.sh` writes one `pg_dump` (custom format) per database, the roles
  (`pg_dumpall --globals-only`) and `SHA256SUMS` to `/mnt/data/backups/<stamp>/`, mode 600.
  Each database is consistent on its own; the 8 databases are dumped one after another.
- `scripts/restore.sh --yes [--replay-tracker] <dir> [db ...]` checks the checksums, drops and
  recreates each named database, and refuses while a service that uses one of them is running.
  `--replay-tracker` rewinds the tracker's consumer group, so events newer than the backup are
  replayed (deduplicated by `event_id`).
- **Kafka is not backed up.** Events are kept forever on `kafka-data`. The tracker's database
  is a projection and can be rebuilt from Kafka, and the producers' databases (order,
  coordinator) are the system of record.
- **Verified (locally, full stack):** all 8 databases backed up and restored with
  `restore.sh`, with identical row counts per database. Privileges survived (a seller role
  still cannot connect to another seller's database), and the stack accepted orders right
  after.
- **Verified on the VM** by the acceptance run
  ([docs/evidence/acceptance-20261207T025101Z/](evidence/acceptance-20261207T025101Z/summary.md),
  main at e3f2cce, 14/14 passed):
  - `backup_restore_per_database` pauses the apps, counts rows per table, takes a backup,
    restores every dump into a throwaway Postgres container and compares the counts table by
    table. Live data is not touched.
    - VM result: all 8 databases match (coordinator_db 277 rows, order_db 69, seller1–5_db
      133/100/105/98/95, tracker_db 399). Took 64.6 s.
  - `tracker_restore_and_replay` (`tests/e2e/test_tracker_replay.py`) restores an older
    `tracker_db` on the live stack with `--replay-tracker`. An order placed after the backup
    comes back, no order loses state and no event is applied twice.
    - VM result: 24 orders after replay, 0 missing, 0 regressed, 0 duplicate history rows,
      lag 0, no new dead letters. Took 175.1 s.

### 2.7 Restart and recreation behaviour

From the acceptance run, verified locally and on the VM
([evidence](evidence/acceptance-20261207T025101Z/summary.md)):
- Containers are recreated (`up --force-recreate`, Postgres and Kafka included) without data
  loss: every order keeps its status, and no table shrinks.
  - VM: all 14 containers recreated, 17 orders and every table count intact, and a new order
    reached RESERVED.
- Orders placed while the coordinator's consumers and the tracker are stopped wait in Kafka and
  complete after the start.
  - VM: status API returned 502 while down, lag 1, then RESERVED after the start.
- A worker killed with SIGKILL during quoting resumes the order with exactly one seller
  reservation.
- After a VM reboot the disk unlocks and mounts, and Docker starts the stack
  (`restart: unless-stopped`).
  - VM (2026-12-07): verified. All 14 services came back with no manual steps, and the
    health-checked ones were healthy within about 1 minute. See the runbook "Reboot test".

### 2.8 Limitations

- **Single points of failure:** one VM, one Postgres, one Kafka broker (replication factor 1),
  one zone. Persistent disks survive VM loss, but nothing fails over automatically.
- **Backups are on the same encrypted disk** until copied off the VM. Snapshots and backups both
  depend on the keyfile, whose only other copy is offline.
- **Cross-database consistency:** dumps are taken one database after another. A restore of
  `order_db` or `coordinator_db` alone can disagree with Kafka offsets and with other databases,
  and only the tracker has an automatic replay path.
- **Benchmark scope:**
  - The plain baseline is the boot disk (30 GB pd-balanced), which also carries the OS.
    The data disk is a separate 20 GB pd-balanced disk.
  - Both disks hit the same caps (~3,280 IOPS, ~154 MiB/s), so the throughput comparison is
    fair. The sync-write latency gap (2.5 vs 3.0 ms) may partly reflect differences between
    the two disks and their attachment paths, not only dm-crypt.
  - Isolating dm-crypt exactly would need two identical disks, one encrypted and one not.
  - Three runs per test. pgbench varies ±12–22 % between runs, so differences under about
    20 % in TPS cannot be resolved.
  - The VM's own I/O and CPU caps apply to both.
  - The page cache absorbs reads that fit in 8 GB, so the fio tests use O_DIRECT and pgbench
    measures commit- and checkpoint-bound throughput.
  - Run the benchmark while the stack is idle; it still shares CPU with the running services.
- **Key on the boot disk:** see 2.3. A key held off the VM (Secret Manager/KMS) is the next step
  if the threat model includes boot-disk exposure.
