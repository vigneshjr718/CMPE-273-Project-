# Storage encryption benchmark 20261207T021810Z

- machine_type: e2-standard-2
- zone: us-west1-b
- cpu: Intel(R) Xeon(R) CPU @ 2.20GHz (2 vCPU)
- aes_ni: yes
- fio: fio-3.36
- postgres: postgres (PostgreSQL) 16.16 (Debian 16.16-1.pgdg13+1)
- runs: 3  fio_runtime_s: 30  fio_size: 2G  pgbench: -s 50 -c 8 -T 60
- encrypted_dir: /mnt/data/bench-storage on /dev/mapper/partstream_data ext4
- plain_dir: /var/tmp/partstream-bench on /dev/sda1 ext4

Throughput: mean ± sample stdev over runs (higher is better). Latency in ms (lower is better); p95 is per-request completion latency. Overhead = (plain − encrypted) / plain.

| Test | Unit | Plain (boot disk) | Encrypted (LUKS) | Overhead | Mean lat plain / enc | p95 lat plain / enc |
|---|---|---|---|---|---|---|
| fio rand4k_read | IOPS | 3281.7 ± 2.9 | 3280.5 ± 3.6 | +0.0 % | 9.724 / 9.725 | 10.551 / 10.551 |
| fio rand4k_write | IOPS | 3272.1 ± 12.8 | 3210.5 ± 15.3 | +1.9 % | 9.752 / 9.927 | 10.682 / 10.945 |
| fio seq1m_read | MiB/s | 153.9 ± 0.1 | 154.0 ± 0.0 | -0.0 % | 51.82 / 51.78 | 52.866 / 52.691 |
| fio seq1m_write | MiB/s | 153.7 ± 0.1 | 153.8 ± 0.0 | -0.0 % | 51.748 / 51.018 | 53.39 / 72.876 |
| fio wal8k_fdatasync | writes/s | 397.4 ± 16.9 | 323.4 ± 14.7 | +18.6 % | 2.471 / 3.033 | 4.001 / 5.525 |
| pgbench TPC-B | TPS | 572.7 ± 69.4 | 587.9 ± 126.6 | -2.7 % | 14.099 / 14.105 | 33.253 / 32.761 |

Per-run values: summary.json. Raw fio JSON and pgbench output: raw/. Environment: environment.txt.
