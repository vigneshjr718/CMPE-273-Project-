"""Summarize scripts/bench/storage-encryption.sh raw results. Owner: D.

    python3 scripts/bench/storage_summary.py benchmarks/results/storage-encryption/<stamp>

Writes summary.json and summary.md next to raw/. Per test and location: every run's value,
mean and sample stdev of throughput, mean of the per-run mean latency, and p95 latency
(fio: mean of each run's completion-latency p95; pgbench: p95 over all transactions of all
runs). Overhead = encrypted vs plain, from the means.
"""
from __future__ import annotations

import gzip
import json
import re
import statistics
import sys
from pathlib import Path

LOCS = ("plain", "encrypted")
FIO = {"rand4k_read": ("read", "IOPS"), "rand4k_write": ("write", "IOPS"),
       "seq1m_read": ("read", "MiB/s"), "seq1m_write": ("write", "MiB/s"),
       "wal8k_fdatasync": ("write", "writes/s")}


def stats(values):
    return {"runs": [round(v, 2) for v in values], "mean": round(statistics.mean(values), 2),
            "stdev": round(statistics.stdev(values), 2) if len(values) > 1 else 0.0}


def fio_metrics(path: Path):
    job = json.loads(path.read_text(encoding="utf-8"))["jobs"][0]
    test = path.stem.split("_", 2)[2].rsplit("_run", 1)[0]
    side, unit = FIO[test]
    d = job[side]
    value = d["bw"] / 1024 if unit == "MiB/s" else d["iops"]
    lat = d.get("clat_ns") or d.get("lat_ns")
    p95 = (lat.get("percentile") or {}).get("95.000000", 0) / 1e6
    mean_ms = lat["mean"] / 1e6
    if test == "wal8k_fdatasync":            # the fdatasync is the cost: report write + sync
        sync = job.get("sync", {}).get("lat_ns", {})
        if sync:
            mean_ms += sync.get("mean", 0) / 1e6
            p95 += (sync.get("percentile") or {}).get("95.000000", 0) / 1e6
    return test, value, mean_ms, p95


def main(out: Path):
    raw = out / "raw"
    result = {"fio": {}, "pgbench": {}}
    for path in sorted(raw.glob("fio_*_run*.json")):
        loc = path.stem.split("_")[1]
        test, value, mean_ms, p95 = fio_metrics(path)
        r = result["fio"].setdefault(test, {"unit": FIO[test][1]}).setdefault(loc, {"v": [], "m": [], "p": []})
        r["v"].append(value); r["m"].append(mean_ms); r["p"].append(p95)
    for test, r in result["fio"].items():
        for loc in LOCS:
            if loc in r:
                v = r[loc]
                r[loc] = {"throughput": stats(v["v"]), "lat_mean_ms": round(statistics.mean(v["m"]), 3),
                          "lat_p95_ms": round(statistics.mean(v["p"]), 3),
                          "lat_p95_ms_worst_run": round(max(v["p"]), 3)}
    for loc in LOCS:
        tps, lat_avg, lat_all = [], [], []
        for txt in sorted(raw.glob(f"pgbench_{loc}_run*.txt")):
            body = txt.read_text(encoding="utf-8", errors="replace")
            m = re.search(r"^tps = ([\d.]+)", body, re.M)
            a = re.search(r"latency average = ([\d.]+) ms", body)
            if m:
                tps.append(float(m.group(1)))
            if a:
                lat_avg.append(float(a.group(1)))
            gz = txt.with_name(txt.stem + "_latency_us.txt.gz")
            if gz.exists():
                lat_all += [int(x) for x in gzip.open(gz, "rt").read().split()]
        if tps:
            lat_all.sort()
            result["pgbench"][loc] = {
                "tps": stats(tps), "lat_mean_ms": round(statistics.mean(lat_avg), 3) if lat_avg else None,
                "lat_p95_ms": round(lat_all[int(0.95 * (len(lat_all) - 1))] / 1000, 3) if lat_all else None,
                "transactions": len(lat_all)}

    def overhead(plain, enc):
        return None if not plain else round((plain - enc) / plain * 100, 1)

    rows = []
    for test, r in result["fio"].items():
        if all(l in r for l in LOCS):
            p, e = r["plain"], r["encrypted"]
            r["throughput_overhead_pct"] = overhead(p["throughput"]["mean"], e["throughput"]["mean"])
            rows.append((f"fio {test}", r["unit"], p["throughput"], e["throughput"], r["throughput_overhead_pct"],
                         p["lat_mean_ms"], e["lat_mean_ms"], p["lat_p95_ms"], e["lat_p95_ms"]))
    pg = result["pgbench"]
    if all(l in pg for l in LOCS):
        pg["tps_overhead_pct"] = overhead(pg["plain"]["tps"]["mean"], pg["encrypted"]["tps"]["mean"])
        rows.append(("pgbench TPC-B", "TPS", pg["plain"]["tps"], pg["encrypted"]["tps"], pg["tps_overhead_pct"],
                     pg["plain"]["lat_mean_ms"], pg["encrypted"]["lat_mean_ms"],
                     pg["plain"]["lat_p95_ms"], pg["encrypted"]["lat_p95_ms"]))
    (out / "summary.json").write_text(json.dumps(result, indent=1), encoding="utf-8")

    env = (out / "environment.txt").read_text(encoding="utf-8", errors="replace") if (out / "environment.txt").exists() else ""
    head = [l for l in env.splitlines() if re.match(r"^(machine_type|zone|cpu|aes_ni|runs|encrypted_dir|plain_dir|fio|postgres):", l)]
    fmt = lambda s: f"{s['mean']:.1f} ± {s['stdev']:.1f}"  # noqa: E731
    md = [f"# Storage encryption benchmark {out.name}", "", *[f"- {l}" for l in head], "",
          "Throughput: mean ± sample stdev over runs (higher is better). Latency in ms (lower is "
          "better); p95 is per-request completion latency. Overhead = (plain − encrypted) / plain.", "",
          "| Test | Unit | Plain (boot disk) | Encrypted (LUKS) | Overhead | Mean lat plain / enc | p95 lat plain / enc |",
          "|---|---|---|---|---|---|---|"]
    for name, unit, p, e, ov, pm, em, pp, ep in rows:
        md.append(f"| {name} | {unit} | {fmt(p)} | {fmt(e)} | {ov:+.1f} % | {pm} / {em} | {pp} / {ep} |")
    md += ["", "Per-run values: summary.json. Raw fio JSON and pgbench output: raw/. Environment: environment.txt."]
    (out / "summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print("\n".join(md))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
