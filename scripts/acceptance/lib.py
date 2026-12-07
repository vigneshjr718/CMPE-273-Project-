"""Shared helpers for the acceptance run and tests/e2e/test_tracker_replay.py. Owner: D.

Python standard library only, so it runs on the VM without installing anything.
Everything public goes through the proxy (PARTSTREAM_URL, default http://localhost);
internal checks use `docker compose exec` (Postgres, Kafka, seller admin endpoints).
Never prints secrets: the seller admin token is only read inside the seller containers.
"""
from __future__ import annotations

import json
import os
import shlex
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BASE = os.environ.get("PARTSTREAM_URL", "http://localhost").rstrip("/")
COMPOSE = shlex.split(os.environ.get("PARTSTREAM_COMPOSE",
                                     "docker compose -f infra/docker-compose.yml --profile apps"))
BASH = os.environ.get("PARTSTREAM_BASH", "bash")   # Windows: point this at Git Bash's bash.exe
SETTLED_LINE = {"RESERVED", "DELIVERED", "UNFULFILLED", "RECONCILIATION_REQUIRED"}
APP_SERVICES = ("proxy", "order", "coordinator", "coordinator-intake", "coordinator-worker",
                "coordinator-relay", "tracker", "seller-1", "seller-2", "seller-3", "seller-4", "seller-5")


# ---- processes --------------------------------------------------------------------------
def sh(args, *, input: str | None = None, check: bool = True, timeout: float = 600) -> str:
    env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
    p = subprocess.run(args, cwd=ROOT, input=input, capture_output=True, text=True,
                       timeout=timeout, env=env, encoding="utf-8", errors="replace")
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(args[:6])}... exited {p.returncode}: {(p.stderr or p.stdout)[-600:]}")
    return p.stdout


def host_path(path: str) -> Path:
    """Git Bash prints /c/Users/...; Python on Windows needs C:/Users/... (no-op on Linux)."""
    if os.name == "nt" and len(path) > 2 and path[0] == "/" and path[2] == "/":
        path = f"{path[1].upper()}:{path[2:]}"
    return Path(path)


def compose(*args, **kw) -> str:
    return sh([*COMPOSE, *args], **kw)


def running_services() -> list[str]:
    return compose("ps", "--status", "running", "--services").split()


def psql(db: str, sql: str) -> list[list[str]]:
    out = compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-AtX",
                  "-F", "\t", "-v", "ON_ERROR_STOP=1", "-c", sql)
    return [line.split("\t") for line in out.splitlines() if line]


def psql_value(db: str, sql: str) -> str:
    rows = psql(db, sql)
    return rows[0][0] if rows else ""


def q(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


# ---- HTTP through the proxy -------------------------------------------------------------
def http(method: str, path: str, body=None, headers=None, timeout: float = 15):
    data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"content-type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status, raw = r.status, r.read()
    except urllib.error.HTTPError as e:
        status, raw = e.code, e.read()
    try:
        return status, json.loads(raw)
    except ValueError:
        return status, raw.decode("utf-8", "replace")


def order_body(lines) -> dict:
    """lines: [(part_id, quantity, needed_in_hours), ...]"""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    return {"lines": [{"part_id": p, "quantity": n, "needed_by": (now + timedelta(hours=h)).isoformat()}
                      for p, n, h in lines]}


def place_order(lines, key: str | None = None):
    key = key or f"acc-{uuid.uuid4()}"
    status, body = http("POST", "/api/orders", order_body(lines), {"Idempotency-Key": key})
    if status != 202:
        raise RuntimeError(f"POST /api/orders -> {status} {body}")
    return body["order_id"], key


def status_of(order_id: str):
    return http("GET", f"/api/status/orders/{order_id}")


def wait_status(order_id: str, done=None, timeout: float = 120):
    """Polls the public status API; returns (final body or None, list of transitions)."""
    done = done or (lambda b: all(l["status"] in SETTLED_LINE for l in b["lines"]))
    t0, seen, last = time.monotonic(), [], None
    while time.monotonic() - t0 < timeout:
        code, body = status_of(order_id)
        if code == 200:
            key = f"{body['status']} [" + ", ".join(
                f"{l['status']}@{(l['selected_seller'] or {}).get('seller_id', '-')}" for l in body["lines"]) + "]"
            if not seen or seen[-1][1] != key:
                seen.append((round(time.monotonic() - t0, 1), key))
            last = body
            if done(body):
                return body, seen
        elif not seen or seen[-1][1] != f"HTTP {code}":
            seen.append((round(time.monotonic() - t0, 1), f"HTTP {code}"))
        time.sleep(0.5)
    return None, seen


def line_summary(body) -> list[dict]:
    return [{"part_id": l["part_id"], "status": l["status"], "reason": l["reason"],
             "seller": (l["selected_seller"] or {}).get("seller_id"),
             "attempts": [f"{a['seller_id']}:{a['outcome']}" for a in l["attempts"]]}
            for l in (body or {}).get("lines", [])]


# ---- sellers (admin endpoints, internal network only) -------------------------------------
_ADMIN = ("import os,sys,urllib.request as u, urllib.error as e\n"
          "m,p,b=sys.argv[1:4]\n"
          "r=u.Request('http://localhost:'+os.environ['PORT']+p,data=(b.encode() if b else None),method=m,"
          "headers={'X-Admin-Token':os.environ.get('ADMIN_TOKEN',''),'content-type':'application/json'})\n"
          "try:\n x=u.urlopen(r,timeout=30); print(x.status); print(x.read().decode())\n"
          "except e.HTTPError as x: print(x.code); print(x.read().decode())\n")


def seller_admin(n: int, method: str, path: str, body=None):
    out = compose("exec", "-T", f"seller-{n}", "python", "-c", _ADMIN, method, path,
                  "" if body is None else json.dumps(body)).splitlines()
    code, text = int(out[0]), "\n".join(out[1:])
    try:
        return code, json.loads(text) if text else None
    except ValueError:
        return code, text


def stock_part(sellers, qty: int, tag: str) -> str:
    """Creates a fresh part that ONLY the given sellers stock (qty each)."""
    part = f"ACC-{tag}-{uuid.uuid4().hex[:8]}".upper()
    for n in sellers:
        code, body = seller_admin(n, "POST", "/admin/inventory", {"part_id": part, "add_quantity": qty})
        if code != 200:
            raise RuntimeError(f"seller-{n} restock -> {code} {body}")
    return part


def inventory(n: int, part: str) -> dict:
    code, body = seller_admin(n, "GET", f"/admin/inventory?part_id={part}")
    items = body.get("items", []) if isinstance(body, dict) else []
    return items[0] if items else {}


def add_fault(n: int, rule: dict) -> dict:
    code, body = seller_admin(n, "POST", "/admin/faults", rule)
    if code != 201:
        raise RuntimeError(f"seller-{n} fault -> {code} {body}")
    return body


def clear_faults(sellers=range(1, 6)) -> None:
    for n in sellers:
        seller_admin(n, "DELETE", "/admin/faults")


def seller_reservations(order_id: str) -> dict[str, int]:
    return {f"seller-{n}": int(psql_value(f"seller{n}_db",
            f"SELECT count(*) FROM reservations WHERE order_id = {q(order_id)}")) for n in range(1, 6)}


# ---- Kafka ------------------------------------------------------------------------------
KAFKA_BIN = "/opt/kafka/bin"


def group_lag(group: str) -> int | None:
    out = compose("exec", "-T", "kafka", f"{KAFKA_BIN}/kafka-consumer-groups.sh", "--bootstrap-server",
                  "localhost:9092", "--describe", "--group", group, check=False)
    lags = [int(p[5]) for p in (l.split() for l in out.splitlines())
            if len(p) > 5 and p[0] == group and p[5].isdigit()]
    return sum(lags) if lags else None


def wait_lag_zero(group: str, timeout: float = 120) -> int | None:
    t0 = time.monotonic()
    while True:
        lag = group_lag(group)
        if lag == 0 or time.monotonic() - t0 > timeout:
            return lag
        time.sleep(1)


def kafka_messages(topic: str, key: str, timeout_ms: int = 8000) -> list[str]:
    out = compose("exec", "-T", "kafka", f"{KAFKA_BIN}/kafka-console-consumer.sh", "--bootstrap-server",
                  "localhost:9092", "--topic", topic, "--from-beginning", "--timeout-ms", str(timeout_ms),
                  "--property", "print.key=true", "--property", "key.separator=|", check=False, timeout=120)
    return [l.split("|", 1)[1] for l in out.splitlines() if l.startswith(key + "|")]


def kafka_produce(topic: str, key: str, value: str) -> None:
    compose("exec", "-T", "kafka", f"{KAFKA_BIN}/kafka-console-producer.sh", "--bootstrap-server",
            "localhost:9092", "--topic", topic, "--property", "parse.key=true",
            "--property", "key.separator=|", input=f"{key}|{value}\n")


# ---- tracker DB -------------------------------------------------------------------------
def tracker_snapshot() -> dict[str, tuple[str, int]]:
    return {r[0]: (r[1], int(r[2])) for r in psql("tracker_db",
            "SELECT order_id, status, state_version FROM order_status")}


def tracker_duplicate_history() -> int:
    return int(psql_value("tracker_db", "SELECT count(*) FROM (SELECT event_id FROM status_history "
                                        "GROUP BY event_id HAVING count(*) > 1) d"))
