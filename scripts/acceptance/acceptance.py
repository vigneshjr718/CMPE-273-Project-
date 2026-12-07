"""Cloud acceptance run. Owner: D. Start it with scripts/acceptance/run.sh (see there).

Each check drives the deployed stack through the proxy (PARTSTREAM_URL) and verifies the
result with internal commands. Evidence: docs/evidence/acceptance-<UTC stamp>/
  summary.md        one row per check (PASS/FAIL + key facts)
  <check>.json      what was sent, observed status transitions, DB counts
  environment.txt   commit, compose ps, versions (no secrets)
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib import (APP_SERVICES, BASE, BASH, ROOT, add_fault, host_path, clear_faults, compose, group_lag,  # noqa: E402
                 http, inventory, kafka_messages, kafka_produce, line_summary, order_body, place_order, psql,
                 psql_value, q, running_services, seller_admin, seller_reservations, sh, status_of, stock_part,
                 tracker_duplicate_history, wait_lag_zero, wait_status)

STAMP = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
OUT = ROOT / "docs" / "evidence" / f"acceptance-{STAMP}"
FAR = 300      # needed_by in hours: every seller (24-216 h) is eligible
CHECKS = []
ORDERS: list[str] = []   # every order this run created (for the recreation check)


def check(fn):
    CHECKS.append(fn)
    return fn


class Fail(AssertionError):
    pass


def expect(cond, msg):
    if not cond:
        raise Fail(msg)


def all_reserved(body):
    return body["status"] == "RESERVED" and all(l["status"] == "RESERVED" for l in body["lines"])


def order(lines, **kw):
    oid, key = place_order(lines, **kw)
    ORDERS.append(oid)
    return oid, key


# ---------------------------------------------------------------------------------------
@check
def proxy_blocks_fault_endpoints(ev):
    """Seller /admin/* (fault injection, restock) must not be reachable through the proxy."""
    marker = {"endpoint": "quotes", "delay_ms": 4321}
    tried = {}
    for method, path in [("POST", "/admin/faults"), ("GET", "/admin/faults"), ("POST", "/api/admin/faults"),
                         ("POST", "/api/orders/../admin/faults"), ("POST", "/api/status/../../admin/faults"),
                         ("POST", "/seller-1/admin/faults"), ("POST", "/api/status/admin/faults"),
                         ("POST", "/admin/inventory"), ("GET", "/api/status/../admin/faults")]:
        code, _ = http(method, path, marker, {"X-Admin-Token": "guess"})
        tried[f"{method} {path}"] = code
    ev["proxy_responses"] = tried
    rules = {f"seller-{n}": [r for r in seller_admin(n, "GET", "/admin/faults")[1]["faults"]
                             if r.get("delay_ms") == 4321] for n in range(1, 6)}
    ev["marker_rules_on_sellers"] = rules
    expect(all(c in (404, 405) for c in tried.values()), f"unexpected proxy response: {tried}")
    expect(not any(rules.values()), "a fault rule sent through the proxy reached a seller")
    published = compose("ps", "--format", "{{.Service}} {{.Ports}}")
    ev["host_published_ports"] = [l for l in published.splitlines() if "->" in l]
    expect(all(l.startswith("proxy ") for l in ev["host_published_ports"]), "a service other than the proxy publishes a port")
    return f"{len(tried)} paths → 404/405; no rule reached any seller"


@check
def normal_order(ev):
    part = stock_part([1, 3], 10, "NORMAL")          # seller-1 (24 h) and seller-3 (48 h)
    oid, _ = order([(part, 2, FAR)])
    body, seen = wait_status(oid, all_reserved, 60)
    ev.update(order_id=oid, part=part, transitions=seen, lines=line_summary(body))
    expect(body, "did not reach RESERVED")
    expect(body["lines"][0]["selected_seller"]["seller_id"] == "seller-1", "fastest seller not chosen")
    code, stored = http("GET", f"/api/orders/{oid}")
    ev["order_service"] = {"http": code, "status": stored.get("status") if isinstance(stored, dict) else None}
    expect(code == 200, "order service lost the order")
    ev["seller1_stock_after"] = inventory(1, part)
    return f"RESERVED at seller-1 in {seen[-1][0]} s"


@check
def multi_seller_order(ev):
    a, b = stock_part([2], 5, "MULTI-A"), stock_part([4], 5, "MULTI-B")
    oid, _ = order([(a, 1, FAR), (b, 3, FAR)])
    body, seen = wait_status(oid, all_reserved, 60)
    ev.update(order_id=oid, transitions=seen, lines=line_summary(body))
    expect(body, "did not reach RESERVED")
    sellers = sorted(l["selected_seller"]["seller_id"] for l in body["lines"])
    expect(sellers == ["seller-2", "seller-4"], f"sellers {sellers}")
    return "line 1 → seller-2, line 2 → seller-4"


@check
def invalid_input(ev):
    before = int(psql_value("order_db", "SELECT count(*) FROM orders"))
    cases = {
        "no lines": {"lines": []},
        "quantity 0": {"lines": [{"part_id": "P1", "quantity": 0, "needed_by": "2030-01-01T00:00:00Z"}]},
        "bad part_id": {"lines": [{"part_id": "bad id!", "quantity": 1, "needed_by": "2030-01-01T00:00:00Z"}]},
        "naive datetime": {"lines": [{"part_id": "P1", "quantity": 1, "needed_by": "2030-01-01T00:00:00"}]},
        "unknown field": {"lines": [{"part_id": "P1", "quantity": 1, "needed_by": "2030-01-01T00:00:00Z",
                                     "price": 1}]},
    }
    res = {}
    for name, body in cases.items():
        res[name] = http("POST", "/api/orders", body, {"Idempotency-Key": f"acc-bad-{uuid.uuid4()}"})[0]
    res["missing Idempotency-Key"] = http("POST", "/api/orders", {"lines": [
        {"part_id": "P1", "quantity": 1, "needed_by": "2030-01-01T00:00:00Z"}]})[0]
    res["malformed JSON"] = http("POST", "/api/orders", b"{not json", {"Idempotency-Key": "acc-bad-json"})[0]
    res["status of bad order id"] = http("GET", "/api/status/orders/bad%20id")[0]
    after = int(psql_value("order_db", "SELECT count(*) FROM orders"))
    ev.update(responses=res, orders_before=before, orders_after=after)
    expect(all(400 <= c < 500 for c in res.values()), f"non-4xx: {res}")
    expect(after == before, "an invalid request created an order")
    return f"{len(res)} invalid requests → 4xx; no order created"


@check
def no_eligible_seller(ev):
    """Unknown part, too little stock everywhere, and a deadline no seller can meet."""
    unknown = f"ACC-NOSTOCK-{uuid.uuid4().hex[:8]}".upper()
    cases = {"unknown_part": (unknown, 1, FAR),
             "insufficient_stock": (stock_part([1, 2, 3, 4, 5], 1, "SHORT"), 5, FAR),   # 1 each, need 5
             "deadline_too_close": (stock_part([1, 2, 3, 4, 5], 5, "DEADLINE"), 1, 2)}  # fastest is 24 h
    ids = {name: order([line])[0] for name, line in cases.items()}
    for name, oid in ids.items():
        body, seen = wait_status(oid, timeout=120)
        ev[name] = {"order_id": oid, "transitions": seen, "lines": line_summary(body),
                    "seller_reservations": seller_reservations(oid)}
    for name in cases:
        lines = ev[name]["lines"]
        expect(lines and lines[0]["status"] == "UNFULFILLED", f"{name}: {lines}")
        expect(lines[0]["reason"] == "NO_ELIGIBLE_SELLER", f"{name}: reason {lines[0]['reason']}")
        expect(sum(ev[name]["seller_reservations"].values()) == 0, f"{name}: a reservation was made")
    return "unknown part, 1-per-seller stock for qty 5, 2 h deadline → UNFULFILLED (NO_ELIGIBLE_SELLER), 0 reservations"


@check
def concurrent_last_unit(ev):
    part, n = stock_part([3], 1, "LASTUNIT"), 6
    barrier, ids = threading.Barrier(n), [None] * n

    def go(i):
        barrier.wait()
        ids[i] = order([(part, 1, FAR)])[0]
    threads = [threading.Thread(target=go, args=(i,)) for i in range(n)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    results = {oid: wait_status(oid, timeout=180)[0] for oid in ids}
    outcome = {oid: (b["lines"][0]["status"] if b else "TIMEOUT") for oid, b in results.items()}
    stock = inventory(3, part)
    reservations = int(psql_value("seller3_db", f"SELECT count(*) FROM reservations WHERE part_id = {q(part)} "
                                                "AND status = 'RESERVED'"))
    ev.update(part=part, outcomes=outcome, seller3_inventory=stock, seller3_active_reservations=reservations)
    won = [o for o, s in outcome.items() if s == "RESERVED"]
    expect(len(won) == 1, f"{len(won)} orders won the last unit")
    expect(stock.get("available_quantity") == 0 and stock.get("reserved_quantity") == 1, f"stock {stock}")
    expect(reservations == 1, f"{reservations} active reservations")
    # C's test_cancel_frees_the_unit_for_the_next_buyer reuses its first race's Idempotency-Keys in
    # the second race, so the seller correctly replays the earlier outcomes and no new 201 appears.
    # That is a test bug (reported to C), so it is deselected here.
    ev["seller_level_race_pytest"] = run_seller_pytest(
        "test_last_unit_race.py", "not test_cancel_frees_the_unit_for_the_next_buyer")
    expect(ev["seller_level_race_pytest"]["exit_code"] == 0, "C's last-unit race tests failed")
    return f"{n} concurrent orders for 1 unit → 1 RESERVED, {n - 1} UNFULFILLED; stock 0/1; C's race tests pass"


def run_seller_pytest(test_file: str, deselect: str = "") -> dict:
    """Runs one of C's seller e2e tests in a throwaway container on the internal network."""
    token = env_value("SELLER_ADMIN_TOKEN")
    if not token:
        return {"exit_code": 1, "output": "SELLER_ADMIN_TOKEN is empty in infra/.env"}
    urls = ",".join(f"http://seller-{n}:{8100 + n}" for n in range(1, 6))
    network = json.loads(compose("config", "--format", "json"))["networks"]["partstream"]["name"]
    p = subprocess.run(["docker", "run", "--rm", "--network", network, "-e", "SELLER_ADMIN_TOKEN",
                        "-e", f"SELLER_URLS={urls}", "-v", f"{ROOT / 'tests' / 'e2e'}:/e2e:ro",
                        "python:3.12-slim", "sh", "-c",
                        f"pip install -q --disable-pip-version-check --root-user-action=ignore pytest httpx "
                        f">/dev/null && python -m pytest -q -p no:cacheprovider /e2e/{test_file}"
                        + (f" -k '{deselect}'" if deselect else "")],
                       capture_output=True, text=True, timeout=900, encoding="utf-8", errors="replace",
                       env={**os.environ, "SELLER_ADMIN_TOKEN": token, "MSYS_NO_PATHCONV": "1"})
    out = p.stdout + p.stderr
    return {"exit_code": p.returncode, "deselected": deselect or None,
            "output": [l for l in out.splitlines() if not l.startswith(("Unable to find", "Digest:", "Status:"))][-40:]}


def env_value(name: str) -> str:
    for line in (ROOT / "infra" / ".env").read_text(encoding="utf-8").splitlines():
        if line.startswith(name + "="):
            return line.split("=", 1)[1].strip()
    return ""


@check
def duplicate_request(ev):
    part = stock_part([1], 10, "DUPREQ")
    same_body = order_body([(part, 2, FAR)])
    k2 = f"acc-{uuid.uuid4()}"
    first = http("POST", "/api/orders", same_body, {"Idempotency-Key": k2})
    second = http("POST", "/api/orders", same_body, {"Idempotency-Key": k2})
    ORDERS.append(first[1]["order_id"])
    conflict = http("POST", "/api/orders", order_body([(part, 5, FAR)]), {"Idempotency-Key": k2})
    rows = int(psql_value("order_db", f"SELECT count(*) FROM orders WHERE idempotency_key = {q(k2)}"))
    events = int(psql_value("order_db", f"SELECT count(*) FROM outbox_events WHERE order_id = {q(first[1]['order_id'])}"))
    wait_status(first[1]["order_id"], all_reserved, 60)
    res = seller_reservations(first[1]["order_id"])
    ev.update(same_key_same_body={"first": [first[0], first[1].get("order_id")],
                                  "second": [second[0], second[1].get("order_id")]},
              same_key_different_body=conflict[0],
              orders_with_key=rows, outbox_events_for_order=events, seller_reservations=res)
    expect(first[1]["order_id"] == second[1]["order_id"], "duplicate request created a new order")
    expect(conflict[0] == 409, f"different payload with same key → {conflict[0]}")
    expect(rows == 1 and events == 1, f"orders={rows} events={events}")
    expect(sum(res.values()) == 1, f"reservations {res}")
    return "same key → same order (1 row, 1 event, 1 reservation); different body → 409"


@check
def duplicate_event(ev):
    part = stock_part([1], 10, "DUPEVT")
    oid, _ = order([(part, 1, FAR)])
    body, _ = wait_status(oid, all_reserved, 60)
    expect(body, "order did not reach RESERVED")
    created = kafka_messages("order.created", oid)
    workflow = kafka_messages("workflow.events", oid)
    expect(created and workflow, "could not read the order's Kafka messages")

    def snapshot():
        return {"tracker_state_version": int(psql_value("tracker_db",
                    f"SELECT state_version FROM order_status WHERE order_id = {q(oid)}")),
                "tracker_history_rows": int(psql_value("tracker_db",
                    f"SELECT count(*) FROM status_history WHERE order_id = {q(oid)}")),
                "coordinator_workflows": int(psql_value("coordinator_db",
                    f"SELECT count(*) FROM workflows WHERE order_id = {q(oid)}")),
                "coordinator_attempts": int(psql_value("coordinator_db",
                    f"SELECT count(*) FROM line_attempts WHERE order_id = {q(oid)}")),
                "seller_reservations": sum(seller_reservations(oid).values())}
    before = snapshot()
    kafka_produce("order.created", oid, created[0])          # same event_id, same key
    kafka_produce("workflow.events", oid, workflow[0])
    kafka_produce("workflow.events", oid, workflow[-1])
    time.sleep(3)
    lags = {"coordinator-v1": wait_lag_zero("coordinator-v1", 60), "tracker-v1": wait_lag_zero("tracker-v1", 60)}
    time.sleep(3)
    after = snapshot()
    ev.update(order_id=oid, republished={"order.created": 1, "workflow.events": 2},
              event_ids=[json.loads(created[0])["event_id"], json.loads(workflow[0])["event_id"],
                         json.loads(workflow[-1])["event_id"]],
              lag_after=lags, before=before, after=after)
    expect(lags["coordinator-v1"] == 0 and lags["tracker-v1"] == 0, f"consumers did not consume: {lags}")
    expect(before == after, "a duplicate event changed state")
    return "1 order.created + 2 workflow.events re-sent and consumed; no state change"


@check
def lost_reply_reconciled(ev):
    part = stock_part([1], 5, "LOSTREPLY")
    clear_faults([1])
    rule = add_fault(1, {"endpoint": "reserve", "lost_reply_rate": 1, "lost_reply_hang_ms": 6000,
                         "remaining": 1})
    try:
        oid, _ = order([(part, 2, FAR)])
        body, seen = wait_status(oid, all_reserved, 120)
    finally:
        clear_faults([1])
    res = seller_reservations(oid)
    attempts = psql("coordinator_db", f"SELECT seller_id, attempt_number, status, reason FROM line_attempts "
                                      f"WHERE order_id = {q(oid)} ORDER BY attempt_number")
    history = [r[0] for r in psql("tracker_db", f"SELECT line_status FROM status_history WHERE order_id = "
                                                f"{q(oid)} AND line_status IS NOT NULL ORDER BY state_version")]
    ev.update(order_id=oid, fault=rule, transitions=seen, lines=line_summary(body), seller_reservations=res,
              coordinator_attempts=attempts, tracker_line_history=history, seller1_stock=inventory(1, part))
    expect(body, "did not reach RESERVED after the lost reply")
    expect(res["seller-1"] == 1 and sum(res.values()) == 1, f"reservations {res}")
    expect(inventory(1, part).get("reserved_quantity") == 2, "stock effect is not exactly one")
    expect(any(s in ("UNKNOWN", "RECONCILING") for s in history), "no reconciliation step recorded")
    ev["seller_side_pytest"] = run_seller_pytest("test_failure_recovery_seller_side.py")
    expect(ev["seller_side_pytest"]["exit_code"] == 0, "C's seller-side failure tests failed")
    return f"reply lost → {' → '.join(dict.fromkeys(history))}; 1 reservation; C's tests pass"


@check
def slow_seller_fallback(ev):
    part = stock_part([1, 3], 10, "SLOW")             # normally seller-1 wins (24 h)
    clear_faults([1])
    add_fault(1, {"endpoint": "quotes", "delay_ms": 3000})   # > coordinator's 2 s seller timeout
    try:
        oid, _ = order([(part, 1, FAR)])
        body, seen = wait_status(oid, all_reserved, 90)
    finally:
        clear_faults([1])
    ev.update(order_id=oid, transitions=seen, lines=line_summary(body), seller_reservations=seller_reservations(oid))
    expect(body, "did not reach RESERVED")
    expect(body["lines"][0]["selected_seller"]["seller_id"] == "seller-3", "no fallback to seller-3")
    return f"seller-1 quotes +3 s → RESERVED at seller-3 in {seen[-1][0]} s"


@check
def restart_recovery(ev):
    part = stock_part([1, 3], 20, "RESTART")
    stopped = ["coordinator-intake", "coordinator-worker", "coordinator-relay", "tracker"]
    compose("stop", *stopped)
    try:
        oid, _ = order([(part, 1, FAR)])
        time.sleep(3)
        while_down = status_of(oid)[0]
        lag_down = group_lag("coordinator-v1")
    finally:
        compose("start", *stopped)
    body, seen = wait_status(oid, all_reserved, 120)
    ev["stopped"] = {"services": stopped, "order_id": oid, "status_http_while_down": while_down,
                     "coordinator_lag_while_down": lag_down, "transitions_after_start": seen,
                     "lines": line_summary(body)}
    expect(body, "order placed while consumers were down never reached RESERVED")

    # mid-flight crash: SIGKILL the worker and the tracker while the order is QUOTING (quotes are
    # slowed to 1.5 s, within the 2 s timeout), then start them again.
    for n in (1, 3):
        add_fault(n, {"endpoint": "quotes", "delay_ms": 1500})
    try:
        oid2, _ = order([(part, 1, FAR)])
        in_flight, _ = wait_status(oid2, lambda b: any(l["status"] == "QUOTING" for l in b["lines"]), 30)
        compose("kill", "coordinator-worker", "tracker")
        killed_at = {"order_status": in_flight and in_flight["status"],
                     "line_status": in_flight and in_flight["lines"][0]["status"]}
        time.sleep(2)
        compose("start", "coordinator-worker", "tracker")
    finally:
        clear_faults([1, 3])
    body2, seen2 = wait_status(oid2, all_reserved, 180)
    res2 = seller_reservations(oid2)
    ev["mid_flight"] = {"order_id": oid2, "killed": ["coordinator-worker", "tracker"], "state_when_killed": killed_at,
                        "transitions": seen2, "lines": line_summary(body2), "seller_reservations": res2,
                        "tracker_duplicate_history_rows": tracker_duplicate_history()}
    expect(body2, "order in flight during restart never reached RESERVED")
    expect(sum(res2.values()) == 1, f"duplicate reservation after restart: {res2}")
    return f"down: HTTP {while_down}, lag {lag_down} → RESERVED after start; mid-flight SIGKILL → RESERVED, 1 reservation"


@check
def container_recreation_keeps_data(ev):
    snap = {oid: status_of(oid)[1] for oid in ORDERS}
    snap = {o: (b["status"], b["state_version"]) for o, b in snap.items() if isinstance(b, dict) and "status" in b}
    counts_before = table_counts()
    old_ids = container_ids()
    services = [s for s in running_services() if s in APP_SERVICES] + ["postgres", "kafka"]
    compose("up", "-d", "--force-recreate", "--wait", *services, timeout=900)
    new_ids = container_ids()
    after = {o: status_of(o)[1] for o in snap}
    after = {o: (b["status"], b["state_version"]) for o, b in after.items() if isinstance(b, dict) and "status" in b}
    counts_after = table_counts()
    part = stock_part([1], 5, "RECREATE")
    oid, _ = order([(part, 1, FAR)])
    body, seen = wait_status(oid, all_reserved, 120)
    recreated = sorted(s for s in old_ids if old_ids[s] != new_ids.get(s))
    lost = [o for o in snap if o not in after]
    regressed = [o for o in snap if o in after and (after[o][1] < snap[o][1]
                 or (after[o][1] == snap[o][1] and after[o][0] != snap[o][0]))]
    shrunk = {k: (v, counts_after.get(k)) for k, v in counts_before.items() if counts_after.get(k, -1) < v}
    ev.update(recreated_containers=recreated, orders_checked=len(snap), lost=lost, regressed=regressed,
              tables_that_shrank=shrunk, new_order_after_recreate={"order_id": oid, "transitions": seen})
    expect(set(services) <= set(recreated), f"not recreated: {set(services) - set(recreated)}")
    expect(not lost and not regressed and not shrunk, "data lost after recreation")
    expect(body, "new order after recreation did not reach RESERVED")
    return f"{len(recreated)} containers recreated; {len(snap)} orders and all table counts intact; new order RESERVED"


def container_ids() -> dict[str, str]:
    out = compose("ps", "-a", "--format", "{{.Service}} {{.ID}}")
    return dict(l.split() for l in out.splitlines() if l.strip())


def table_counts(runner=psql) -> dict[str, int]:
    counts = {}
    dbs = runner("postgres", "SELECT datname FROM pg_database WHERE NOT datistemplate AND datname <> 'postgres'")
    for db in sorted(r[0] for r in dbs):
        tables = [r[0] for r in runner(db, "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1")]
        if not tables:
            continue
        sql = " UNION ALL ".join(f"SELECT {q(t)}, count(*) FROM public.\"{t}\"" for t in tables)
        for t, n in runner(db, sql):
            counts[f"{db}.{t}"] = int(n)
    return counts


@check
def backup_restore_per_database(ev):
    apps = [s for s in running_services() if s in APP_SERVICES]
    compose("pause", *apps)                      # consistent counts across all 8 databases
    try:
        live = table_counts()
        out = sh([BASH, "scripts/backup.sh"], timeout=900)
    finally:
        compose("unpause", *apps)
    dest = next(l.split("-> ", 1)[1].strip() for l in out.splitlines() if "backup: OK" in l)
    ev.update(backup_dir=dest, backup_log=out.splitlines())
    scratch = f"partstream-restorecheck-{uuid.uuid4().hex[:6]}"
    sh(["docker", "run", "-d", "--rm", "--name", scratch, "-e", f"POSTGRES_PASSWORD={uuid.uuid4().hex}",
        "postgres:16"])
    try:
        for _ in range(60):
            if subprocess.run(["docker", "exec", scratch, "pg_isready", "-U", "postgres"],
                              capture_output=True).returncode == 0:
                break
            time.sleep(1)
        time.sleep(2)
        src = host_path(dest)
        sh(["docker", "exec", "-i", scratch, "psql", "-U", "postgres", "-q", "-v", "ON_ERROR_STOP=0"],
           input=(src / "globals.sql").read_text(encoding="utf-8"), check=False)
        for dump in sorted(src.glob("*.dump")):
            with open(dump, "rb") as fh:
                p = subprocess.run(["docker", "exec", "-i", scratch, "pg_restore", "-U", "postgres", "-d",
                                    "postgres", "--create", "--exit-on-error"], stdin=fh, capture_output=True)
            if p.returncode:
                raise Fail(f"pg_restore {dump.name}: {p.stderr.decode()[-300:]}")

        def scratch_psql(db, sql):
            r = subprocess.run(["docker", "exec", scratch, "psql", "-U", "postgres", "-d", db, "-AtX", "-F",
                                "\t", "-c", sql], capture_output=True, text=True)
            return [l.split("\t") for l in r.stdout.splitlines() if l]
        restored = table_counts(scratch_psql)
    finally:
        subprocess.run(["docker", "rm", "-f", scratch], capture_output=True)
    per_db = {}
    for key in sorted(set(live) | set(restored)):
        db = key.split(".")[0]
        d = per_db.setdefault(db, {"tables": 0, "rows_live": 0, "rows_restored": 0, "mismatched_tables": []})
        d["tables"] += 1
        d["rows_live"] += live.get(key, 0)
        d["rows_restored"] += restored.get(key, 0)
        if live.get(key) != restored.get(key):
            d["mismatched_tables"].append(f"{key}: live {live.get(key)} restored {restored.get(key)}")
    ev["per_database"] = per_db
    ev["checksums"] = verify_checksums(host_path(dest))
    expect(len(per_db) == 8, f"expected 8 databases, found {sorted(per_db)}")
    expect(all(not d["mismatched_tables"] for d in per_db.values()), "restored row counts differ")
    expect(all(v == "OK" for v in ev["checksums"].values()), "checksum failure")
    return "8 databases: " + ", ".join(f"{db} {d['rows_restored']}" for db, d in per_db.items()) + " rows match"


def verify_checksums(src: Path) -> dict[str, str]:
    result = {}
    for line in (src / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
        digest, name = line.split(maxsplit=1)
        name = name.lstrip("*").removeprefix("./")
        actual = hashlib.sha256((src / name).read_bytes()).hexdigest()
        result[name] = "OK" if actual == digest else "MISMATCH"
    return result


@check
def tracker_restore_and_replay(ev):
    p = subprocess.run([sys.executable, str(ROOT / "tests" / "e2e" / "test_tracker_replay.py")], cwd=ROOT,
                       capture_output=True, text=True, timeout=1800, encoding="utf-8", errors="replace",
                       env={**os.environ, "PARTSTREAM_E2E": "1", "MSYS_NO_PATHCONV": "1"})
    ev.update(exit_code=p.returncode, output=(p.stdout + p.stderr)[-6000:].splitlines())
    expect(p.returncode == 0, "tests/e2e/test_tracker_replay.py failed")
    return "tracker restart catch-up + restore.sh --replay-tracker rebuild: pass"


# ---------------------------------------------------------------------------------------
def environment() -> str:
    parts = [f"date (UTC): {STAMP}", f"public URL: {BASE}",
             "commit: " + sh(["git", "log", "-1", "--format=%h %s"], check=False).strip(),
             "branch: " + sh(["git", "rev-parse", "--abbrev-ref", "HEAD"], check=False).strip(),
             "docker: " + sh(["docker", "version", "--format", "{{.Server.Version}}"], check=False).strip(),
             "", compose("ps", "-a", "--format", "table {{.Service}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}")]
    return "\n".join(parts)


def main(selected):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "environment.txt").write_text(environment(), encoding="utf-8")
    todo = [c for c in CHECKS if not selected or c.__name__ in selected]
    unknown = set(selected) - {c.__name__ for c in CHECKS}
    if unknown:
        sys.exit(f"unknown checks: {sorted(unknown)}; available: {[c.__name__ for c in CHECKS]}")
    clear_faults()                       # start from a clean slate (rules live in seller memory)
    rows = []
    for fn in todo:
        ev = {"check": fn.__name__, "purpose": (fn.__doc__ or "").strip() or None}
        t0 = time.monotonic()
        print(f"== {fn.__name__} ...", flush=True)
        try:
            result, ok = fn(ev), True
        except Exception as e:  # noqa: BLE001 - every failure is evidence
            result, ok = f"{type(e).__name__}: {e}", False
            ev["error"] = traceback.format_exc().splitlines()[-12:]
            try:
                clear_faults()
                compose("unpause", *APP_SERVICES, check=False)
                compose("start", *[s for s in APP_SERVICES if s != "proxy"], check=False)
            except Exception:  # noqa: BLE001
                pass
        ev.update(ok=ok, result=result, seconds=round(time.monotonic() - t0, 1))
        (OUT / f"{fn.__name__}.json").write_text(json.dumps(ev, indent=1, default=str, ensure_ascii=False), encoding="utf-8")
        rows.append((fn.__name__, ok, result, ev["seconds"]))
        print(f"   {'PASS' if ok else 'FAIL'} ({ev['seconds']} s): {result}", flush=True)
    passed = sum(ok for _, ok, _, _ in rows)
    md = [f"# Acceptance run {STAMP}", "", f"Target: `{BASE}` (through the proxy) plus internal "
          "`docker compose exec` checks. Environment: [environment.txt](environment.txt).", "",
          f"**{passed}/{len(rows)} checks passed.**", "", "| Check | Result | Evidence | Time |", "|---|---|---|---|"]
    md += [f"| {n} | {'PASS' if ok else '**FAIL**'}: {r.replace('|', '/')} | [{n}.json]({n}.json) | {s} s |"
           for n, ok, r, s in rows]
    (OUT / "summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"\n{passed}/{len(rows)} passed. Evidence: {OUT.relative_to(ROOT)}")
    return 0 if passed == len(rows) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
