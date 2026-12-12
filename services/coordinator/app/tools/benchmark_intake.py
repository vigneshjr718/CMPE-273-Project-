"""Benchmark PostgreSQL order acceptance; excludes Kafka, HTTP, sellers and workers."""
import argparse
import asyncio
from collections import Counter
from datetime import timedelta
import json
import math
import os
from pathlib import Path
import platform
import random
import re
import statistics
import subprocess
import time
from uuid import uuid4

from sqlalchemy import delete, select, text

from app.config import Settings
from app.consumers.order_created import IngestionConflict, accept_order
from app.db import check_database, make_engine, make_sessions
from app.models import (
    CancellationCheck, DeliveryCheck, LineAttempt, OutboxEvent, ProcessedEvent,
    Workflow, WorkflowJob, WorkflowLine,
)
from app.schemas import OrderCreatedEvent, utc_now

MODELS = (WorkflowJob, CancellationCheck, DeliveryCheck, OutboxEvent, ProcessedEvent,
          LineAttempt, WorkflowLine, Workflow)


def events(prefix, count):
    now = utc_now()
    return [OrderCreatedEvent.model_validate({
        "event_id": str(uuid4()), "event_type": "order.created", "schema_version": 1,
        "producer": "order", "occurred_at": now,
        "payload": {"order_id": f"{prefix}{i}", "lines": [{
            "line_id": "line-1", "part_id": "bench-part-" + prefix[13:21],
            "quantity": 1, "needed_by": now + timedelta(days=2),
        }]},
    }) for i in range(count)]


def latency_stats(samples):
    """Milliseconds; nearest-rank percentiles, including failed attempts."""
    if not samples:
        return None
    ordered = sorted(samples)
    return {"count": len(samples), "mean": statistics.mean(samples),
            "median": statistics.median(samples),
            "p95": ordered[math.ceil(.95 * len(ordered)) - 1],
            "p99": ordered[math.ceil(.99 * len(ordered)) - 1], "max": ordered[-1]}


async def measure(sessions, requests, concurrency, topic, timeout=30):
    """Closed-loop clients; latency includes session/pool wait, transaction and commit."""
    iterator = iter(requests)
    samples, outcomes, errors = [], Counter(), Counter()

    async def client():
        for event in iterator:
            started = time.perf_counter()
            try:
                async with asyncio.timeout(timeout):
                    result = await accept_order(event, sessions, workflow_topic=topic)
                outcomes[result.outcome] += 1
            except Exception as exc:
                # Exception text can contain DB credentials or SQL parameters. Store types only.
                errors[type(exc).__name__] += 1
            finally:
                samples.append((time.perf_counter() - started) * 1000)

    started = time.perf_counter()
    await asyncio.gather(*(client() for _ in range(min(concurrency, len(requests)))))
    elapsed = time.perf_counter() - started
    successful = sum(outcomes.values())
    return {"requests": len(requests), "concurrency": concurrency,
            "elapsed_seconds": elapsed, "successful_ops_per_second": successful / elapsed,
            "successful": successful, "errors": dict(errors), "outcomes": dict(outcomes),
            "latency_ms_all_attempts": latency_stats(samples)}


async def inspect_rows(sessions, prefix):
    async with sessions() as session:
        return {model.__tablename__: list((await session.scalars(
            select(model).where(model.order_id.startswith(prefix, autoescape=True)))).all())
            for model in MODELS}


async def audit(sessions, prefix, expected_events, topic):
    """Compare exact identities and business data, not just aggregate row counts."""
    rows = await inspect_rows(sessions, prefix)
    expected_orders = {e.payload.order_id: e for e in expected_events}
    checks = {
        "workflow_identities": {w.order_id for w in rows["workflows"]} == set(expected_orders),
        "workflow_state_and_payload": all(
            w.order_id in expected_orders and w.status == "PENDING" and w.state_version == 1
            and w.payload == expected_orders[w.order_id].payload.model_dump(mode="json", exclude_none=True)
            for w in rows["workflows"]),
        "inbox_identities": {(x.event_id, x.order_id) for x in rows["processed_events"]}
            == {(str(e.event_id), e.payload.order_id) for e in expected_events},
        "one_initial_event_per_order": Counter(x.order_id for x in rows["outbox"])
            == Counter({oid: 1 for oid in expected_orders}),
        "outbox_content": all(x.topic == topic and x.event_type == "workflow.accepted"
            and x.state_version == 1 and x.published_at is None
            and x.payload["event_id"] == x.event_id and x.payload["order_id"] == x.order_id
            and x.payload["state_version"] == 1 and x.payload["payload"]["status"] == "PENDING"
            and x.order_id in expected_orders
            and x.payload["payload"]["lines"] == expected_orders[x.order_id].payload.model_dump(mode="json", exclude_none=True)["lines"]
            for x in rows["outbox"]),
        "one_unstarted_job_per_order": Counter(x.order_id for x in rows["workflow_jobs"])
            == Counter({oid: 1 for oid in expected_orders}) and all(
                x.status == "READY" and x.run_count == 0 and x.next_run_at is not None
                for x in rows["workflow_jobs"]),
        "no_seller_work": all(not rows[name] for name in (
            "line_attempts", "workflow_lines", "delivery_checks", "cancellation_checks")),
    }
    return {"passed": all(checks.values()), "checks": checks,
            "row_counts": {name: len(values) for name, values in rows.items()}}


async def cleanup_rows(sessions, prefix):
    # Require a full randomly generated run namespace; never accept a generic prefix.
    if not re.fullmatch(r"bench-intake-[0-9a-f]{32}-", prefix):
        raise ValueError("cleanup requires an exact benchmark run namespace")
    async with sessions.begin() as session:
        for model in MODELS:
            await session.execute(delete(model).where(
                model.order_id.startswith(prefix, autoescape=True)))


async def conflict_checks(sessions, original, topic):
    checks = {}
    for same_event in (True, False):
        changed = original.model_dump(mode="json")
        changed["payload"]["lines"][0]["quantity"] = 99
        if not same_event:
            changed["event_id"] = str(uuid4())
        try:
            await accept_order(OrderCreatedEvent.model_validate(changed), sessions, workflow_topic=topic)
        except IngestionConflict:
            checks["same_event" if same_event else "new_event"] = True
        else:
            checks["same_event" if same_event else "new_event"] = False
    return checks


async def trial(sessions, prefix, orders, concurrency, topic, seed):
    originals = events(prefix + "normal-", orders)
    race_originals = events(prefix + "race-", orders)
    race_copies = [e.model_copy(update={"event_id": uuid4()}) for e in race_originals]
    raced = [e for pair in zip(race_originals, race_copies) for e in (pair[0], pair[0], pair[1])]
    # Neighboring requests deliberately share order/event identities to create contention.
    if seed % 2:
        raced.reverse()
    workloads = {}
    workloads["unique_acceptance"] = await measure(sessions, originals, concurrency, topic)
    replays = list(originals)
    random.Random(seed).shuffle(replays)
    workloads["same_event_replay"] = await measure(sessions, replays, concurrency, topic)
    workloads["concurrent_duplicate_race"] = await measure(sessions, raced, concurrency, topic)
    expected = {
        "unique_acceptance": {"created": orders},
        "same_event_replay": {"duplicate_event": orders},
        "concurrent_duplicate_race": {"created": orders, "duplicate_event": orders,
                                      "duplicate_order": orders},
    }
    outcomes_ok = all(not v["errors"] and v["outcomes"] == expected[name]
                      for name, v in workloads.items())
    conflicts = await conflict_checks(sessions, originals[0], topic)
    invariants = await audit(sessions, prefix, originals + race_originals + race_copies, topic)
    return {"passed": outcomes_ok and all(conflicts.values()) and invariants["passed"],
            "orders_per_dataset": orders, "concurrency": concurrency,
            "workloads": workloads, "changed_payload_rejected": conflicts, "audit": invariants}


def summarize(trials):
    summary = []
    for concurrency in sorted({x["concurrency"] for x in trials}):
        group = [x for x in trials if x["concurrency"] == concurrency]
        for name in group[0]["workloads"]:
            values = [x["workloads"][name] for x in group]
            rates = [v["successful_ops_per_second"] for v in values]
            summary.append({"concurrency": concurrency, "workload": name, "repeats": len(group),
                "all_trials_passed": all(x["passed"] for x in group),
                "ops_per_second_mean": statistics.mean(rates),
                "ops_per_second_sample_stdev": statistics.stdev(rates) if len(rates) > 1 else None,
                "ops_per_second_min": min(rates), "ops_per_second_max": max(rates),
                "p95_ms_mean_across_trials": statistics.mean(v["latency_ms_all_attempts"]["p95"] for v in values),
                "error_count": sum(sum(v["errors"].values()) for v in values)})
    return summary


async def run(args):
    settings = Settings()
    engine = make_engine(settings.database_url.get_secret_value())
    if engine.dialect.name != "postgresql":
        await engine.dispose()
        raise ValueError("benchmark requires migrated PostgreSQL; SQLite is only for harness tests")
    sessions = make_sessions(engine)
    prefix = "bench-intake-" + uuid4().hex + "-"
    topic = "benchmark.coordinator." + uuid4().hex
    report = {"schema_version": 1, "run_id": prefix, "started_at": utc_now().isoformat(),
        "scope": "direct_postgresql_accept_order_not_http_kafka_or_fulfillment",
        "orders_per_dataset": args.orders, "concurrency_levels": args.concurrency,
        "repeats": args.repeats, "warmup_orders": args.warmup,
        "hardware_notes": args.hardware, "client_python": platform.python_version(),
        "client_platform": platform.platform(), "client_machine": platform.machine(),
        "client_logical_cpus": os.cpu_count(), "trials": [], "passed": False,
        "cleanup_requested": args.cleanup, "cleanup_completed": False}
    print(f"Benchmark namespace: {prefix}", flush=True)
    database_ready = False
    try:
        await check_database(engine)
        database_ready = True
        async with engine.connect() as connection:
            report["postgresql"] = dict((await connection.execute(text(
                "SELECT version() AS version, current_setting('synchronous_commit') AS synchronous_commit, "
                "current_setting('fsync') AS fsync, current_setting('max_connections') AS max_connections"
            ))).mappings().one())
        try:
            report["git_revision"] = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL).strip()
            report["git_tracked_changes"] = bool(subprocess.check_output(
                ["git", "status", "--porcelain", "--untracked-files=no"], text=True))
        except (OSError, subprocess.CalledProcessError):
            report["git_revision"] = None
        report["pool"] = {"implementation": type(engine.pool).__name__,
                          "status_before_warmup": engine.pool.status()}
        warmup = await measure(sessions, events(prefix + "warmup-", args.warmup),
                               max(args.concurrency), topic)
        if warmup["errors"] or warmup["outcomes"] != {"created": args.warmup}:
            raise RuntimeError("warmup_failed")
        for repeat in range(1, args.repeats + 1):
            for concurrency in args.concurrency:
                print(f"Repeat {repeat}/{args.repeats}, concurrency {concurrency}", flush=True)
                result = await trial(sessions, f"{prefix}r{repeat}-c{concurrency}-",
                                     args.orders, concurrency, topic, repeat)
                result["repeat"] = repeat
                report["trials"].append(result)
                if not result["passed"]:
                    raise RuntimeError("correctness_check_failed")
        report["summary"] = summarize(report["trials"])
        report["passed"] = True
    except Exception as exc:
        report["fatal_error_type"] = type(exc).__name__
        if type(exc) is RuntimeError and str(exc) in {"warmup_failed", "correctness_check_failed"}:
            report["failure_reason"] = str(exc)
    finally:
        try:
            if args.cleanup and database_ready:
                await cleanup_rows(sessions, prefix)
                remaining = await inspect_rows(sessions, prefix)
                report["cleanup_completed"] = all(not rows for rows in remaining.values())
                report["passed"] = report["passed"] and report["cleanup_completed"]
        except Exception as exc:
            report["cleanup_error_type"] = type(exc).__name__
            report["passed"] = False
        finally:
            await engine.dispose()
        report["finished_at"] = utc_now().isoformat()
        # Exclusive create prevents overwriting a previous result.
        with args.output.open("x") as stream:
            json.dump(report, stream, indent=2)
            stream.write("\n")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=100)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 10])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--hardware", default="not recorded")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cleanup", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.orders <= 10000 or not 1 <= args.repeats <= 10 or not 1 <= args.warmup <= 1000:
        parser.error("orders: 1..10000; repeats: 1..10; warmup: 1..1000")
    if (len(set(args.concurrency)) != len(args.concurrency)
            or not args.concurrency or any(not 1 <= c <= 50 for c in args.concurrency)):
        parser.error("concurrency levels must be distinct integers from 1..50")
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error("output must be a new file in an existing directory")
    result = asyncio.run(run(args))
    print(json.dumps({k: result[k] for k in ("passed", "run_id", "cleanup_completed")}, indent=2))
    print(f"Full results: {args.output}")
    raise SystemExit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
