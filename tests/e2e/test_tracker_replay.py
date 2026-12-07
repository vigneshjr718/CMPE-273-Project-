"""E2E (owner D): the tracker recovers from a restart and rebuilds from Kafka after a restore.

Runs against a live stack (the cloud VM or a local `--profile apps` stack): public calls
through the proxy, internal checks via `docker compose exec`. It stops and restarts the
tracker and restores tracker_db from a fresh backup, so it is opt-in:

    PARTSTREAM_E2E=1 python3 tests/e2e/test_tracker_replay.py      # no pytest needed (VM)
    PARTSTREAM_E2E=1 pytest -q tests/e2e/test_tracker_replay.py

Env: PARTSTREAM_URL (default http://localhost), PARTSTREAM_COMPOSE (default
"docker compose -f infra/docker-compose.yml --profile apps"). Run from the repo root.

1. Restart catch-up: with the tracker stopped, an order is still accepted and processed;
   its events wait in Kafka (lag > 0). After the start the tracker catches up (lag 0) and
   shows the order RESERVED, with no duplicate history rows.
2. Restore + replay: take a backup, place an order AFTER it, stop the tracker and restore
   the older tracker_db with `scripts/restore.sh --replay-tracker`. The restored DB lacks
   the new order; after the start, replay from the earliest offset brings it back, every
   earlier order keeps (or advances) its state, and replayed events are deduplicated.
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "acceptance"))
from lib import (BASH, compose, group_lag, place_order, psql_value, q, sh, status_of, stock_part,  # noqa: E402
                 tracker_duplicate_history, tracker_snapshot, wait_lag_zero, wait_status)

try:
    import pytest
    pytestmark = pytest.mark.skipif(os.environ.get("PARTSTREAM_E2E") != "1",
                                    reason="set PARTSTREAM_E2E=1 (stops the tracker, restores tracker_db)")
except ImportError:  # running without pytest on the VM
    pytest = None

FAR = 300


def reserved(body):
    return body["status"] == "RESERVED"


def tracker_has(order_id: str) -> bool:
    return psql_value("tracker_db", f"SELECT count(*) FROM order_status WHERE order_id = {q(order_id)}") == "1"


def test_tracker_restart_catches_up():
    part = stock_part([1], 5, "REPLAY-RESTART")
    compose("stop", "tracker")
    try:
        order_id, _ = place_order([(part, 1, FAR)])
        deadline = time.monotonic() + 60
        while (group_lag("tracker-v1") or 0) == 0 and time.monotonic() < deadline:
            time.sleep(1)
        lag_while_down = group_lag("tracker-v1")
        http_while_down = status_of(order_id)[0]
        print(f"tracker stopped: order {order_id}, status API HTTP {http_while_down}, lag {lag_while_down}")
        assert lag_while_down and lag_while_down > 0, "events did not queue up in Kafka"
        assert http_while_down >= 500, "status API answered while the tracker was down"
    finally:
        compose("start", "tracker")
    body, seen = wait_status(order_id, reserved, 120)
    lag = wait_lag_zero("tracker-v1", 60)
    dupes = tracker_duplicate_history()
    print(f"tracker started: {seen}; lag {lag}; duplicate history rows {dupes}")
    assert body, "tracker did not catch up to RESERVED"
    assert lag == 0 and dupes == 0


def test_restore_with_replay_rebuilds_tracker():
    before = tracker_snapshot()
    dead_before = psql_value("tracker_db", "SELECT count(*) FROM dead_letter_events")
    out = sh([BASH, "scripts/backup.sh"], timeout=900)
    backup = next(l.split("-> ", 1)[1].strip() for l in out.splitlines() if "backup: OK" in l)
    print(f"backup: {backup} ({len(before)} orders in tracker_db)")

    part = stock_part([1], 5, "REPLAY-RESTORE")
    new_order, _ = place_order([(part, 1, FAR)])
    assert wait_status(new_order, reserved, 120)[0], "order after the backup did not reach RESERVED"

    compose("stop", "tracker")
    try:
        log = sh([BASH, "scripts/restore.sh", "--yes", "--replay-tracker", backup, "tracker_db"], timeout=900)
        print("\n".join(l for l in log.splitlines() if l.startswith("restore:")))
        assert not tracker_has(new_order), "restored tracker_db already contains the newer order"
    finally:
        compose("start", "tracker")

    body, seen = wait_status(new_order, reserved, 300)
    lag = wait_lag_zero("tracker-v1", 300)
    after = tracker_snapshot()
    missing = [o for o in before if o not in after]
    regressed = [o for o in before if o in after and (after[o][1] < before[o][1]
                 or (after[o][1] == before[o][1] and after[o][0] != before[o][0]))]
    dupes = tracker_duplicate_history()
    dead_after = psql_value("tracker_db", "SELECT count(*) FROM dead_letter_events")
    print(f"after replay: new order {new_order} {seen[-1] if seen else None}; orders {len(after)}; "
          f"missing {len(missing)}; regressed {len(regressed)}; duplicate history {dupes}; lag {lag}; "
          f"dead letters {dead_before} -> {dead_after}")
    assert body, "replay did not bring back the order placed after the backup"
    assert not missing and not regressed, f"missing={missing[:5]} regressed={regressed[:5]}"
    assert dupes == 0 and lag == 0 and dead_after == dead_before


if __name__ == "__main__":
    if os.environ.get("PARTSTREAM_E2E") != "1":
        sys.exit("set PARTSTREAM_E2E=1 (this stops the tracker and restores tracker_db)")
    os.chdir(Path(__file__).resolve().parents[2])
    failed = 0
    for test in (test_tracker_restart_catches_up, test_restore_with_replay_rebuilds_tracker):
        print(f"== {test.__name__}", flush=True)
        try:
            test()
            print("   PASS", flush=True)
        except Exception as e:  # noqa: BLE001
            failed += 1
            print(f"   FAIL: {type(e).__name__}: {e}", flush=True)
    sys.exit(1 if failed else 0)
