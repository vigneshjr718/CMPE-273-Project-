#!/usr/bin/env bash
# DB-level race tests for the seller stock functions (no Python needed).
# Uses parallel psql sessions against a THROWAWAY database (dropped/recreated).
#
#   PGHOST=localhost PGPORT=5433 PGUSER=postgres PGPASSWORD=test \
#     services/seller/tests/sql/run_db_race_tests.sh
#
# Exit code 0 = all assertions passed.
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
MIG="$HERE/../../migrations"
DB="${RACE_DB:-race_seller_test}"
[[ "$DB" == *test* ]] || { echo "RACE_DB must contain 'test' (it is dropped)"; exit 2; }
set +m
FAILS=0
q()  { psql -X -qAt -d "$DB" -c "$1"; }
ok() { if [[ "$2" == "$3" ]]; then echo "  PASS  $1"; else echo "  FAIL  $1: expected [$3] got [$2]"; FAILS=$((FAILS+1)); fi; }
ETA="now() + interval '2 day'"

psql -X -q -d postgres -c "DROP DATABASE IF EXISTS $DB" -c "CREATE DATABASE $DB" >/dev/null 2>&1
for f in "$MIG"/[0-9][0-9][0-9]_*.sql; do        # every migration, in order (001, 002, 003, ...)
  psql -X -q -d "$DB" -v ON_ERROR_STOP=1 -f "$f" >/dev/null 2>&1 || { echo "migration failed: $f"; exit 1; }
done
q "INSERT INTO inventory (part_id, description, unit_price_cents, total_quantity, available_quantity)
   VALUES ('LAST', 'last unit', 100, 1, 1), ('BULK', 'bulk', 100, 100000, 100000)"
TMP="$(mktemp -d)"

echo "1. 50 parallel reserves, distinct keys, 1 unit"
for i in $(seq 1 50); do
  q "SELECT result FROM seller_reserve('race-$i','h','{}','o','l','LAST',1,NULL,$ETA,gen_random_uuid())" > "$TMP/a.$i" &
done; wait
ok "exactly one RESERVED" "$(cat "$TMP"/a.* | grep -c '^RESERVED$')" 1
ok "49 REJECTED"          "$(cat "$TMP"/a.* | grep -c '^REJECTED$')" 49
ok "stock 0 available / 1 reserved" "$(q "SELECT available_quantity||'/'||reserved_quantity FROM inventory WHERE part_id='LAST'")" "0/1"

echo "2. 30 parallel reserves, SAME key"
for i in $(seq 1 30); do
  q "SELECT result||':'||reservation_id FROM seller_reserve('same','h','{}','o','l','BULK',5,NULL,$ETA,gen_random_uuid())" > "$TMP/b.$i" &
done; wait
ok "one RESERVED, 29 REPLAYED" "$(cut -d: -f1 "$TMP"/b.* | sort | uniq -c | awk '{print $2"="$1}' | paste -sd,)" "REPLAYED=29,RESERVED=1"
ok "one reservation id"        "$(cut -d: -f2 "$TMP"/b.* | sort -u | wc -l | tr -d ' ')" 1
ok "stock taken once"          "$(q "SELECT available_quantity FROM inventory WHERE part_id='BULK'")" 99995

echo "3. 30 parallel cancels of that key (different cancellation keys)"
for i in $(seq 1 30); do
  q "SELECT stock_restored||':'||receipt FROM seller_cancel_operation('same','cancel-$i','x','o','l','BULK',5,NULL)" > "$TMP/c.$i" &
done; wait
ok "stock restored exactly once" "$(cut -d: -f1 "$TMP"/c.* | paste -sd+ | bc)" 5
ok "one receipt for everyone"    "$(cut -d: -f2 "$TMP"/c.* | sort -u | wc -l | tr -d ' ')" 1
ok "stock back"                  "$(q "SELECT available_quantity FROM inventory WHERE part_id='BULK'")" 100000

echo "4. reserve in flight (commits after 2s) vs fence arriving at 0.5s"
( psql -X -qAt -d "$DB" -c "BEGIN" -c "SELECT result FROM seller_reserve('inflight-1','h','{}','o','l','BULK',7,NULL,$ETA,gen_random_uuid())" \
       -c "SELECT pg_sleep(2)" -c "COMMIT" | grep -v '^$' > "$TMP/d.a" ) &
sleep 0.5
ok "fence waits, then cancels the reservation" "$(q "SELECT status||':'||stock_restored FROM seller_cancel_operation('inflight-1','ck','x','o','l','BULK',7,NULL)")" "CANCELLED:7"
wait
ok "reserve itself had succeeded" "$(grep -c RESERVED "$TMP/d.a")" 1
ok "net stock unchanged" "$(q "SELECT available_quantity FROM inventory WHERE part_id='BULK'")" 100000

echo "5. fence in flight (commits after 2s) vs late reserve arriving at 0.5s"
( psql -X -qAt -d "$DB" -c "BEGIN" -c "SELECT status FROM seller_cancel_operation('inflight-2','ck','x','o','l','BULK',7,NULL)" \
       -c "SELECT pg_sleep(2)" -c "COMMIT" >/dev/null ) &
sleep 0.5
ok "late reserve rejected" "$(q "SELECT result FROM seller_reserve('inflight-2','h','{}','o','l','BULK',7,NULL,$ETA,gen_random_uuid())")" "OPERATION_CANCELLED"
wait
ok "stock untouched" "$(q "SELECT available_quantity FROM inventory WHERE part_id='BULK'")" 100000

echo "6. reserve in flight then ROLLBACK (crash); retry with same key at 0.5s"
( psql -X -qAt -d "$DB" -c "BEGIN" -c "SELECT result FROM seller_reserve('inflight-3','h','{}','o','l','BULK',2,NULL,$ETA,gen_random_uuid())" \
       -c "SELECT pg_sleep(2)" -c "ROLLBACK" >/dev/null ) &
sleep 0.5
ok "retry reserves after rollback" "$(q "SELECT result FROM seller_reserve('inflight-3','h','{}','o','l','BULK',2,NULL,$ETA,gen_random_uuid())")" "RESERVED"
wait
ok "exactly one effect" "$(q "SELECT available_quantity FROM inventory WHERE part_id='BULK'")" 99998

echo "7. cancel vs deliver racing on the same reservation, 20 rounds (deadlock check)"
for i in $(seq 1 20); do
  q "SELECT 1 FROM seller_reserve('cd-$i','h','{}','o','l','BULK',1,NULL,$ETA,gen_random_uuid())" >/dev/null
  rid="$(q "SELECT reservation_id FROM reservations WHERE operation_key='cd-$i'")"
  q "SELECT http_status FROM seller_set_delivery('$rid','DELIVERED',NULL)" > "$TMP/e.d.$i" 2>&1 &
  q "SELECT status FROM seller_cancel_operation('cd-$i','c','x','o','l','BULK',1,NULL)" > "$TMP/e.c.$i" 2>&1 &
  wait
done
ok "no errors/deadlocks" "$(cat "$TMP"/e.* | grep -ci 'error\|deadlock')" 0
ok "every pair has exactly one winner" "$(q "SELECT count(*) FROM reservations WHERE operation_key LIKE 'cd-%' AND status IN ('CANCELLED','DELIVERED')")" 20


# ---- approved-terms (conditional) reserves: migration 003 ------------------------------
# Trailing args: max_price, currency, latest_eta, default lead hours. p_eta NULL = computed in the DB.
q "INSERT INTO inventory (part_id, description, unit_price_cents, total_quantity, available_quantity)
   VALUES ('TERMS', 'terms', 1000, 50, 50), ('TLAST', 'terms last unit', 1000, 1, 1)"
LATE="now() + interval '10 day'"
cres() { q "SELECT result||':'||coalesce(error_code,'-') FROM seller_reserve('$1','$2','{}','o','l','$3',$4,NULL,NULL,gen_random_uuid(),$5,'USD',$6,48)"; }

echo "9. delivery window: ETA = now + lead time, rounded UP to the next whole UTC hour"
ok "on the hour stays"        "$(q "SELECT seller_eta('2026-12-08 10:00:00+00', 24)")" "2026-12-09 10:00:00+00"
ok "one second past rounds up" "$(q "SELECT seller_eta('2026-12-08 10:00:01+00', 24)")" "2026-12-09 11:00:00+00"
ok "same result in any session time zone" \
   "$(psql -X -qAt -d "$DB" -c "SET TIME ZONE 'America/Los_Angeles'" -c "SELECT seller_eta('2026-12-08 10:00:01+00', 24) AT TIME ZONE 'UTC'")" "2026-12-09 11:00:00"

echo "10. approved terms hold -> RESERVED, actual price and terms recorded"
ok "within price and ETA" "$(cres t-ok h TERMS 2 1000 "$LATE")" "RESERVED:-"
ok "reservation stores price, currency and approved terms" \
   "$(q "SELECT unit_price_cents||'/'||currency||'/'||max_unit_price_cents||'/'||(latest_acceptable_delivery_at IS NOT NULL) FROM reservations WHERE operation_key='t-ok'")" "1000/USD/1000/true"
ok "ETA computed in the DB from the 48 h default" \
   "$(q "SELECT estimated_delivery_at = seller_eta(created_at, 48) FROM reservations WHERE operation_key='t-ok'")" "t"

echo "11. price above the approved maximum -> PRICE_CHANGED, zero stock taken, replayed"
q "UPDATE inventory SET unit_price_cents = 1100 WHERE part_id='TERMS'"
ok "rejected PRICE_CHANGED" "$(cres t-price h TERMS 2 1000 "$LATE")" "REJECTED:PRICE_CHANGED"
ok "stock untouched (48 left after test 10)" "$(q "SELECT available_quantity FROM inventory WHERE part_id='TERMS'")" 48
q "UPDATE inventory SET unit_price_cents = 900 WHERE part_id='TERMS'"
ok "same key after price drops: still the recorded rejection" "$(cres t-price h TERMS 2 1000 "$LATE")" "REJECTED:PRICE_CHANGED"
ok "cheaper than approved is accepted (new key)" "$(cres t-cheaper h TERMS 1 1000 "$LATE")" "RESERVED:-"
ok "actual (lower) price recorded" "$(q "SELECT unit_price_cents FROM reservations WHERE operation_key='t-cheaper'")" 900

echo "12. ETA later than approved -> ETA_CHANGED"
ok "48 h lead vs 1 h window" "$(cres t-eta h TERMS 1 1000 "now() + interval '1 hour'")" "REJECTED:ETA_CHANGED"
q "UPDATE inventory SET lead_time_hours = 2 WHERE part_id='TERMS'"
ok "per-part lead time (2 h) now fits a 4 h window" "$(cres t-eta2 h TERMS 1 1000 "now() + interval '4 hour'")" "RESERVED:-"
q "UPDATE inventory SET lead_time_hours = NULL WHERE part_id='TERMS'"

echo "13. rejection precedence and other reasons"
ok "unknown part"            "$(cres t-nf h NOPE 1 1000 "$LATE")" "REJECTED:PART_NOT_FOUND"
ok "stock wins over price"   "$(cres t-stock h TERMS 999 1 "$LATE")" "REJECTED:INSUFFICIENT_STOCK"
ok "currency mismatch is a price change" \
   "$(q "SELECT result||':'||error_code FROM seller_reserve('t-cur','h','{}','o','l','TERMS',1,NULL,NULL,gen_random_uuid(),1000,'EUR',$LATE,48)")" "REJECTED:PRICE_CHANGED"
ok "partial terms are refused" \
   "$(q "SELECT 1 FROM seller_reserve('t-part','h','{}','o','l','TERMS',1,NULL,NULL,gen_random_uuid(),1000,NULL,NULL,48)" 2>&1 | grep -c 'together')" 1

echo "14. replay of an approved reservation after the price rises: original outcome"
q "UPDATE inventory SET unit_price_cents = 5000 WHERE part_id='TERMS'"
ok "REPLAYED, not PRICE_CHANGED" "$(cres t-ok h TERMS 2 1000 "$LATE")" "REPLAYED:-"
ok "same key, different terms -> key reused" "$(cres t-ok h2 TERMS 2 1200 "$LATE")" "KEY_REUSED:IDEMPOTENCY_KEY_REUSED"
q "UPDATE inventory SET unit_price_cents = 1000 WHERE part_id='TERMS'"

echo "15. price raised by a concurrent transaction while a conditional reserve waits for the row"
( psql -X -qAt -d "$DB" -c "BEGIN" -c "UPDATE inventory SET unit_price_cents = 1500 WHERE part_id='TERMS'" \
       -c "SELECT pg_sleep(2)" -c "COMMIT" >/dev/null ) &
sleep 0.5
BEFORE="$(q "SELECT available_quantity FROM inventory WHERE part_id='TERMS'")"
ok "reserve waits, re-checks the committed price, rejects" "$(cres t-race-price h TERMS 1 1000 "$LATE")" "REJECTED:PRICE_CHANGED"
wait
ok "no stock taken" "$(q "SELECT available_quantity FROM inventory WHERE part_id='TERMS'")" "$BEFORE"
q "UPDATE inventory SET unit_price_cents = 1000 WHERE part_id='TERMS'"

echo "16. 40 parallel conditional reserves for the last unit"
for i in $(seq 1 40); do
  q "SELECT result FROM seller_reserve('tl-$i','h','{}','o','l','TLAST',1,NULL,NULL,gen_random_uuid(),1000,'USD',$LATE,48)" > "$TMP/t.$i" &
done; wait
ok "exactly one RESERVED"  "$(cat "$TMP"/t.* | grep -c '^RESERVED$')" 1
ok "39 REJECTED"           "$(cat "$TMP"/t.* | grep -c '^REJECTED$')" 39
ok "last unit taken once"  "$(q "SELECT available_quantity||'/'||reserved_quantity FROM inventory WHERE part_id='TLAST'")" "0/1"
ok "losers say INSUFFICIENT_STOCK" "$(q "SELECT count(*) FROM idempotency_records WHERE operation_key LIKE 'tl-%' AND error_code='INSUFFICIENT_STOCK'")" 39

echo "17. delivery simulator may still delay an approved reservation (late delivery is not a broken approval)"
rid="$(q "SELECT reservation_id FROM reservations WHERE operation_key='t-ok'")"
ok "delay accepted" "$(q "SELECT http_status FROM seller_set_delivery('$rid',NULL,$LATE + interval '30 day')")" 200

echo "18. invariants after everything"
BAD="$(q "SELECT count(*) FROM inventory i
  WHERE i.reserved_quantity  <> (SELECT coalesce(sum(quantity),0) FROM reservations r WHERE r.part_id=i.part_id AND r.status='RESERVED')
     OR i.delivered_quantity <> (SELECT coalesce(sum(quantity),0) FROM reservations r WHERE r.part_id=i.part_id AND r.status='DELIVERED')
     OR i.available_quantity < 0")"
ok "inventory matches reservations" "$BAD" 0
ok "no fenced key holds stock" "$(q "SELECT count(*) FROM idempotency_records ir JOIN reservations r USING (operation_key) WHERE ir.outcome='FENCED'")" 0
ok "every cancelled reservation has a receipt" "$(q "SELECT count(*) FROM reservations r JOIN idempotency_records ir USING (operation_key) WHERE r.status='CANCELLED' AND ir.cancellation_receipt IS NULL")" 0

rm -rf "$TMP"
psql -X -q -d postgres -c "DROP DATABASE IF EXISTS $DB" >/dev/null 2>&1
echo
if [[ $FAILS -eq 0 ]]; then echo "ALL PASSED"; else echo "$FAILS FAILED"; exit 1; fi
