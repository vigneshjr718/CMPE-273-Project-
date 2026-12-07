# Acceptance run 20261207T025101Z

Target: `http://localhost` (through the proxy) plus internal `docker compose exec` checks. Environment: [environment.txt](environment.txt).

**14/14 checks passed.**

| Check | Result | Evidence | Time |
|---|---|---|---|
| proxy_blocks_fault_endpoints | PASS: 9 paths → 404/405; no rule reached any seller | [proxy_blocks_fault_endpoints.json](proxy_blocks_fault_endpoints.json) | 6.0 s |
| normal_order | PASS: RESERVED at seller-1 in 3.7 s | [normal_order.json](normal_order.json) | 7.6 s |
| multi_seller_order | PASS: line 1 → seller-2, line 2 → seller-4 | [multi_seller_order.json](multi_seller_order.json) | 4.9 s |
| invalid_input | PASS: 8 invalid requests → 4xx; no order created | [invalid_input.json](invalid_input.json) | 1.0 s |
| no_eligible_seller | PASS: unknown part, 1-per-seller stock for qty 5, 2 h deadline → UNFULFILLED (NO_ELIGIBLE_SELLER), 0 reservations | [no_eligible_seller.json](no_eligible_seller.json) | 25.3 s |
| concurrent_last_unit | PASS: 6 concurrent orders for 1 unit → 1 RESERVED, 5 UNFULFILLED; stock 0/1; C's race tests pass | [concurrent_last_unit.json](concurrent_last_unit.json) | 37.1 s |
| duplicate_request | PASS: same key → same order (1 row, 1 event, 1 reservation); different body → 409 | [duplicate_request.json](duplicate_request.json) | 9.4 s |
| duplicate_event | PASS: 1 order.created + 2 workflow.events re-sent and consumed; no state change | [duplicate_event.json](duplicate_event.json) | 95.7 s |
| lost_reply_reconciled | PASS: reply lost → QUOTING → RESERVING → UNKNOWN → RECONCILING → RESERVED; 1 reservation; C's tests pass | [lost_reply_reconciled.json](lost_reply_reconciled.json) | 36.4 s |
| slow_seller_fallback | PASS: seller-1 quotes +3 s → RESERVED at seller-3 in 3.6 s | [slow_seller_fallback.json](slow_seller_fallback.json) | 14.4 s |
| restart_recovery | PASS: down: HTTP 502, lag 1 → RESERVED after start; mid-flight SIGKILL → RESERVED, 1 reservation | [restart_recovery.json](restart_recovery.json) | 149.5 s |
| container_recreation_keeps_data | PASS: 14 containers recreated; 17 orders and all table counts intact; new order RESERVED | [container_recreation_keeps_data.json](container_recreation_keeps_data.json) | 163.6 s |
| backup_restore_per_database | PASS: 8 databases: coordinator_db 277, order_db 69, seller1_db 133, seller2_db 100, seller3_db 105, seller4_db 98, seller5_db 95, tracker_db 399 rows match | [backup_restore_per_database.json](backup_restore_per_database.json) | 64.6 s |
| tracker_restore_and_replay | PASS: tracker restart catch-up + restore.sh --replay-tracker rebuild: pass | [tracker_restore_and_replay.json](tracker_restore_and_replay.json) | 175.1 s |
