-- Sprint (C-03): reserve 1 unit of a random part out of 40 WITH customer-approved terms
-- (max price, currency, latest ETA) and the ETA computed in the DB (seller_eta, 48 h lead).
-- Same contention as reserve_uniform, so the two isolate the cost of the conditional checks.
\set part random(1, 40)
SELECT result FROM seller_reserve(gen_random_uuid()::text, 'h', '{}', 'o', 'l',
       'BENCH-' || lpad(:part::text, 4, '0'), 1, NULL, NULL, gen_random_uuid(),
       100, 'USD', now() + interval '10 day', 48);
