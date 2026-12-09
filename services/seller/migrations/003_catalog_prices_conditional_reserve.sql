-- Seller schema v3 (sprint: customer sourcing release, tasks C-01..C-03).
--
-- Additive and safe on a live database: no stock, reservation or idempotency
-- row is rewritten except to fill new metadata columns.
--
--   inventory.name / category      readable catalog metadata (GET /catalog)
--   inventory.currency             'USD' only in this release (explicit, no conversion)
--   inventory.lead_time_hours      optional per-part lead time; NULL = seller default
--                                  (DELIVERY_HOURS). Change it and the next quote changes.
--   inventory.listed               shown in the public catalog. Seed parts: TRUE.
--                                  Ad-hoc test/demo parts made through admin restock: FALSE.
--   reservations.currency / max_unit_price_cents / latest_acceptable_delivery_at
--                                  the customer-approved terms a conditional reserve
--                                  was checked against (NULL for legacy reserves).
--
-- seller_eta(): the ONE delivery-window rule, used by quotes and reserves alike:
--   ETA = (now + lead time) rounded UP to the start of the next whole hour (UTC).
-- A quote and a reserve a few seconds later therefore return the same ETA unless
-- the time crosses an hour boundary, which counts as a real change (ETA_CHANGED).

SET client_min_messages = warning;   -- quiet the "constraint does not exist, skipping" notices

ALTER TABLE inventory ADD COLUMN IF NOT EXISTS name            TEXT;
ALTER TABLE inventory ADD COLUMN IF NOT EXISTS category        TEXT;
ALTER TABLE inventory ADD COLUMN IF NOT EXISTS currency        TEXT    NOT NULL DEFAULT 'USD';
ALTER TABLE inventory ADD COLUMN IF NOT EXISTS lead_time_hours NUMERIC(8, 2);
ALTER TABLE inventory ADD COLUMN IF NOT EXISTS listed          BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE inventory DROP CONSTRAINT IF EXISTS inventory_currency_supported;
ALTER TABLE inventory ADD  CONSTRAINT inventory_currency_supported CHECK (currency = 'USD');
ALTER TABLE inventory DROP CONSTRAINT IF EXISTS inventory_lead_time_positive;
ALTER TABLE inventory ADD  CONSTRAINT inventory_lead_time_positive
    CHECK (lead_time_hours IS NULL OR (lead_time_hours > 0 AND lead_time_hours <= 8760));

-- Existing rows: readable name from the old description; seeded catalog parts are listed.
UPDATE inventory SET name = description WHERE name IS NULL;
UPDATE inventory SET listed = TRUE WHERE part_id ~ '^PART-[0-9]{4}$' AND NOT listed;

CREATE INDEX IF NOT EXISTS inventory_listed_idx ON inventory (part_id) WHERE listed;

ALTER TABLE reservations ADD COLUMN IF NOT EXISTS currency                      TEXT NOT NULL DEFAULT 'USD';
ALTER TABLE reservations ADD COLUMN IF NOT EXISTS max_unit_price_cents          INTEGER;
ALTER TABLE reservations ADD COLUMN IF NOT EXISTS latest_acceptable_delivery_at TIMESTAMPTZ;
ALTER TABLE reservations DROP CONSTRAINT IF EXISTS reservations_terms_complete;
ALTER TABLE reservations ADD  CONSTRAINT reservations_terms_complete
    CHECK ((max_unit_price_cents IS NULL) = (latest_acceptable_delivery_at IS NULL));
ALTER TABLE reservations DROP CONSTRAINT IF EXISTS reservations_within_approved_price;
-- Price is fixed at reservation, so it can be checked for the row's whole life.
-- The ETA term is checked by seller_reserve() at reserve time only: the delivery
-- simulator may legitimately move an ETA later afterwards (that is a late delivery,
-- which the coordinator observes through GET /reservations/{id}/delivery).
ALTER TABLE reservations ADD  CONSTRAINT reservations_within_approved_price
    CHECK (max_unit_price_cents IS NULL OR unit_price_cents <= max_unit_price_cents);

-- ---------------------------------------------------------------------------
-- seller_eta: delivery window rule (see header).
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION seller_eta(p_at TIMESTAMPTZ, p_lead_hours NUMERIC)
RETURNS TIMESTAMPTZ
LANGUAGE sql IMMUTABLE AS $$
    -- Work on the UTC wall clock so the rounding never depends on the session TimeZone.
    SELECT (CASE WHEN t = date_trunc('hour', t) THEN t
                 ELSE date_trunc('hour', t) + interval '1 hour' END) AT TIME ZONE 'UTC'
      FROM (SELECT (p_at AT TIME ZONE 'UTC') + p_lead_hours * interval '1 hour' AS t) s
$$;

-- ---------------------------------------------------------------------------
-- seller_reserve v3: the v2 function plus approved-terms conditions.
--
-- New trailing parameters (all optional, so legacy callers are unchanged):
--   p_max_price   approved maximum unit price (cents)
--   p_currency    approved currency ('USD')
--   p_latest_eta  latest acceptable delivery time
--   p_lead_hours  seller default lead time, used when p_eta IS NULL
-- p_eta IS NULL  -> the ETA is computed HERE, inside the transaction, with seller_eta()
--                   from the part's lead_time_hours (or p_lead_hours).
--
-- For a NEW key, stock, price, currency and ETA are all checked by the same
-- conditional UPDATE that takes the stock, so nothing can change in between.
-- A failed condition records a definitive REJECTED outcome for the key (replayed
-- on retry, zero stock taken), with reason PART_NOT_FOUND | INSUFFICIENT_STOCK |
-- PRICE_CHANGED | ETA_CHANGED.
-- An EXISTING key is resolved first and replays its recorded outcome, whatever
-- the current price/stock/ETA are now.
-- ---------------------------------------------------------------------------
DROP FUNCTION IF EXISTS seller_reserve(TEXT, TEXT, JSONB, TEXT, TEXT, TEXT, INTEGER, TIMESTAMPTZ, TIMESTAMPTZ, UUID);

CREATE OR REPLACE FUNCTION seller_reserve(
    p_key          TEXT,
    p_hash         TEXT,
    p_body         JSONB,
    p_order_id     TEXT,
    p_line_id      TEXT,
    p_part_id      TEXT,
    p_qty          INTEGER,
    p_needed_by    TIMESTAMPTZ,
    p_eta          TIMESTAMPTZ,
    p_new_id       UUID,
    p_max_price    INTEGER     DEFAULT NULL,
    p_currency     TEXT        DEFAULT NULL,
    p_latest_eta   TIMESTAMPTZ DEFAULT NULL,
    p_lead_hours   NUMERIC     DEFAULT NULL
) RETURNS TABLE (
    result          TEXT,     -- RESERVED | REPLAYED | REJECTED | KEY_REUSED | OPERATION_CANCELLED
    http_status     INTEGER,
    error_code      TEXT,
    reservation_id  UUID
)
LANGUAGE plpgsql AS $$
DECLARE
    rec        idempotency_records%ROWTYPE;
    inv        inventory%ROWTYPE;
    v_status   TEXT;
    v_price    INTEGER;
    v_currency TEXT;
    v_eta      TIMESTAMPTZ;
    v_code     TEXT;
    v_terms    BOOLEAN := (p_max_price IS NOT NULL OR p_currency IS NOT NULL OR p_latest_eta IS NOT NULL);
BEGIN
    IF p_qty IS NULL OR p_qty <= 0 THEN
        RAISE EXCEPTION 'quantity must be positive' USING ERRCODE = '22023';
    END IF;
    IF v_terms AND (p_max_price IS NULL OR p_currency IS NULL OR p_latest_eta IS NULL) THEN
        RAISE EXCEPTION 'approved terms need max price, currency and latest ETA together' USING ERRCODE = '22023';
    END IF;
    IF p_max_price IS NOT NULL AND p_max_price <= 0 THEN
        RAISE EXCEPTION 'max price must be positive' USING ERRCODE = '22023';
    END IF;
    IF p_eta IS NULL AND p_lead_hours IS NULL THEN
        RAISE EXCEPTION 'need p_eta or p_lead_hours' USING ERRCODE = '22023';
    END IF;

    -- 1. Claim the key. If another transaction holds it, this waits for it.
    INSERT INTO idempotency_records AS ir
        (operation_key, request_hash, request_body, order_id, line_id, part_id, quantity,
         outcome, response_code, reservation_id, status_version)
    VALUES (p_key, p_hash, p_body, p_order_id, p_line_id, p_part_id, p_qty,
            'RESERVED', 201, p_new_id, 1)
    ON CONFLICT (operation_key) DO NOTHING;

    IF NOT FOUND THEN
        -- 2. Key already has a durable outcome: replay it, never re-execute.
        SELECT * INTO rec FROM idempotency_records ir WHERE ir.operation_key = p_key;

        IF rec.outcome = 'FENCED' THEN
            RETURN QUERY SELECT 'OPERATION_CANCELLED'::TEXT, 409, 'OPERATION_CANCELLED'::TEXT, NULL::UUID;
            RETURN;
        END IF;
        IF rec.outcome = 'RESERVED' THEN
            SELECT r.status INTO v_status FROM reservations r WHERE r.reservation_id = rec.reservation_id;
            IF v_status = 'CANCELLED' THEN
                RETURN QUERY SELECT 'OPERATION_CANCELLED'::TEXT, 409, 'OPERATION_CANCELLED'::TEXT, rec.reservation_id;
                RETURN;
            END IF;
        END IF;

        IF rec.request_hash IS DISTINCT FROM p_hash THEN
            RETURN QUERY SELECT 'KEY_REUSED'::TEXT, 409, 'IDEMPOTENCY_KEY_REUSED'::TEXT, rec.reservation_id;
            RETURN;
        END IF;

        IF rec.outcome = 'REJECTED' THEN
            RETURN QUERY SELECT 'REJECTED'::TEXT, rec.response_code, rec.error_code, NULL::UUID;
            RETURN;
        END IF;

        RETURN QUERY SELECT 'REPLAYED'::TEXT, 200, NULL::TEXT, rec.reservation_id;
        RETURN;
    END IF;

    -- 3. First time for this key: take stock ONLY if every approved term still holds.
    UPDATE inventory i
       SET available_quantity = i.available_quantity - p_qty,
           reserved_quantity  = i.reserved_quantity  + p_qty,
           updated_at         = now()
     WHERE i.part_id = p_part_id
       AND i.available_quantity >= p_qty
       AND (p_max_price  IS NULL OR i.unit_price_cents <= p_max_price)
       AND (p_currency   IS NULL OR i.currency = p_currency)
       AND (p_latest_eta IS NULL OR
            COALESCE(p_eta, seller_eta(now(), COALESCE(i.lead_time_hours, p_lead_hours))) <= p_latest_eta)
    RETURNING i.unit_price_cents, i.currency,
              COALESCE(p_eta, seller_eta(now(), COALESCE(i.lead_time_hours, p_lead_hours)))
         INTO v_price, v_currency, v_eta;

    IF NOT FOUND THEN
        -- Explain the definitive rejection (no stock was taken by this key).
        SELECT * INTO inv FROM inventory i WHERE i.part_id = p_part_id;
        IF NOT FOUND THEN
            v_code := 'PART_NOT_FOUND';
        ELSIF inv.available_quantity < p_qty THEN
            v_code := 'INSUFFICIENT_STOCK';
        ELSIF (p_max_price IS NOT NULL AND inv.unit_price_cents > p_max_price)
           OR (p_currency IS NOT NULL AND inv.currency <> p_currency) THEN
            v_code := 'PRICE_CHANGED';
        ELSIF p_latest_eta IS NOT NULL
          AND COALESCE(p_eta, seller_eta(now(), COALESCE(inv.lead_time_hours, p_lead_hours))) > p_latest_eta THEN
            v_code := 'ETA_CHANGED';
        ELSE
            v_code := 'INSUFFICIENT_STOCK';   -- stock moved between the UPDATE and this read
        END IF;
        UPDATE idempotency_records ir
           SET outcome = 'REJECTED', response_code = 409, error_code = v_code, reservation_id = NULL
         WHERE ir.operation_key = p_key;
        RETURN QUERY SELECT 'REJECTED'::TEXT, 409, v_code, NULL::UUID;
        RETURN;
    END IF;

    INSERT INTO reservations
        (reservation_id, operation_key, order_id, line_id, part_id, quantity,
         unit_price_cents, currency, needed_by, estimated_delivery_at,
         max_unit_price_cents, latest_acceptable_delivery_at)
    VALUES
        (p_new_id, p_key, p_order_id, p_line_id, p_part_id, p_qty,
         v_price, v_currency, p_needed_by, v_eta,
         p_max_price, p_latest_eta);

    RETURN QUERY SELECT 'RESERVED'::TEXT, 201, NULL::TEXT, p_new_id;
END;
$$;
