-- Applied at startup; every statement is idempotent so replicas can race safely.

-- Source of truth. Everything else can be rebuilt from this table.
CREATE TABLE IF NOT EXISTS events (
    seq            BIGSERIAL PRIMARY KEY,          -- replay order
    store_id       INT         NOT NULL,
    event_id       TEXT        NOT NULL,
    type           TEXT        NOT NULL,
    sale_id        TEXT,
    card_id        TEXT,
    account_id     TEXT,
    amount         BIGINT,                         -- minor units
    points         BIGINT,
    occurred_at    TIMESTAMPTZ NOT NULL,
    business_date  DATE        NOT NULL,
    received_at    TIMESTAMPTZ NOT NULL DEFAULT now(),  -- stored so rebuild never reads the clock
    payload        JSONB       NOT NULL,
    payload_hash   TEXT        NOT NULL,
    outcome        TEXT,                           -- saved online decision (later steps)
    txid           XID8        NOT NULL DEFAULT pg_current_xact_id(),   -- lets the live stream tell "committed" from "not yet"
    UNIQUE (store_id, event_id)                    -- the exactly-once guard
);
CREATE INDEX IF NOT EXISTS events_stream_idx ON events (txid, seq);
CREATE INDEX IF NOT EXISTS events_sale_idx ON events (sale_id);
-- one SALE per sale_id: a second one with a new event_id is a conflict, first writer wins
CREATE UNIQUE INDEX IF NOT EXISTS one_sale_per_sale_id ON events (sale_id) WHERE type = 'SALE';

-- ---- read models: all rebuildable from events ----

-- what each sale has already posted, per business date
CREATE TABLE IF NOT EXISTS sale_booked (
    sale_id        TEXT   NOT NULL,
    business_date  DATE   NOT NULL,
    booked_minor   BIGINT NOT NULL,
    PRIMARY KEY (sale_id, business_date)
);

CREATE TABLE IF NOT EXISTS day_totals (
    store_id           INT    NOT NULL,
    business_date      DATE   NOT NULL,
    status             TEXT   NOT NULL DEFAULT 'OPEN',   -- OPEN | CLOSED
    regular_net_minor  BIGINT NOT NULL DEFAULT 0,
    adjustments_minor  BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (store_id, business_date)
);

-- latest closed business date per store. A row also marks a store as "known" to the closer.
CREATE TABLE IF NOT EXISTS store_state (
    store_id       INT PRIMARY KEY,
    closed_through DATE
);

-- late money: lands in the next open day, linked to the day it belongs to
CREATE TABLE IF NOT EXISTS adjustments (
    store_id          INT    NOT NULL,
    original_date     DATE   NOT NULL,
    posting_date      DATE   NOT NULL,
    sale_id           TEXT   NOT NULL,
    trigger_event_id  TEXT   NOT NULL,
    delta_minor       BIGINT NOT NULL,
    PRIMARY KEY (store_id, trigger_event_id, original_date)
);
CREATE INDEX IF NOT EXISTS adjustments_original_idx ON adjustments (store_id, original_date);

-- a closed day's stored figures are never updated again (deleting is for rebuild only)
CREATE OR REPLACE FUNCTION forbid_closed_day_update() RETURNS trigger AS $$
BEGIN
    IF OLD.status = 'CLOSED' THEN
        RAISE EXCEPTION 'day % of store % is closed', OLD.business_date, OLD.store_id;
    END IF;
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER closed_day_guard BEFORE UPDATE ON day_totals
    FOR EACH ROW EXECUTE FUNCTION forbid_closed_day_update();

CREATE TABLE IF NOT EXISTS gift_cards (
    card_id             TEXT   PRIMARY KEY,
    balance_minor       BIGINT NOT NULL,       -- may go negative: offline spend is always applied
    initial_minor       BIGINT NOT NULL,
    offline_limit_minor BIGINT NOT NULL        -- L: most one store may hold unacknowledged
);

-- the K stores allowed to accept this card offline
CREATE TABLE IF NOT EXISTS card_offline_stores (
    card_id   TEXT NOT NULL,
    store_id  INT  NOT NULL,
    PRIMARY KEY (card_id, store_id)
);

-- one row per posting, so any total can be traced to events
CREATE TABLE IF NOT EXISTS event_audit (
    store_id       INT    NOT NULL,
    event_id       TEXT   NOT NULL,
    original_date  DATE   NOT NULL,
    posting_date   DATE   NOT NULL,
    sale_id        TEXT,
    disposition    TEXT   NOT NULL,
    delta_minor    BIGINT NOT NULL,
    reason         TEXT,
    PRIMARY KEY (store_id, event_id, original_date)
);
CREATE INDEX IF NOT EXISTS event_audit_day_idx ON event_audit (store_id, posting_date);

-- exceptions finance/fraud want to filter on. Only flags that come from stored events live
-- here; rejected events (ID conflicts) stay in ingest_log because they can't be rebuilt.
CREATE TABLE IF NOT EXISTS flags (
    flag          TEXT NOT NULL,
    subject_type  TEXT NOT NULL,        -- sale | event | card | account
    subject_id    TEXT NOT NULL,
    sale_id       TEXT,                 -- lets booking refresh a sale's flags
    store_id      INT,                  -- where it happened, for filtering
    business_date DATE,                 -- when it happened, for filtering
    detail        TEXT,
    PRIMARY KEY (flag, subject_type, subject_id)
);
CREATE INDEX IF NOT EXISTS flags_store_date_idx ON flags (store_id, business_date);
CREATE INDEX IF NOT EXISTS flags_sale_idx ON flags (sale_id);

-- points balance per account: the sum of every unique earn and burn
CREATE TABLE IF NOT EXISTS loyalty_accounts (
    account_id      TEXT   PRIMARY KEY,
    balance_points  BIGINT NOT NULL          -- may go negative: offline burns are always recorded
);

-- Resends, ID conflicts and rejected events. Ingest history, not rebuildable.
CREATE TABLE IF NOT EXISTS ingest_log (
    id           BIGSERIAL PRIMARY KEY,
    store_id     INT         NOT NULL,
    event_id     TEXT,                             -- null when the event had no usable ID
    kind         TEXT        NOT NULL,             -- DUPLICATE | CONFLICT | INVALID
    reason       TEXT,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    raw          JSONB
);
CREATE INDEX IF NOT EXISTS ingest_log_store_idx ON ingest_log (store_id, event_id);

-- ---- snapshots: a copy of every read model at a seq watermark, so rebuild = restore + replay tail ----

CREATE TABLE IF NOT EXISTS snapshots (
    id            BIGSERIAL PRIMARY KEY,
    upto_seq      BIGINT      NOT NULL,     -- every event with seq <= this is reflected in the copy
    totals_sha256 TEXT        NOT NULL,
    state_sha256  TEXT        NOT NULL,
    table_hashes  JSONB       NOT NULL,     -- checked before a restore, so a damaged snapshot is refused
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS snap_store_state (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE store_state);
CREATE TABLE IF NOT EXISTS snap_sale_booked (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE sale_booked);
CREATE TABLE IF NOT EXISTS snap_day_totals (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE day_totals);
CREATE TABLE IF NOT EXISTS snap_adjustments (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE adjustments);
CREATE TABLE IF NOT EXISTS snap_event_audit (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE event_audit);
CREATE TABLE IF NOT EXISTS snap_flags (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE flags);
CREATE TABLE IF NOT EXISTS snap_gift_cards (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE gift_cards);
CREATE TABLE IF NOT EXISTS snap_card_offline_stores (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE card_offline_stores);

CREATE TABLE IF NOT EXISTS snap_loyalty_accounts (snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE, LIKE loyalty_accounts);

CREATE INDEX IF NOT EXISTS snap_loyalty_accounts_idx ON snap_loyalty_accounts (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_store_state_idx ON snap_store_state (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_sale_booked_idx ON snap_sale_booked (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_day_totals_idx ON snap_day_totals (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_adjustments_idx ON snap_adjustments (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_event_audit_idx ON snap_event_audit (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_flags_idx ON snap_flags (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_gift_cards_idx ON snap_gift_cards (snapshot_id);
CREATE INDEX IF NOT EXISTS snap_card_offline_stores_idx ON snap_card_offline_stores (snapshot_id);

