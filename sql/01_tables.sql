-- 01_tables.sql - every table the streaming job writes to.
--
-- Safe to run again: every statement uses IF NOT EXISTS, so re-running it
-- never drops or changes data that is already there.
--
-- How rows flow:
--   Spark writes each micro-batch into stage_events, then calls load_batch()
--   (03_load_batch.sql), which moves the batch in ONE transaction into:
--     raw_events   - every valid event, exactly once (event_id is the key)
--     quarantine   - every rejected row, with its reason and original text
--     scoreboard   - per-minute, per-category counts (02_scoreboard.sql)
--     scoreboard_v2 - 5-minute, per-category, per-city counts (05_scoreboard_v2.sql)
--   and records what happened in ingest_files and batch_log.
--
-- Times are stored as timestamptz in UTC. Ghana is UTC+0, so UTC is also local time.

-- ---------------------------------------------------------------- staging
-- One micro-batch at a time, as Spark parsed and checked it.
-- UNLOGGED: faster writes, and the contents are disposable. After a crash
-- the batch is simply written again, so nothing here needs to survive.
CREATE UNLOGGED TABLE IF NOT EXISTS stage_events (
    stream_name   text        NOT NULL,   -- which streaming query wrote it (its checkpoint name)
    batch_id      bigint      NOT NULL,   -- Spark's micro-batch number
    source_file   text        NOT NULL,   -- file the row came from
    row_seq       bigint      NOT NULL,   -- position in the batch, keeps file order
    file_size     bigint,                 -- file size in bytes when Spark read it (F-16 check)
    landed_at     timestamptz,            -- when the file landed (its modification time)
    raw_line      text        NOT NULL,   -- the row exactly as it arrived
    reason        text,                   -- NULL = valid; otherwise why it is rejected
    content_hash  text,                   -- fingerprint of the cleaned fields (F-06 check)
    event_id      text,
    event_time    timestamptz,
    session_id    text,
    customer_id   text,
    product_id    integer,
    category      text,
    event_type    text,
    quantity      integer,
    unit_price    numeric(12,2),
    currency      text,
    device        text,
    city          text
);
CREATE INDEX IF NOT EXISTS stage_events_batch ON stage_events (stream_name, batch_id);

-- ---------------------------------------------------------------- raw events
-- Every valid event, cleaned, stored once. The primary key on event_id is
-- what makes a re-upload harmless: a second copy has nowhere to go.
-- The CHECK constraints are a safety net behind Spark's validation: a bad
-- value that slipped through would fail the batch loudly, not load quietly.
CREATE TABLE IF NOT EXISTS raw_events (
    event_id      text          PRIMARY KEY,
    event_time    timestamptz   NOT NULL,
    session_id    text,                          -- blank allowed (F-14): kept, not quarantined
    customer_id   text,                          -- blank = guest shopper (not an error)
    product_id    integer       NOT NULL,
    category      text          NOT NULL CHECK (category IN
                    ('Phones and Accessories', 'Appliances', 'Fashion', 'Groceries')),
    event_type    text          NOT NULL CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    quantity      integer       NOT NULL CHECK (quantity > 0),
    unit_price    numeric(12,2) NOT NULL CHECK (unit_price >= 0),
    currency      text          NOT NULL CHECK (currency = 'GHS'),   -- pesewas converted (F-01)
    device        text,
    city          text,
    raw_line      text          NOT NULL,        -- original row, so every fix can be checked
    content_hash  text          NOT NULL,
    source_file   text          NOT NULL,
    row_seq       bigint        NOT NULL,
    landed_at     timestamptz,
    loaded_at     timestamptz   NOT NULL,        -- when it became queryable
    stream_name   text          NOT NULL,
    batch_id      bigint        NOT NULL
);
-- Finance's daily figure and the scoreboard both look events up by time.
CREATE INDEX IF NOT EXISTS raw_events_time ON raw_events (event_time);
CREATE INDEX IF NOT EXISTS raw_events_batch ON raw_events (stream_name, batch_id);

-- ---------------------------------------------------------------- quarantine
-- Rejected rows, never dropped. The key is a fingerprint of the original
-- line, so a re-uploaded bad row is recognised as a copy and not stored twice.
CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_key  text        PRIMARY KEY,     -- md5 of raw_line
    reason          text        NOT NULL,        -- e.g. 'F-07 quantity zero or negative'
    raw_line        text        NOT NULL,
    source_file     text        NOT NULL,
    landed_at       timestamptz,
    quarantined_at  timestamptz NOT NULL,
    stream_name     text        NOT NULL,
    batch_id        bigint      NOT NULL
);
CREATE INDEX IF NOT EXISTS quarantine_batch ON quarantine (stream_name, batch_id);

-- ---------------------------------------------------------------- per-file record
-- One row per file per stream: what was in it and where every row went.
-- rows_total = rows_loaded + rows_quarantined + rows_duplicate, always.
-- landed_at and queryable_at give each file's landed-to-queryable time.
CREATE TABLE IF NOT EXISTS ingest_files (
    stream_name       text        NOT NULL,
    source_file       text        NOT NULL,
    file_size         bigint,
    landed_at         timestamptz,
    batch_id          bigint      NOT NULL,
    rows_total        integer     NOT NULL,
    rows_loaded       integer     NOT NULL,
    rows_quarantined  integer     NOT NULL,
    rows_duplicate    integer     NOT NULL,
    queryable_at      timestamptz NOT NULL,
    PRIMARY KEY (stream_name, source_file)
);

-- ---------------------------------------------------------------- per-batch record
-- One row per committed micro-batch. If a batch is re-run after it already
-- committed (the job died between our commit and Spark's), this row tells
-- load_batch() to do nothing the second time.
CREATE TABLE IF NOT EXISTS batch_log (
    stream_name       text        NOT NULL,
    batch_id          bigint      NOT NULL,
    files             integer     NOT NULL,
    rows_total        integer     NOT NULL,
    rows_loaded       integer     NOT NULL,
    rows_quarantined  integer     NOT NULL,
    rows_duplicate    integer     NOT NULL,
    committed_at      timestamptz NOT NULL,
    PRIMARY KEY (stream_name, batch_id)
);
