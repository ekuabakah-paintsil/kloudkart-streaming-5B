-- 05_scoreboard_v2.sql - Drill 2: the scoreboard in 5-minute windows, by category AND city.
--
-- The change Nana asked for: "show me the scoreboard in 5-minute windows, and
-- split each category by city, so we can see where a sale is taking off."
--
-- Why this doesn't touch the Spark checkpoint (runbook 7.1, D-42):
--   The scoreboard is built in PostgreSQL from raw_events, not kept as state
--   inside Spark. So a new shape is a new table plus one more step in
--   load_batch(). The Spark query, and so its checkpoint, stay exactly as they are.
--
-- How to apply (runbook 7.2): with the job STOPPED, together with the updated
-- 03_load_batch.sql, as ONE transaction (psql -1), so either everything
-- changes or nothing does:
--   Get-Content sql\05_scoreboard_v2.sql, sql\03_load_batch.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart -1 -v ON_ERROR_STOP=1 -f -
--
-- Why the job must be stopped: a batch already inside the OLD load_batch()
-- would finish with the old code after this commits, so its events would
-- reach raw_events but not scoreboard_v2. With the job stopped there is no
-- such batch. Files keep landing and simply wait.
--
-- Safe to run again: the rebuild empties the table first. The rebuild is one
-- DO block, so it is a single transaction even when this file is run on its
-- own (the README's setup loop), and part of the larger one under psql -1.

-- ---------------------------------------------------------------- the new table
-- One row per 5-minute window, category and city. The old scoreboard
-- (per minute, per category) stays and keeps working until readers switch.
CREATE TABLE IF NOT EXISTS scoreboard_v2 (
    window_start timestamptz NOT NULL,   -- start of the 5-minute window the events happened in, UTC
    category     text        NOT NULL,
    city         text        NOT NULL,   -- 'Unknown' when the row had no city
    views        bigint      NOT NULL DEFAULT 0,
    cart_adds    bigint      NOT NULL DEFAULT 0,
    purchases    bigint      NOT NULL DEFAULT 0,
    updated_at   timestamptz NOT NULL,   -- last time any count in this row changed
    PRIMARY KEY (window_start, category, city)
);

-- ---------------------------------------------------------------- the rebuild
-- One DO block = one transaction, so the lock below always has a transaction to live in.
DO $$
BEGIN
    -- Belt and braces: block any write to raw_events until this transaction ends,
    -- so the history below and the live counting after it can't overlap or leave a gap.
    -- (SHARE mode still lets everyone READ raw_events meanwhile.)
    LOCK TABLE raw_events IN SHARE MODE;

    -- Start from empty, so running this file twice can't double the history.
    TRUNCATE scoreboard_v2;

    -- Count every event already stored, once, in the new shape.
    -- date_bin cuts time into 5-minute windows starting on the hour (00, 05, 10, ...).
    INSERT INTO scoreboard_v2 (window_start, category, city, views, cart_adds, purchases, updated_at)
    SELECT date_bin('5 minutes', event_time, timestamptz '2000-01-01 00:00+00'),
           category,
           coalesce(nullif(city, ''), 'Unknown'),         -- blank city -> 'Unknown', never NULL
           count(*) FILTER (WHERE event_type = 'view'),
           count(*) FILTER (WHERE event_type = 'add_to_cart'),
           count(*) FILTER (WHERE event_type = 'purchase'),
           clock_timestamp()
    FROM raw_events
    GROUP BY 1, 2, 3;
END
$$;
