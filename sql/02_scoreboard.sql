-- 02_scoreboard.sql - the live scoreboard and Finance's daily purchase figure.
--
-- Safe to run again (IF NOT EXISTS / CREATE OR REPLACE / DROP ... IF EXISTS).
-- Note: running this file again points scoreboard_last_hour back at this
-- per-minute scoreboard; 06_switch_readers.sql points it at scoreboard_v2.
-- The README's setup loop runs both, in order, so it always ends on v2.

-- ---------------------------------------------------------------- scoreboard
-- Views, cart adds and purchases per minute (by event time) and per category.
-- load_batch() adds to it only the events that were NEW in a batch, in the
-- same transaction that stores them in raw_events. So the scoreboard always
-- equals a count of raw_events, and a duplicate can never reach it.
CREATE TABLE IF NOT EXISTS scoreboard (
    minute      timestamptz NOT NULL,     -- the minute the events happened, UTC
    category    text        NOT NULL,
    views       bigint      NOT NULL DEFAULT 0,
    cart_adds   bigint      NOT NULL DEFAULT 0,
    purchases   bigint      NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL,     -- last time any count in this row changed
    PRIMARY KEY (minute, category)
);

-- ---------------------------------------------------------------- what Nana reads
-- The scoreboard for the last hour, newest minute first, with the
-- cart-to-purchase rate: the signal that was missed in last month's sale.
-- Dropped and created (not CREATE OR REPLACE) because 06 gives the view
-- different columns, which CREATE OR REPLACE can't undo.
DROP VIEW IF EXISTS scoreboard_last_hour;
CREATE VIEW scoreboard_last_hour AS
SELECT minute,
       category,
       views,
       cart_adds,
       purchases,
       -- purchases per cart add; NULLIF avoids dividing by zero when there are no cart adds
       round(purchases::numeric / NULLIF(cart_adds, 0), 2) AS purchases_per_cart_add,
       updated_at
FROM scoreboard
WHERE minute >= now() - interval '1 hour'
ORDER BY minute DESC, category;

-- ---------------------------------------------------------------- Finance's figure
-- One row per day: purchases, units and value in cedis, from raw_events.
-- This is the figure that has to match Finance exactly: each purchase once,
-- in cedis, on the day it happened (not the day its file arrived).
CREATE OR REPLACE VIEW daily_purchases AS
SELECT (event_time AT TIME ZONE 'UTC')::date  AS day,
       count(*)                               AS purchases,
       sum(quantity)                          AS units,
       sum(quantity * unit_price)             AS value_ghs
FROM raw_events
WHERE event_type = 'purchase'
GROUP BY 1
ORDER BY 1;
