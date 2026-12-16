-- check_scoreboard_v2.sql - Drill 2 proof: the new scoreboard counted nothing twice and skipped nothing.
--
-- Run (read-only, safe any time):
--   Get-Content tools\check_scoreboard_v2.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
--
-- Same idea as check 3 of check_db.sql, in the new shape: recount raw_events
-- per 5-minute window, category and city, and compare with scoreboard_v2.

\echo '== A. scoreboard_v2 = a fresh count of raw_events per 5-min window, category, city (0 rows = exact)'
-- FULL JOIN keeps rows that exist on only one side; any row shown is a difference.
SELECT coalesce(s.window_start, r.window_start) AS window_start,
       coalesce(s.category, r.category)         AS category,
       coalesce(s.city, r.city)                 AS city,
       s.views, r.views AS raw_views, s.cart_adds, r.cart_adds AS raw_cart_adds,
       s.purchases, r.purchases AS raw_purchases
FROM scoreboard_v2 s
FULL JOIN (SELECT date_bin('5 minutes', event_time, timestamptz '2000-01-01 00:00+00') AS window_start,
                  category,
                  coalesce(nullif(city, ''), 'Unknown') AS city,
                  count(*) FILTER (WHERE event_type = 'view')        AS views,
                  count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_adds,
                  count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
           FROM raw_events GROUP BY 1, 2, 3) r
       ON r.window_start = s.window_start AND r.category = s.category AND r.city = s.city
WHERE s.views IS DISTINCT FROM r.views
   OR s.cart_adds IS DISTINCT FROM r.cart_adds
   OR s.purchases IS DISTINCT FROM r.purchases;

\echo '== B. old and new scoreboards agree on the grand totals (must be t, t, t)'
-- Both are built from the same new events, so their totals must be identical.
SELECT (SELECT sum(views)     FROM scoreboard) = (SELECT sum(views)     FROM scoreboard_v2) AS views_match,
       (SELECT sum(cart_adds) FROM scoreboard) = (SELECT sum(cart_adds) FROM scoreboard_v2) AS cart_adds_match,
       (SELECT sum(purchases) FROM scoreboard) = (SELECT sum(purchases) FROM scoreboard_v2) AS purchases_match;

\echo '== C. the switch-over: when the history was rebuilt, and what was counted live after it'
-- The rebuild stamps every row it writes, so the earliest updated_at is the
-- switch-over time. Batches committed after it were counted by load_batch() live.
SELECT (SELECT min(updated_at) FROM scoreboard_v2)                        AS rebuilt_at,
       count(*)                                                          AS batches_since,
       coalesce(sum(rows_loaded), 0)                                     AS events_counted_live,
       (SELECT count(*) FROM raw_events)                                 AS raw_events_now
FROM batch_log
WHERE committed_at > (SELECT min(updated_at) FROM scoreboard_v2);
