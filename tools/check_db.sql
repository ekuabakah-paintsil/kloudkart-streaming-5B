-- check_db.sql - is everything in the database accounted for?
--
-- Run from the project folder:
--   Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
--
-- Compare the first result's rows_total with the profile of the same folder:
-- they must be equal, and loaded + quarantined + duplicate must add up to it.

\echo '== 1. every row that landed, and where it went (must add up)'
SELECT count(*)              AS files,
       sum(rows_total)       AS rows_total,
       sum(rows_loaded)      AS loaded,
       sum(rows_quarantined) AS quarantined,
       sum(rows_duplicate)   AS duplicate,
       sum(rows_total) = sum(rows_loaded) + sum(rows_quarantined) + sum(rows_duplicate) AS adds_up
FROM ingest_files;

\echo '== 2. the tables agree with the per-file record'
-- Each comparison is true or false: true means the table and the record agree.
SELECT (SELECT count(*) FROM raw_events)  = (SELECT sum(rows_loaded) FROM ingest_files)      AS raw_matches,
       (SELECT count(*) FROM quarantine)  = (SELECT sum(rows_quarantined) FROM ingest_files) AS quarantine_matches,
       (SELECT count(*) FROM stage_events) = 0                                               AS staging_empty;

\echo '== 3. scoreboard = a fresh count of raw_events, minute by minute (0 rows = exact)'
-- Recount raw_events per minute and category, line it up with the scoreboard
-- (FULL JOIN keeps minutes that exist on only one side), and show any row
-- where the two differ. No rows means the scoreboard is exactly right.
SELECT coalesce(s.minute, r.minute) AS minute, coalesce(s.category, r.category) AS category,
       s.views, r.views AS raw_views, s.cart_adds, r.cart_adds AS raw_cart_adds,
       s.purchases, r.purchases AS raw_purchases
FROM scoreboard s
FULL JOIN (SELECT date_trunc('minute', event_time) AS minute, category,
                  count(*) FILTER (WHERE event_type = 'view')        AS views,
                  count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_adds,
                  count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
           FROM raw_events GROUP BY 1, 2) r
       ON r.minute = s.minute AND r.category = s.category
WHERE s.views IS DISTINCT FROM r.views
   OR s.cart_adds IS DISTINCT FROM r.cart_adds
   OR s.purchases IS DISTINCT FROM r.purchases;

\echo '== 4. why rows were quarantined'
SELECT reason, count(*) FROM quarantine GROUP BY 1 ORDER BY 2 DESC;

\echo '== 5. landed-to-queryable time per file, in seconds'
-- queryable_at - landed_at is how long each file took to become queryable.
-- extract(epoch ...) turns that gap into seconds; percentile_cont(0.5) is the
-- median and percentile_cont(0.95) the time 95% of files beat.
-- Each file counts once, at the FIRST time it became queryable: a later
-- re-read by another stream (e.g. a new checkpoint, runbook 8.1) is not latency.
SELECT count(*)                                                            AS files,
       round(min(lag_s), 1)                                                AS min_s,
       round((percentile_cont(0.5)  WITHIN GROUP (ORDER BY lag_s))::numeric, 1) AS median_s,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY lag_s))::numeric, 1) AS p95_s,
       round(max(lag_s), 1)                                                AS max_s
FROM (SELECT DISTINCT ON (source_file)                                     -- first load of each file
             extract(epoch FROM queryable_at - landed_at) AS lag_s
      FROM ingest_files
      ORDER BY source_file, queryable_at) first_load;

\echo '== 6. Finance figure: purchases per day'
SELECT * FROM daily_purchases;
