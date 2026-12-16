-- kafka_check.sql - stretch proof: the topic stream (kafka_v1) lands the same tables, duplicate-safe.
--
-- Run after the replay has loaded, with t = the UTC time the replay started:
--   Get-Content tools\kafka_check.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart -v t="2026-12-16 10:30:00"

\echo '== K1. the topic stream, before and after the replay started (replay row: 0 loaded expected)'
-- The replay re-sends rows the database already holds, so they must all come back as duplicates.
SELECT CASE WHEN min(committed_at) >= :'t'::timestamptz THEN 'replay' ELSE 'live feed' END AS phase,
       count(*)              AS batches,
       sum(rows_total)       AS rows_total,
       sum(rows_loaded)      AS loaded,
       sum(rows_quarantined) AS quarantined,
       sum(rows_duplicate)   AS duplicate
FROM batch_log
WHERE stream_name = 'kafka_v1'
GROUP BY committed_at >= :'t'::timestamptz
ORDER BY 1;

\echo '== K2. messages read by the job (compare with the sum of the topic high watermarks)'
SELECT sum(rows_total) AS messages_read FROM batch_log WHERE stream_name = 'kafka_v1';

\echo '== K3. both streams together: every row adds up, scoreboards exact'
SELECT (SELECT count(*) FROM raw_events) = (SELECT sum(rows_loaded) FROM ingest_files)        AS raw_matches,
       (SELECT sum(rows_total) FROM ingest_files)
         = (SELECT sum(rows_loaded + rows_quarantined + rows_duplicate) FROM ingest_files)    AS adds_up,
       (SELECT count(*) FROM stage_events) = 0                                                AS staging_empty;
