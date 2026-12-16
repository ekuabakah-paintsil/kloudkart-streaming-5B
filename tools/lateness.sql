-- lateness.sql - how late events arrive, measured on the stored events.
--
-- Run from the project folder:
--   Get-Content tools\lateness.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
--
-- Lateness = when the event's file landed minus when the event happened.
-- Used to set and defend the late-data limit (ADR-003).

-- How late each stored event was, in seconds, sorted into bands.
-- The band labels start with a number so they sort in order.
SELECT CASE WHEN s <= 30    THEN '1 up to 30 s'
            WHEN s <= 120   THEN '2 30 s-2 min'
            WHEN s <= 1800  THEN '3 2-30 min'
            WHEN s <= 10800 THEN '4 30 min-3 h'
            WHEN s <= 86400 THEN '5 3-24 h'
            ELSE                 '6 over 24 h' END AS lateness,
       count(*)                                    AS events,
       count(*) FILTER (WHERE event_type = 'purchase') AS purchases,
       round(max(s) / 3600.0, 1)                   AS max_hours
FROM (SELECT event_type, extract(epoch FROM landed_at - event_time) AS s
      FROM raw_events) x
GROUP BY 1
ORDER BY 1;

-- Rows quarantined for being too late or in the future (0 means the limit cut nothing).
SELECT reason, count(*) FROM quarantine WHERE reason LIKE 'F-04%' GROUP BY 1;
