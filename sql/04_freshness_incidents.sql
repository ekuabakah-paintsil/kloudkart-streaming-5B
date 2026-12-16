-- 04_freshness_incidents.sql - one row per freshness incident, written by
-- jobs/freshness_alert.py. It is the record of every alert: when it fired,
-- when it cleared, how stale the numbers got, and how many emails it sent.
--
-- Safe to run again (IF NOT EXISTS).

CREATE TABLE IF NOT EXISTS freshness_incidents (
    incident_id   bigserial    PRIMARY KEY,
    stream_name   text         NOT NULL,
    opened_at     timestamptz  NOT NULL,     -- first check that saw more than the threshold
    cleared_at    timestamptz,               -- NULL while the incident is still open
    worst_lag_s   numeric(8,1) NOT NULL,     -- stalest the numbers got, in seconds
    emails_sent   integer      NOT NULL DEFAULT 0
);
