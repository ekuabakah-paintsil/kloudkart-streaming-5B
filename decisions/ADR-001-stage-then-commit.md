# ADR-001: Stage each micro-batch, then commit it to PostgreSQL in one transaction

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ekua Micah Abakah-Paintsil

Related: ADR-002 (duplicate safety); decisions log D-13, D-16, D-19, D-20.

## Context

Every few seconds, a micro-batch of cleaned and checked rows has to reach
three places in PostgreSQL, the analytics database that isn't changing:

- `raw_events`: valid events, each stored once
- `quarantine`: rejected rows, with a reason
- `scoreboard`: per-minute, per-category counts

What makes this hard is that **the job can die at any moment**, including in
the middle of writing (Drill 1). After a restart, Spark re-runs the last
unfinished batch from its checkpoint. So whatever is written must be:

1. **All-or-nothing across the three tables.** A crash must never leave raw
   events stored but the scoreboard not updated, or the reverse.
2. **Safe to run twice.** A batch that already reached the database may be
   sent again.
3. **Fast enough for 30 seconds** on 2 CPUs.
4. **Free of written-down passwords.**

## Decision

I stage each micro-batch from Spark into an unlogged `stage_events` table
over JDBC, then commit it with **one** `SELECT load_batch(stream, batch_id)`
call that moves it into `raw_events`, `quarantine`, the scoreboards,
`ingest_files` and `batch_log` in a single transaction.

How each requirement is met:

| Requirement | How |
|---|---|
| 1. All-or-nothing | One transaction covers raw events, quarantine, scoreboards, `ingest_files` and `batch_log`. A crash before the commit leaves nothing. |
| 2. Safe to run twice | A crash *before* the commit: staging leftovers are deleted when the batch retries, and it runs from scratch. A crash *after* the commit but before Spark's: `batch_log` already has the batch, so `load_batch()` does nothing (D-16). The events are protected by their key either way (ADR-002). |
| 3. Fast enough | A steady batch takes about 1 s end to end; the slowest steady file was queryable in 6.9 s (`latency_report.md`). |
| 4. No written passwords | Spark's JDBC writer and psycopg both read the password from the environment, which comes from `.env`. |

## Alternatives considered

### Alternative A: Spark's built-in JDBC writer, straight into `raw_events`

- **How it would work:** `batch.write.jdbc(..., mode="append")` into `raw_events`.
- **Why it is attractive:** One line of code; the standard Spark answer.
- **Why rejected:** It can only append. The first re-sent `event_id` breaks
  the primary key and the whole batch fails; remove the key and duplicates are
  stored. It can't update the scoreboard in the same transaction, and each
  task commits on its own, so a crash can leave part of a batch written.
  Fails requirements 1 and 2.

### Alternative B: Collect the batch to the driver and insert with psycopg

- **How it would work:** `batch.collect()`, then `INSERT ... ON CONFLICT` from
  Python in one transaction.
- **Why it is attractive:** Full SQL control and one transaction.
- **Why rejected:** Every row travels through the Python driver. Fine at
  26 events/s, but the slowest path as volume grows, and it throws away
  Spark's parallel write. Kept as the fallback.

### Alternative C: Spark's `foreach` sink, one database call per row

- **How it would work:** A writer object opens a connection and inserts each
  row as Spark hands it over.
- **Why it is attractive:** No staging table.
- **Why rejected:** One round trip per row, and no batch-level transaction,
  so requirement 1 fails.

## Consequences

- **What this buys:** A crash can't leave the tables out of step, and a
  re-run can't double anything. Every batch and every file leaves a record
  (`batch_log`, `ingest_files`), which the reconciliation, the latency report
  and the freshness alert are all built from. Database CHECK constraints are
  a last safety net (D-19): a bad value that got past Spark fails the batch
  loudly instead of being stored, and the alert fires.
- **What this costs:** One extra write of every row into staging (unlogged,
  emptied every batch, so cheap). Two moving parts, Python and about 140
  lines of SQL, so a reviewer must read both.
- **What it costs the client if I am wrong:** If `load_batch()` has a bug,
  every batch is wrong in the same way. That is why it was tested before use
  (duplicate inside a batch, reused id, bad row, re-run after commit, full
  re-upload) and is checked after every run by `tools/check_db.sql`.
- **What would make me revisit this:** Staging and merging one batch taking
  longer than the 5-second trigger. The load test found that point near
  1,500 events/s (ADR-004).

## What this survives

| Event | Result | Evidence |
|---|---|---|
| Job killed while writing a batch (Drill 1) | Batch 118 re-ran in full: 204 rows, nothing doubled | `10_drill1/` |
| Re-run of a batch already committed | `already loaded, skipped`; no table changed (tested before delivery) | D-16 |
| A whole re-upload | 3,904 rows, 0 loaded | `02_run1/batch_log_run1.csv` |
| Tripling and a flash sale on top | Fresh up to 1,000 events/s, about 6× the expected peak | ADR-004 |
| Swapping the folder for a queue | This write path was reused unchanged | ADR-005 |
| A new checkpoint re-reading everything | 20,633 rows, 0 stored twice | `11_new_checkpoint/` |
