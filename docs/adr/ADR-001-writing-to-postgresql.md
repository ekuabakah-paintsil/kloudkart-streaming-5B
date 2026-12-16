# ADR-001: How the Stream Writes to PostgreSQL

**Status:** Accepted
**Date:** 15 December 2026
**Decision owner:** Ekua Micah Abakah-Paintsil
**Related:** ADR-002 (duplicate safety), decisions log D-13, D-16, D-19, D-20

## Context

Every few seconds, a micro-batch of cleaned and checked rows has to reach
three places in PostgreSQL, the analytics database that isn't changing:

- `raw_events`: valid events, each stored once
- `quarantine`: rejected rows, with a reason
- `scoreboard`: per-minute, per-category counts

What makes this hard is that **the job can die at any moment**, including in
the middle of writing. That's Drill 1. After a restart, Spark re-runs the
last unfinished batch from its checkpoint. So whatever we write must be:

1. **All-or-nothing across the three tables.** A crash must never leave
   raw events stored but the scoreboard not updated, or the reverse.
2. **Safe to run twice.** A batch that already reached the database may be
   sent again.
3. **Fast enough for 30 seconds** on 2 CPUs.
4. **Free of written-down passwords.**

## Options considered

### A. Spark's built-in JDBC writer, straight into `raw_events`
`batch.write.jdbc(..., mode="append")`.
- **For:** One line of code; it's the "standard" Spark answer.
- **Against:** It can only append. The first re-sent `event_id` breaks the
  primary key and the whole batch fails, so the job stops on the first
  duplicate. Remove the key to avoid that, and duplicates are stored. It
  also can't update the scoreboard in the same transaction, and each task
  commits on its own, so a crash can leave part of a batch written.
- **Verdict:** Fails requirements 1 and 2.

### B. Collect the batch to the driver and insert row by row with psycopg
- **For:** Full SQL control (`ON CONFLICT`); one transaction.
- **Against:** Every row travels through the Python driver. Simple at
  26 events/s, but the slowest path as volume grows, and it throws away
  Spark's parallel write.
- **Verdict:** Works, but scales worst. Kept as the fallback.

### C. Spark writes to a staging table; one SQL function moves the batch in one transaction (**chosen**)
1. Spark appends the whole batch, valid and rejected rows, to an unlogged
   `stage_events` table over JDBC, in bulk (`reWriteBatchedInserts=true`).
2. The driver makes **one** call: `SELECT load_batch(stream, batch_id)`.
3. `load_batch()` (`sql/03_load_batch.sql`) does everything else inside a
   single transaction: insert new events, quarantine rejects, add new events
   to the scoreboard, record each file and the batch, and clear staging.

- **For:** Meets all four requirements. Spark keeps the parallel, bulk part
  (cleaning and staging), and PostgreSQL does the part only a database can
  do atomically. This is a common production pattern ("stage, then merge").
- **Against:** Two moving parts instead of one, and the merge logic lives in
  SQL rather than Python, so a reviewer needs to read both.

### D. Spark's `foreach` sink, one database call per row
- **Against:** One round trip per row and no batch-level transaction. Rejected.

## Decision

**Option C.** Each micro-batch is staged by Spark, then committed by one
`load_batch()` call in a single PostgreSQL transaction.

How each requirement is met:

| Requirement | How |
|---|---|
| 1. All-or-nothing | One transaction covers raw events, quarantine, scoreboard, `ingest_files` and `batch_log`. A crash before the commit leaves nothing. |
| 2. Safe to run twice | A crash *before* our commit: staging leftovers are deleted when the batch retries, and it runs from scratch. A crash *after* our commit but before Spark's: `batch_log` already has the batch, so `load_batch()` does nothing (D-16). The events themselves are protected by their key either way (ADR-002). |
| 3. Fast enough | Measured: a steady batch takes about 1 s end to end, and the slowest file in steady running was queryable in 6.9 s (`latency_report.md`). |
| 4. No written passwords | Spark's JDBC writer and psycopg both read the password from the environment, which comes from `.env`. Nothing in code, SQL or documents holds one. |

## Consequences

- **Good:** A crash can't leave the tables out of step. A re-run can't
  double anything. Every batch leaves a record (`batch_log`) and every file
  leaves one too (`ingest_files`), which is what the reconciliation and the
  latency report are built from.
- **Cost:** One extra write of every row into staging. It's unlogged, so
  it's cheap, and it's emptied after every batch, so it never grows.
- **Cost:** `load_batch()` is one function of about 100 lines of SQL. If it
  is wrong, every batch is wrong. It was tested before use (duplicate inside
  a batch, reused id, bad row, re-run after commit, full re-upload), and it is
  checked after every run by `tools/check_db.sql`.
- **Database constraints as a safety net (D-19):** If a bad value ever got
  past Spark's checks, the CHECK constraints fail the batch loudly instead of
  storing it. The job then stops and the freshness alert fires, which is
  better than wrong numbers.

## Evidence

- Run 1, 15 Dec: 65 batches, 11,800 rows. `loaded + quarantined + duplicate = landed`
  for every file and every batch (`docs/evidence/ingest_files_run1.csv`,
  `batch_log_run1.csv`, `check_db_run1.txt`). Staging was empty after the run.
- Re-run safety on a live stream: tested before delivery by deleting Spark's
  record of a finished batch and restarting. The job reported
  `batch 16 already loaded, skipped` and no table changed. It is proven on
  this machine in Drill 1 (post-mortem).

## Revisit when

- Volume grows to the point where staging and merging one batch takes longer
  than the trigger interval. The load test finds where that is.
- The feed moves to a queue (stretch ADR). This write path doesn't depend on
  where rows come from, so it should carry over unchanged.
