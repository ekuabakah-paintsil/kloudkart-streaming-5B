# ADR-002: Make raw events and scoreboard counts duplicate-safe by `event_id`, in the database

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ekua Micah Abakah-Paintsil

Related: ADR-001 (write path), ADR-003 (late data), `data_findings.md` F-02, F-06,
F-17; decisions log D-14, D-15, D-17.
Timings measured on an Intel Core i7-10510U laptop (31.7 GB RAM), Spark container
limited to 2 CPUs / 4 GB.

## Context

Double counting scares Nana more than slowness. A day's purchases must match
Finance exactly. The diagnosis showed where copies come from:

- **Re-uploads** (F-02): last month's outage re-sent an afternoon of files
  under **new file names**. In the diagnosis, a replay of 199 files added
  15,899 rows, all copies.
- **Repeats inside the normal feed** (F-02): at least 142 exact copies in
  20 minutes, with no outage at all.
- **A reused `event_id` with different content** (F-06): 152 rows.
- **A re-run of a batch after a crash** (Drill 1).
- **A fresh run of the feed simulator** repeats its own events (F-17).

Nana wants a plain yes or no, with a reason, **for raw events and for the
scoreboard's counts**.

## Decision

I make `raw_events.event_id` the primary key and insert with
`ON CONFLICT (event_id) DO NOTHING`, and I increase the scoreboard only by the
rows that insert actually stored (`RETURNING`), in the same transaction.

The details:

- Within a batch, the first copy in file order is kept (`DISTINCT ON`).
- A reused id with different content (F-06) is quarantined with its reason,
  not silently dropped (D-14).
- Bad rows are quarantined once, keyed by a fingerprint of the original line;
  a re-uploaded bad row counts as a duplicate (D-17).
- A batch re-run after a commit is a no-op, through `batch_log` (ADR-001).

**The plain answer for Nana: is a re-upload double-counted? No, in raw events
and in the scoreboard.** Every event carries its own id. The database refuses
to store an id twice, however late the copy arrives or whatever its file is
called. The scoreboard only counts what the database accepted as new, in the
same step, so it can't count a copy either.

## Alternatives considered

### Alternative A: Recognise copies by file name or file content

- **How it would work:** Keep a list of file names (or whole-file
  fingerprints) already loaded, and skip any file seen before.
- **Why it is attractive:** Simple, and cheap: one check per file, not per row.
- **Why rejected:** A re-upload has new names, so name checks miss all of it.
  Whole-file fingerprints would catch an identical re-upload but miss copies
  inside a file, a partial re-send, or a re-sent row in a different file.

### Alternative B: Spark de-duplication with a watermark, and Spark windowed counts

- **How it would work:** `dropDuplicatesWithinWatermark("event_id")` plus a
  1-minute window aggregation for the scoreboard, written to PostgreSQL in
  update mode, with the counts kept in Spark's state.
- **Why it is attractive:** The textbook Structured Streaming answer.
- **Why rejected:**
  - It remembers ids only as long as the watermark. A re-upload older than
    that (last month's was a whole afternoon) is no longer recognised as a
    copy; it is only kept out because the watermark drops it as "late", and
    the same rule would drop genuinely late events.
  - Raw events and the scoreboard would follow different rules, so they
    could legitimately disagree, and no reconciliation could prove the
    scoreboard exact.
  - The counts would live in the checkpoint: a change to the aggregation
    (Drill 2) can't reuse that state, and losing the checkpoint loses the
    counts.

## Consequences

- **What this buys:** The guarantee has no time limit. A re-upload from
  yesterday is as safe as one from a minute ago, and it covers re-uploads,
  repeats, crash re-runs and a restarted feed alike. The scoreboard is
  defined as a count of raw events, so it can be rebuilt with one query at
  any time. That is how Drill 2's history rebuild worked, with no checkpoint
  change (D-42).
- **What this costs:** An indexed key lookup per row and a small scoreboard
  upsert per batch: about 1 s per batch in total (`latency_report.md`).
  `raw_events` keeps every id forever, about 2.2 million rows a day at
  today's volume, which PostgreSQL handles routinely.
- **What it costs the client if I am wrong:** If the web team ever reused an
  id on purpose for a different event, the second event would go to
  quarantine rather than be counted. It is visible there and recoverable,
  never silently lost.
- **What would make me revisit this:** Ids stop being unique by design (the
  key would become `event_id` plus something else, agreed with the web team),
  or `raw_events` grows enough that the key lookup slows batches (partition it
  by day).

## What this survives

| Event | Result | Evidence |
|---|---|---|
| Re-upload of 50 files (3,904 rows) onto a live stream | **0 loaded, 0 quarantined, 3,904 duplicate** | `02_run1/batch_log_run1.csv`, batches 60–64 |
| Every file in run 1 | `loaded + quarantined + duplicate = rows landed`, all 150 files | `02_run1/ingest_files_run1.csv` |
| Scoreboard vs a fresh recount, minute by minute | **0 differences**, in every check run | `check_db` files in every evidence folder |
| Repeats inside the normal feed | 58 caught in 5 minutes | `02_run1/batch_log_run1.csv` |
| Job killed mid-batch (Drill 1) | The unfinished batch re-ran in full, nothing doubled | `10_drill1/` |
| Batch re-run after the commit | `already loaded, skipped`, nothing changed (tested before delivery) | D-16 |
| A new checkpoint re-reading all 260 files | 20,633 rows, **0 stored twice** | `11_new_checkpoint/` |
| The re-upload replayed through a queue | 7,983 rows, **0 loaded** | `09_kafka/`, ADR-005 |
| A change to how the scoreboard is aggregated | New scoreboard = recount, 0 differences | `08_drill2/`, D-42 |
