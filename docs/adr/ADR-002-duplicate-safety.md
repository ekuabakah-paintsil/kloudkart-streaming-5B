# ADR-002: Keeping Raw Events and Scoreboard Counts Duplicate-Safe

**Status:** Accepted
**Date:** 15 December 2026
**Decision owner:** Ekua Micah Abakah-Paintsil
**Related:** ADR-001 (write path), ADR-003 (late data), data_findings F-02, F-06, F-17;
decisions log D-14, D-15, D-17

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

## Options considered

### A. Recognise copies by file name or file content
- **Against:** A re-upload has new names, so name checks miss all of it.
  Comparing whole files would catch an identical re-upload but miss copies
  inside a file, a partial re-send, or a re-sent row in a different file.
  Rejected.

### B. Spark streaming de-duplication with a watermark, and Spark windowed counts for the scoreboard
`dropDuplicatesWithinWatermark("event_id")` plus a 1-minute window
aggregation, written to PostgreSQL in "update" mode.
- **For:** The textbook Structured Streaming answer. Spark keeps the counts
  in its state.
- **Against:**
  - **It remembers ids only for as long as the watermark.** A re-upload
    older than the watermark (last month's was a whole afternoon) is no
    longer recognised as a copy. It's only kept out of the scoreboard
    because the watermark drops it as "late", and the same rule would also
    drop genuinely late events.
  - **The scoreboard and raw events would follow different rules**, so they
    could legitimately disagree, and no reconciliation could prove the
    scoreboard exact.
  - **The counts live in the checkpoint.** Any change to how the scoreboard
    is aggregated (Drill 2) can't reuse that state, and losing the
    checkpoint loses the counts.
- **Verdict:** Bounded protection, and no exact proof. Rejected as the source of the counts.

### C. `event_id` as the database key; scoreboard incremented only by newly stored events, in the same transaction (**chosen**)
- **Raw events:** `raw_events.event_id` is the primary key. `load_batch()`
  inserts with `ON CONFLICT (event_id) DO NOTHING`. Within a batch it keeps
  the first copy in file order (`DISTINCT ON`).
- **Scoreboard:** the same insert returns, through `RETURNING`, only the rows
  it actually stored. The scoreboard is increased by exactly those rows,
  in the same transaction. A copy is never stored, so it never reaches the scoreboard.
- **Reused id with different content (F-06):** the second version is
  quarantined with its reason, not silently dropped (D-14).
- **Bad rows:** quarantined once, keyed by a fingerprint of the original
  line. A re-uploaded bad row counts as a duplicate (D-17).
- **Batch re-run after a crash:** `batch_log` makes it a no-op (ADR-001).

## Decision

**Option C.** The event's own id decides whether it is new, permanently, in
the database. The scoreboard is driven by the same decision, at the same moment.

## The plain answer for Nana

**Is a re-upload double-counted? No, in raw events and in the scoreboard.**
Every event carries its own id. The database refuses to store an id twice,
however late the copy arrives or whatever its file is called. The scoreboard
only counts what the database accepted as new, in the same step, so it can't
count a copy either.

## Proof (not a claim)

| Test | Result | Evidence |
|---|---|---|
| Re-upload of 50 files (3,904 rows) onto a live stream | **0 loaded, 0 quarantined, 3,904 duplicate** | `batch_log_run1.csv`, batches 60–64 |
| Every file in the run | `loaded + quarantined + duplicate = rows landed`, all 150 files | `ingest_files_run1.csv` |
| Scoreboard vs. a fresh count of raw events, minute by minute | **0 differences** after the re-upload | `check_db_run1.txt`, check 3 |
| Repeats inside the normal feed | 58 caught in 5 minutes | batches 0–59 |
| Batch re-run after our commit | `already loaded, skipped`, nothing changed | proven in Drill 1 (`drill1_*` evidence) |

The check that proves it is `tools/check_db.sql`. It can be run at any time,
by anyone, against the live database.

## Consequences

- **Good:** The guarantee has no time limit. A re-upload from yesterday is
  as safe as one from a minute ago, and it covers re-uploads, repeats,
  crash re-runs and a restarted feed alike.
- **Good:** The scoreboard can be rebuilt from raw events at any time with
  one query, because it is defined as a count of them. That is how Drill 2's
  history rebuild works.
- **Cost:** Every batch does an indexed key lookup per row and a small
  scoreboard upsert. Measured at about 1 s per batch in total (`latency_report.md`).
- **Cost:** `raw_events` keeps every id forever, so the key's index grows
  with history: about 2.2 million rows a day at today's volume (26 events/s, about 97% of them new and valid), which
  PostgreSQL handles routinely. The load test measures this at tripled volume.
- **Risk:** If the web team ever reused an id on purpose for a different
  event, the second event would go to quarantine rather than be counted.
  It's visible there, and recoverable.

## Revisit when

- Ids stop being unique by design. The key would then become `event_id` plus
  something else, decided with the web team.
- `raw_events` grows large enough that its key lookup slows the batch
  noticeably. Partitioning it by day would be the next step.
