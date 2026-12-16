# Latency Report: Landed to Queryable

**Author:** Ekua Micah Abakah-Paintsil
**Lab:** DE05 Module 5B, Live Shopper Activity
**Run:** 15 Dec 2026, 13:11–13:17 UTC. A 5-minute `cohort_1` feed, then one `--replay`.
**Evidence:** `docs/evidence/ingest_files_run1.csv` (every file's times),
`batch_log_run1.csv` (every batch), `job_run1_log.txt` (the job's own log),
`check_db_run1.txt` (reconciliation and latency summary)

## Answer

**Yes, the 30-second target held for every file.** Across 150 files, the
slowest took **15.7 s** from landing to queryable. In steady running, the
slowest took **6.9 s** and half took under **4.2 s**. No file came within
14 seconds of the limit.

## Machine the numbers were measured on

| | |
|---|---|
| Laptop | Intel Core i7-10510U @ 1.80 GHz (4 cores / 8 threads), 31.7 GB RAM, Windows, Docker Desktop on WSL2 |
| Spark container | **2 CPUs, 4 GB** (compose defaults: `SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`), driver memory 2 GB, local mode |
| PostgreSQL | `postgres:16` container, no CPU limit set, `shared_buffers=256MB` |
| Landing and checkpoint folders | On the Windows disk, shared into the container (bind mounts; D-04) |
| Job settings | Trigger every 5 s (D-24), late limit 48 h (D-25) |

## What was measured

- **Landed:** the file's modification time, as the file system recorded it
  when the writer finished the file. Spark reads it from the file's metadata
  and stores it as `landed_at`.
- **Queryable:** the time inside `load_batch()` when the file's rows were
  written, just before the transaction commits (`queryable_at`, D-20). From
  that commit on, an analyst's query sees the rows.
- **Landed to queryable** = `queryable_at − landed_at`, per file, for every
  file in the run. It is not sampled.

## Results

| Phase | Files | Min | Median | 95% of files under | Max | Over 30 s |
|---|---:|---:|---:|---:|---:|---:|
| **Steady running** (batches 2–59) | 94 | 1.6 s | **4.2 s** | **6.4 s** | **6.9 s** | 0 |
| Re-upload burst (batches 60–64) | 50 | 2.1 s | 4.8 s | 7.0 s | 7.3 s | 0 |
| Cold start (batches 0–1) | 6 | 3.6 s | 11.2 s | 15.7 s | **15.7 s** | 0 |
| **All files** | **150** | 1.6 s | 4.6 s | 7.0 s | 15.7 s | **0** |

## Where the time goes

A file's landed-to-queryable time has two parts:

1. **Waiting for the next trigger: 0 to 5 s.** Spark looks for new files every
   5 seconds, so a file waits anywhere from no time at all to the full
   interval. That wait is the largest part of every figure.
2. **Processing the batch: about 1 s.** Steady batches took 0.7 to 2.1 s (median
   0.95 s) to clean, stage and load. That time barely depends on size: an
   average batch had 128 rows and 1.6 files, and the re-upload batches of
   729 to 1,049 rows took the same 0.9 to 1.2 s. Each batch costs roughly a fixed
   second of overhead (planning the query, opening connections), and the
   rows themselves are cheap.

So the worst case in steady running is about 5 + 2 = 7 s. The measured
maximum, 6.9 s, matches that.

## Cold start

When the job starts, the first batch took **10.9 s** and the second 2.7 s.
On its first batch Spark compiles the query, loads the database driver and
opens its first connections. The six files that landed during that time
waited for it, which is why the slowest file of the run (15.7 s) is
`events_000003`, the second file. Afterwards no batch took longer than 2.1 s.

**What this means for operations:** after any restart, including Drill 1,
expect the first file or two to take up to about 16 s. That is normal, and
still inside the 30 seconds. The runbook says so, so it isn't mistaken for a fault.

## The re-upload

The replay dropped **50 files (3,904 rows) in 20 seconds**: one every 0.4 s
instead of one every 3 s, about 7 times the normal arrival rate. Spark
grouped them into 5 batches of 4 to 13 files each. Every file was queryable
within 7.3 s, and every one of the 3,904 rows came out as a duplicate:
**0 loaded, 0 quarantined** (`batch_log_run1.csv`, batches 60–64).

## Context for the figures

- **The normal feed delivered 26.2 events per second:** 100 files and
  7,896 rows in 5 minutes. The diagnosis's 20-minute run measured 26.3. This
  rate is the starting point for the load test.
- **Reconciliation for the same run:** 11,800 rows landed = 7,624 loaded +
  214 quarantined + 3,962 duplicates. The duplicates were 3,904 from the
  re-upload and 58 repeated inside the normal feed. The scoreboard matched a
  fresh recount of raw events with 0 differences (`check_db_run1.txt`).

## Decisions this settles

- **D-04 (where the landing folder lives):** It stays on the Windows disk. Even
  with Docker's slower Windows file sharing, steady files were queryable in
  under 7 s. The load test checks whether that still holds as the folder grows.
- **D-24 (5-second trigger):** Confirmed. A shorter trigger would cut the
  waiting part but run a batch's ~1 s fixed cost more often. A longer one
  would eat into the margin for no gain at this volume.

## What this run could not verify

- **Two clocks.** `landed_at` comes from the Windows file system and
  `queryable_at` from the database container. Docker Desktop keeps the WSL2
  clock in step with Windows, and no file shows a negative or implausibly
  small time (the minimum is 1.6 s), but the offset between the two clocks
  was not measured. A skew of under a second would not change the answer.
- **One short run.** This is 5 minutes at normal volume. Tripled volume, a
  flash sale and the breaking point are measured in the load test, and
  reported in the "Is Spark justified?" ADR.
- **Folder growth.** Spark lists the whole landing folder at each trigger.
  With 150 files that cost nothing visible. A full day is about 29,000 files,
  so the load test watches for it.
