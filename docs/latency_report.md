# Landed-to-Queryable Latency Report

**Author:** Ekua Micah Abakah-Paintsil
**Main run:** 15 Dec 2026, 13:11–13:17 UTC. A 5-minute `cohort_1` feed, then one `--replay`.
**Evidence:** `docs/evidence/02_run1/` (`ingest_files_run1.csv` every file's times,
`batch_log_run1.csv` every batch, `job_run1_log.txt` the job's log,
`check_db_run1.txt` reconciliation and latency summary)

## Target

Every file's rows queryable in PostgreSQL **within 30 seconds** of the file
landing, shown on a real run.

**Answer: met.** In run 1 all 150 files made it, the slowest in **15.7 s**;
in steady running half took under **4.2 s** and the slowest **6.9 s**. In every
later normal run the target also held. Only deliberate stops and crashes
pushed a few files over (see Results).

## Method

- **Hardware / container spec**

  | | |
  |---|---|
  | Laptop | Intel Core i7-10510U @ 1.80 GHz (4 cores / 8 threads), 31.7 GB RAM, Windows, Docker Desktop on WSL2 |
  | Spark container | **2 CPUs, 4 GB** (compose defaults: `SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`), driver memory 2 GB, local mode |
  | PostgreSQL | `postgres:16` container, no CPU limit set, `shared_buffers=256MB` |
  | Landing and checkpoint folders | On the Windows disk, shared into the container (bind mounts; D-04) |
  | Job settings | Trigger every 5 s (D-24), late limit 48 h (D-25) |

- **What was timed, from which event to which event**
  - **Landed:** the file's modification time, recorded by the file system when
    the writer finished the file. Spark reads it from the file's metadata and
    stores it as `landed_at`.
  - **Queryable:** the time inside `load_batch()` when the file's rows were
    written, just before the transaction commits (`queryable_at`, D-20). From
    that commit on, an analyst's query sees the rows.
  - **Landed to queryable** = `queryable_at − landed_at`, per file, for every
    file. Nothing is sampled. A file re-read later by another stream counts
    once, at its first load.
- **Runs, warm or cold, and which figure is reported**
  - Run 1 is split into **cold start** (batches 0–1, while Spark compiles the
    query and opens its first connections), **steady running** (batches
    2–59) and the **re-upload burst** (batches 60–64). The steady, warm figure
    is the headline; the cold start is reported separately, not hidden.
  - Median, 95th percentile and worst are per file. The worst file is always
    reported, because the target is about every file, not the average.
  - Later runs (restart tests and drills) are reported as recorded by
    `check_db.sql` at the end of each run, over all files loaded since the
    last reset.
- **How to reproduce**
  ```powershell
  docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py   # terminal 1
  python event_generator.py --cohort cohort_1 --out .\landing --minutes 5       # terminal 2
  python event_generator.py --replay .\landing --out .\landing                  # then the re-upload
  Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
  ```
  Check 5 of `check_db.sql` prints files, median, 95th percentile and worst.
  Reset first (runbook section 10) so the run starts clean.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Run 1, steady running (94 files) | 1 | **4.2 s** | 6.4 s | 6.9 s | **Yes** |
| Run 1, re-upload burst: 50 files (3,904 rows) in 20 s | 1 | 4.8 s | 7.0 s | 7.3 s | **Yes** |
| Run 1, cold start (6 files) | 1 | 11.2 s | 15.7 s | 15.7 s | **Yes** |
| **Run 1, all files (150)** | 1 | **4.6 s** | 7.0 s | **15.7 s** | **Yes, 0 files over 30 s** |
| Job killed, restarted itself (80 files, `06_improvement`) | 1 | 4.1 s | 16.9 s | 25.8 s | **Yes** |
| Planned 50 s stop to ship Drill 2 (200 files, `08_drill2`) | 1 | 4.8 s | 27.9 s | 57.8 s | No, for the files that landed during the planned stop only |
| Drill 1, job killed, restarted by hand (430 files, `10_drill1`) | 1 | 4.9 s | 47.9 s | 94.9 s | No, for the files that landed during the 78 s outage only |
| Load test at 1,000 events/s, 6× the flash-sale peak (ADR-004, setup B) | 1 | 19.3 s | 28.8 s | 32.3 s | At the edge: 95% within 30 s. At 1,500 events/s it broke (p95 54.0 s) |

**Where the time goes in steady running:**
1. **Waiting for the next trigger: 0 to 5 s.** Spark looks for new files every
   5 seconds, so a file waits from no time to the full interval. That wait is
   the largest part of every figure.
2. **Processing the batch: about 1 s.** Steady batches took 0.7 to 2.1 s
   (median 0.95 s). That barely depends on size: an average batch had 128
   rows and 1.6 files, and the re-upload batches of 729 to 1,049 rows took the
   same 0.9 to 1.2 s. Each batch costs about a fixed second (planning the
   query, opening connections); the rows themselves are cheap.

So the worst steady case is about 5 + 2 = 7 s, and the measured maximum,
6.9 s, matches.

**Context:** the normal feed delivered **26.2 events per second** (100 files,
7,896 rows in 5 minutes; the diagnosis's 20-minute run measured 26.3). Run 1
reconciled: 11,800 rows landed = 7,624 loaded + 214 quarantined + 3,962
duplicates (3,904 from the re-upload, 58 repeated inside the feed), and the
scoreboard matched a fresh recount with 0 differences.

## Before / after

| Query / stage | Before | After | Change |
|---|---|---|---|
| Shopper activity reaching Nana | Next morning's report (hours) | Median 4.2 s, worst 15.7 s (run 1) | From hours to seconds |
| A job crash, recovered by hand (Drill 1) | Worst file 94.9 s (78 s outage) | — | — |
| A job crash, with the improvement (restarts itself) | — | Back in 22 s; worst file 25.8 s | Inside 30 s with no person involved |
| Folder on the Windows disk vs inside WSL2 (D-04) | Not needed: steady files under 7 s on the Windows disk | Kept on the Windows disk | No change made |

## Caveats

- **Cold start.** After any restart, the first file or two can take up to
  about 16 s while Spark compiles the query and opens connections. That is
  normal and inside 30 s; the runbook says so, so it isn't mistaken for a fault.
- **Two clocks.** `landed_at` comes from the Windows file system and
  `queryable_at` from the database container. Docker Desktop keeps the WSL2
  clock in step with Windows, and no file shows a negative or implausibly
  small time (the minimum is 1.6 s), but the offset between the two clocks
  was not measured. A skew under a second would not change the answer.
- **Short main run.** Run 1 is 5 minutes at normal volume. Tripled volume, a
  flash sale and the breaking point are measured in the load test (ADR-004).
- **Power setting.** The same laptop in Windows' Balanced power mode managed
  only about a third of the load (ADR-004, setup A). Latency at normal
  volume was unaffected, but sleep or power saving must be off in production.
- **Folder growth.** Spark lists the whole landing folder at each trigger.
  With 150 files that cost nothing visible; a full day is about 29,000 files.
  Moving old files out of the landing folder daily is not built yet, and would
  be needed before the folder grows that large (ADR-004, "Limits of this test").
- **Decisions this settles:** D-04 (the landing folder stays on the Windows
  disk) and D-24 (a 5-second trigger: shorter would run the ~1 s fixed cost
  more often, longer would eat the margin for no gain).
