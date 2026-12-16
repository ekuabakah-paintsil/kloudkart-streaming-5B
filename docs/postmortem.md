# Post-mortem: Damaged Checkpoint After a Reset (16 Dec 2026)

**Author:** Ekua Micah Abakah-Paintsil
**Lab:** DE05 Module 5B
**Status:** Resolved. All four actions done. A-1 proven on 16 Dec (`lock_test.txt`).
**Format:** blameless. The aim is to fix the process, not to find someone at fault.
**All times:** UTC, from the job and watcher logs.

## Summary

During the first attempt at the automatic-restart test, the job was killed
on purpose at 08:59:11 and was expected to come back by itself. It didn't.
Every automatic restart failed at once with a checkpoint error, 14 times in
a row, because the checkpoint had been damaged before the test began. The
freshness alert fired 35 seconds after the crash. No data was lost, wrong or
counted twice. The environment was rebuilt and the same test then passed
(`improvement.md`).

## Impact

| | |
|---|---|
| **Where** | Test environment on the laptop. No customer saw it. |
| **What a real one would have meant** | The scoreboard frozen from 08:59:11 until a person acted: about 6 minutes here, and as long as it took someone to read the email in real life. Automatic restart could not help. |
| **Files delayed** | 54 of 80 files were waiting to load when the attempt was stopped (watcher, 09:02:09). |
| **Data correctness** | Intact. `check_db` after the attempt: the 26 files loaded added up (`adds_up` true), and the scoreboard matched a recount exactly. The 54 waiting files were all loaded in the re-run. |
| **Detection** | Automatic: alert email at 08:59:46, **35 s** after the crash, while lag was 40 s with 14 files waiting. |

## Timeline

| Time | What happened |
|---|---|
| Earlier, during the load test | The job was started with `docker compose exec spark spark-submit …`. Stopping it with Ctrl+C in Windows did **not** stop the program inside the container (a known Windows behaviour, already seen on 15 Dec). It kept running, unseen. |
| Before 08:57 | The test environment was reset (runbook section 10, old version): landing folder emptied, the `events_v1` checkpoint folder deleted, tables emptied. The reset said "stop the job first (Ctrl+C)", which was done, but the leftover job was still running. |
| 08:57:05 | Automatic-restart mode started. Watcher: fresh. |
| 08:58:01 | The `pipeline` job's first batch: 106 rows, **all duplicates**. In a just-emptied database that should be impossible. It was the first sign that a second job was loading the same files. (Not noticed at the time.) |
| 08:58–08:59 | Batches 0–14 ran normally, with occasional duplicates. |
| **08:59:11** | `simulate_crash.py` killed the job, as planned. |
| 08:59:24 | First automatic restart. It failed at once: `checkpoints/events_v1/sources/0/299.compact doesn't exist (latestId: 308)`. |
| **08:59:46** | **Alert email sent:** 40 s behind, 14 files waiting. Incident opened. |
| 08:59–09:04 | The same failure on every restart, about every 12 s. Docker counted 14 restarts. Lag rose to 182 s with 54 files waiting (09:02:09). |
| ~09:04 | Logs and `check_db` collected; automatic services stopped. |
| 09:05 | Fix: `docker compose restart spark` (this stopped the leftover job), then a full reset. |
| 09:07–09:12 | Test re-run: **passed** (crash at 09:09:11, back at 09:09:33, all 80 files correct). |

## Cause

**Two jobs were running on one checkpoint, and the checkpoint was deleted
while one of them was still writing to it.**

How the evidence fits:

1. The leftover job had already run hundreds of batches in the load test, so
   its own count was past batch 300.
2. The reset deleted the checkpoint folder from under it. The leftover job
   didn't know, and carried on, writing its next entries (batch 308) into
   the now-empty folder.
3. Spark writes a summary file every 10 batches (`.compact`) and, on start-up,
   expects the summary before its latest entry to be there. The latest
   entry was 308, so it looked for 299's summary. That file had been
   deleted with the old folder and never written again.
4. The `pipeline` job had started cleanly, so it ran until it was killed.
   Every restart then read the damaged folder and failed in the same way.
5. The 106 duplicates in the very first batch were the leftover job loading
   the same files a moment earlier.

**Why it could happen (contributing causes):**

- **Nothing stopped a second copy of the job from running.** Spark only
  notices two copies part-way through, after both have touched the
  checkpoint.
- **The reset procedure assumed Ctrl+C had worked.** It had no step to
  prove that no job was still running before deleting the checkpoint.
- **On Windows, Ctrl+C on `docker compose exec` doesn't always stop the
  program inside.** This was found on 15 Dec and added to the runbook as a
  symptom, but not to the reset.

**What went right:**

- The alert worked exactly as designed, in 35 s.
- Duplicate safety held even with two jobs loading the same files: nothing
  was counted twice.
- Automatic restart behaved correctly. It kept trying and didn't hide the
  failure; the alert told a person.

## Actions

| # | Action | Owner | Status |
|---|---|---|---|
| A-1 | **A second copy of the job refuses to start.** `stream_events.py` takes a database lock for its stream at start-up and exits with a clear message if another copy holds it (D-41). | Ekua | Done and proven: with the job running, a second copy stopped at once with `another job is already running stream events_v1`; the reset check said `f` while the job ran and `t` once it stopped (`lock_test.txt`). |
| A-2 | **The reset stops every job first, and proves it.** New step 0: stop both services, restart the Spark container, and confirm with the lock that no job holds the stream (`free_to_reset = t`) before deleting anything. | Ekua | Done (runbook section 10) |
| A-3 | **A recovery procedure for a damaged checkpoint.** Start the job on a new stream name (`events_v2`); the re-read is duplicate-safe (ADR-002). | Ekua | Done (runbook section 8.1) |
| A-4 | **Run the job one way only.** Use automatic-restart mode for normal running; start a job with `docker compose exec` only for tests and drills, and always check http://localhost:4040 afterwards. | Ekua | Done (runbook section 13) |

## Lessons

- **A safe system can still be stopped.** Everything the data needs (no
  loss, no double counting) held. What failed was the job's ability to
  start, and that is exactly the case automatic restart can't cover. The
  alert is still needed alongside it.
- **"Stop it first" must be checked, not assumed.** A step that relies on
  a keypress having worked is not a step.
- **An odd number early is a warning.** Duplicates in the first batch after
  a reset should never happen. It is worth a glance at the first few batch
  lines after any restart.

## Instructor drills

**Drill 1 (kill the job mid-batch), 16 Dec 2026, recovered by hand (runbook 6):**

| Time | What happened |
|---|---|
| 10:50:05 | Crash requested while a feed was running (cohort `drill1`). |
| 10:50:08 | Job killed (SIGKILL) **while batch 118 was being written**. Detected at once: the job's terminal showed the error. |
| after | State recorded: started 118, finished 117, last batch in the database 117, **204 rows left in staging**, so batch 118 was in flight and nothing from it was committed. |
| 10:51:26 | Restarted by hand. Batch 118 re-ran in full: 204 rows = 193 loaded + 7 quarantined + 4 duplicate. Batches 119–120 caught up 2,507 rows that landed meanwhile. |

Proof nothing was lost or doubled (`drill1_check_db.txt`): 430 files,
34,610 rows = 25,732 loaded + 700 quarantined + 8,178 duplicate, `adds_up`
true, tables agree, staging empty, scoreboard equals a recount. **Impact:**
files that landed during the 78 s outage waited; the slowest took 94.9 s to
become queryable (by hand; automatic restart cut this to 22 s in test 8). The new-checkpoint run below re-read every file (20,633
rows) and found every one already stored, matching the profiler's TOTAL of
20,633. The same kill in automatic-restart mode (test 8, `improvement.md`)
recovered with no person involved, 22 s later.

**Forced new checkpoint (runbook 8.1):** the job was started as `events_v2`
with an empty checkpoint. It re-read all 260 files in one batch, 20,633 rows:
0 loaded, 0 quarantined, all duplicate. `raw_events` held 25,732 events
before and after, so nothing was added twice. This is the recovery for a
damaged checkpoint, and it is now proven safe.

**Drill 2 (a change to the scoreboard), 16 Dec 2026:**

| Time | What happened |
|---|---|
| 09:41:11 | Change requested: 5-minute windows by category and city. Feed running. |
| 09:41:33 | Job and watcher stopped on purpose (files keep landing). |
| 09:41:41 | One transaction: new table, 367 rows of history rebuilt, `load_batch()` updated. |
| 09:41:52 | Job started with the **same** checkpoint. |
| 09:42:23 | Batch 73 (the old count carried on from 72) loaded 1,346 waiting rows in 5.9 s. |

Result: the new scoreboard equals a recount (0 differences), old and new
totals match, every row adds up (200 files, 15,903 rows, equal to the
profiler). No checkpoint was deleted, because the scoreboard isn't Spark
state (D-42). The only cost was the planned 50 s stop (slowest file 57.8 s).
Evidence: `drill2_*` files.
