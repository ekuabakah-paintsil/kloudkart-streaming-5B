# Post-mortem: Drill 1, the Job Killed Mid-Batch (16 Dec 2026)

**Author:** Ekua Micah Abakah-Paintsil
**Lab:** DE05 Module 5B
**Format:** blameless. It describes what the system allowed to happen, not who did what wrong.
**All times:** UTC, from the job's log and `docs/evidence/10_drill1/drill1_state.txt`.
**Machine:** Intel Core i7-10510U laptop (4 cores / 8 threads, 31.7 GB RAM); Spark
container limited to 2 CPUs / 4 GB.

This post-mortem covers **Drill 1** in full (part 1). Part 2 is a real incident
from the same day, a damaged checkpoint, with its own actions. Part 3 records
Drill 2 and the forced new checkpoint. Both drills were run by me while a feed
was running; the timing could not be a surprise, and the Drill 2 change was
chosen by me (D-42).

# Part 1: Drill 1

## Summary

While a feed was running (cohort `drill1`), the streaming job was killed with
SIGKILL at 10:50:08, **in the middle of writing batch 118**. It was restarted by
hand with runbook section 6 and was loading again 78 s later. The interrupted
batch re-ran in full, the backlog cleared within 20 s, and a reconciliation
against the feed showed **nothing lost and nothing counted twice**, in raw
events and in both scoreboards.

## Timeline

| Time | What happened |
|---|---|
| 10:50:05 | Crash requested: `simulate_crash.py --during-write` waits until a batch is writing to staging. |
| **10:50:08** | **Job killed** while batch 118 was being written. |
| 10:50:08 | **Detected at once**: the job's terminal printed a Spark error and returned to the prompt (seen on screen; the terminal output wasn't saved). |
| after 10:50:08 | State recorded (runbook 6, step 2): checkpoint *started* 118, *finished* 117; last batch in the database 117; **204 rows of batch 118 left in staging**, uncommitted. |
| before 10:51:26 | Restarted by hand with the runbook's start command (the start itself isn't timestamped in the log; its first batch is). |
| **10:51:26** | **Batch 118 re-ran in full:** 204 rows = 193 loaded + 7 quarantined + 4 duplicate (6.3 s, cold start). |
| 10:51:38 | Batch 119 caught up 2,279 rows that had landed while the job was down. |
| 10:51:46 | Batch 120: 228 rows, back to normal size. **Fully caught up.** |
| after the feed | Reconciliation (`drill1_check_db.txt`, `drill1_profile.txt`). |

## What was in flight, and what happened to it

Batch 118 had been **started** (its entry was in the checkpoint's `offsets`
folder) but not **finished** (no entry in `commits`), and its 204 rows were in
`stage_events`, not yet moved by `load_batch()`. Nothing from it had reached
`raw_events`, the scoreboards or `batch_log`, because those are written in one
transaction that never began (ADR-001). On restart, Spark re-ran batch 118 with
the same files; the job first deleted the 204 leftover staging rows, then
loaded the batch from scratch.

## Detection

**0 s, but only because a person was watching the job's terminal.** The
freshness watcher was **not running** during the drill: the drill used the
job run by hand, and the watcher had been stopped with the automatic services.
Had nobody been watching, nothing would have told anyone. With the watcher
running, the same stop is emailed within about 35–40 s (Part 2, and
`freshness_alert.md`).

## Impact on Nana's numbers

| | |
|---|---|
| **How long the numbers were stale** | 78 s with no loading (10:50:08–10:51:26), and about 98 s until fully caught up (10:51:46). |
| **Worst file** | 94.9 s from landing to queryable: the files that landed during the outage. |
| **Correctness** | **Exact.** 430 files, 34,610 rows = 25,732 loaded + 700 quarantined + 8,178 duplicate; `adds_up` true; tables agree; staging empty; scoreboard equals a recount. The profiler's independent count of the landing folder (20,633 rows) equals what the forced new checkpoint re-read (Part 3), and `raw_events` held 25,732 events before and after that re-read. |

## Contributing factors

- **The job was running by hand, in a terminal.** In that mode nothing restarts
  it; it waits for a person to notice and act (here a little over a minute).
- **The watcher wasn't running alongside it.** Detection depended on someone
  looking at the screen.
- **Every start pays a warm-up.** The re-run batch took 6.3 s instead of about
  1 s while Spark compiled the query.

## What went well

- The runbook's step 2 told exactly what was in flight (offsets vs commits,
  plus staging), before anything was restarted.
- All-or-nothing batches meant there was nothing to clean up by hand: the
  interrupted batch had committed nothing, and its staging rows were cleared
  automatically on the retry.
- Reconciliation proved the result with two independent counts, not one.
- The same kill in automatic-restart mode recovered by itself in 22 s
  (`improvement.md`, test 8).

## Actions

| # | Action | Owner | Status |
|---|---|---|---|
| D1-1 | **Always run the freshness watcher, also when the job is run by hand.** Runbook section 2 now says so. | Ekua | Done |
| D1-2 | **Use automatic-restart mode for normal running** (A-4 below), so a crash recovers in about 20 s with no person. | Ekua | Done (proven, test 8) |
| D1-3 | **Keep the runbook followable cold.** It is written for a teammate who has never seen the code, and it was followed step by step for both drills, the damaged checkpoint and a fresh clone (sections 2, 6, 7.2, 8.1, 10). Re-check it after any change to the job. | Ekua | Done; ongoing |

# Part 2: The damaged-checkpoint incident (16 Dec 2026)

**Status:** Resolved. All four actions done. A-1 proven on 16 Dec (`lock_test.txt`).

### Summary

During the first attempt at the automatic-restart test, the job was killed
on purpose at 08:59:11 and was expected to come back by itself. It didn't.
Every automatic restart failed at once with a checkpoint error, 14 times in
a row, because the checkpoint had been damaged before the test began. The
freshness alert fired 35 seconds after the crash. No data was lost, wrong or
counted twice. The environment was rebuilt and the same test then passed
(`improvement.md`).

### Impact

| | |
|---|---|
| **Where** | Test environment on the laptop. No customer saw it. |
| **What a real one would have meant** | The scoreboard frozen from 08:59:11 until a person acted: about 6 minutes here, and as long as it took someone to read the email in real life. Automatic restart could not help. |
| **Files delayed** | 54 of 80 files were waiting to load when the attempt was stopped (watcher, 09:02:09). |
| **Data correctness** | Intact. `check_db` after the attempt: the 26 files loaded added up (`adds_up` true), and the scoreboard matched a recount exactly. The 54 waiting files were all loaded in the re-run. |
| **Detection** | Automatic: alert email at 08:59:46, **35 s** after the crash, while lag was 40 s with 14 files waiting. |

### Timeline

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

### Cause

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

### Actions

| # | Action | Owner | Status |
|---|---|---|---|
| A-1 | **A second copy of the job refuses to start.** `stream_events.py` takes a database lock for its stream at start-up and exits with a clear message if another copy holds it (D-41). | Ekua | Done and proven: with the job running, a second copy stopped at once with `another job is already running stream events_v1`; the reset check said `f` while the job ran and `t` once it stopped (`lock_test.txt`). |
| A-2 | **The reset stops every job first, and proves it.** New step 0: stop both services, restart the Spark container, and confirm with the lock that no job holds the stream (`free_to_reset = t`) before deleting anything. | Ekua | Done (runbook section 10) |
| A-3 | **A recovery procedure for a damaged checkpoint.** Start the job on a new stream name (`events_v2`); the re-read is duplicate-safe (ADR-002). | Ekua | Done (runbook section 8.1) |
| A-4 | **Run the job one way only.** Use automatic-restart mode for normal running; start a job with `docker compose exec` only for tests and drills, and always check http://localhost:4040 afterwards. | Ekua | Done (runbook section 13) |

### Lessons

- **A safe system can still be stopped.** Everything the data needs (no
  loss, no double counting) held. What failed was the job's ability to
  start, and that is exactly the case automatic restart can't cover. The
  alert is still needed alongside it.
- **"Stop it first" must be checked, not assumed.** A step that relies on
  a keypress having worked is not a step.
- **An odd number early is a warning.** Duplicates in the first batch after
  a reset should never happen. It is worth a glance at the first few batch
  lines after any restart.

# Part 3: Drill 2 and the forced new checkpoint

## The forced new checkpoint (runbook 8.1)

The job was started as `events_v2` with an empty checkpoint. It re-read all 260 files in one batch, 20,633 rows:
0 loaded, 0 quarantined, all duplicate. `raw_events` held 25,732 events
before and after, so nothing was added twice. This is the recovery for a
damaged checkpoint, and it is now proven safe.

## Drill 2: a change to the scoreboard (16 Dec 2026)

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
Evidence: `docs/evidence/08_drill2/`.

**What happens to the old checkpoint, and when a new one is needed.** This
change didn't touch Spark's state, so the checkpoint was kept. A change that
does alter the Spark query (for example a different source or grouping inside
Spark) would be shipped the way the forced new checkpoint above was: the job
started under a new stream name with an empty checkpoint, the old folder kept
as the way back, and the re-read proven duplicate-safe (runbook 7.2 and 8.1).
