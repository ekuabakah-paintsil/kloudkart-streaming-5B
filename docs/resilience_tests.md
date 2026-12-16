# Resilience Tests: Does It Survive a Hiccuping Feed?

**Author:** Ekua Micah Abakah-Paintsil
**Lab:** DE05 Module 5B
**Machine (all tests):** Intel Core i7-10510U @ 1.80 GHz (4 cores / 8 threads),
31.7 GB RAM, Windows + Docker Desktop (WSL2); Spark container 2 CPUs / 4 GB.

Nana asked for a system that **"survives a hiccuping feed (files out of order
or re-sent) without her calling anyone"**, and for **"proof from a real run, not
an assurance it should work"**. Each row below was run on the live pipeline,
and each has its evidence file in `docs/evidence/`.

**How every test is judged.** After each test, three things must hold
(`tools/check_db.sql`):
1. **Every row accounted for:** rows landed = loaded + quarantined + duplicate,
   matching the independent profiler's count of the files.
2. **The tables agree** with the per-file record, and staging is empty.
3. **The scoreboard equals a fresh recount** of raw events, minute by minute
   (0 differing rows).

## Results

| # | Hiccup | What was done | Result | Evidence |
|---|---|---|---|---|
| 1 | **Files re-sent** (last month's outage) | `--replay` re-uploaded 50 files (3,904 rows) under new names, onto the live stream | **0 loaded, 0 quarantined, 3,904 duplicate.** Scoreboard exact. | `batch_log_run1.csv` (batches 60–64), `check_db_run1.txt` |
| 2 | **Files out of order** | 40 files (3,219 rows) delivered scrambled: odd numbers first, then the held-back even ones newest-first. The oldest files arrived last. | All 3,219 rows accounted for (3,108 loaded, 89 quarantined, 22 duplicate). Profiler 3,219 = database 3,219. Scoreboard exact. Slowest file 11.3 s. | `out_of_order_arrival.txt`, `out_of_order_check_db.txt`, `out_of_order_profile.txt` |
| 3 | **Events arriving late** | Natural in the feed: up to 30 h late | All stored, each counted in the minute and day it happened. 0 rejected by the 48 h limit. | `lateness_run1.txt`, ADR-003 |
| 4 | **File read while still being written** (F-16) | Half a file delivered, read by the job, then finished | The check found it, the repair loaded the 21 missing rows, and the 19 already handled came back as duplicates. 40 of 40 events handled once. | `partial_file_test.txt` |
| 5 | **The whole feed re-sent with new times** (F-17) | The simulator restarted into a folder it had already filled | 0 events counted twice. 7,675 repeats quarantined as F-06; only the 1,545 genuinely new events loaded. Scoreboard exact. | `check_db_alert_demo.txt` |
| 6 | **The job stops** | Job stopped for about 2.5 min while files kept landing | Alert fired 38 s after the oldest file landed, and cleared after catch-up. 2 emails. Nothing lost. | `alert_demo_log.txt`, `mailpit_messages.json`, `freshness_incidents.csv` |
| 7 | **Two copies of the job at once** | Happened by accident twice (a leftover background job) | 15 Dec: Spark refused the second copy part-way through ("Multiple streaming jobs detected"). 16 Dec: the leftover damaged the checkpoint during a reset (post-mortem). Nothing was double-counted either time. **Now prevented:** a second copy refuses to start (D-41). | `partial_file_test.txt` (interruption note), `incident_two_jobs_checkpoint.txt`, `lock_test.txt` |
| 8 | **Job killed in the middle of running** | `simulate_crash.py` killed the running job at 09:09:11, in automatic-restart mode | Docker restarted it once, 22 s later. Batch 16 caught up 727 rows. 80 files, 6,349 rows = 6,133 loaded + 177 quarantined + 39 duplicate; `adds_up` t; scoreboard exact; slowest file 25.8 s. Nobody touched it. | `improvement_check_db.txt`, `improvement_pipeline_log.txt`, `improvement_watcher_log.txt` |
| 9 | **Checkpoint damaged** | Happened by accident (first attempt at test 8) | Automatic restart can't fix it: 14 failed restarts. The alert fired 35 s after the crash. Data stayed correct (`adds_up` t on the 26 files loaded). Fix: new checkpoint (runbook 8.1). | `incident_two_jobs_checkpoint.txt`, `postmortem.md` |
| 10 | **A change to the scoreboard while the feed runs** (Drill 2) | 5-minute windows by category and city, shipped mid-feed (runbook 7.2) | Checkpoint kept (batch 72 → 73). New scoreboard = recount (0 differences); old and new totals match. 200 files, 15,903 rows add up and equal the profiler. Planned 50 s stop: slowest file 57.8 s. | `drill2_steps.txt`, `drill2_check_v2.txt`, `drill2_check_db.txt`, `drill2_profile.txt`, `drill2_pipeline_log.txt` |
| 11 | **Re-upload through a queue** (stretch) | Same job reading a Kafka topic; files replayed onto it | 7,983 re-sent rows: 0 loaded, all duplicate. 12,991 messages read = topic total. Restart read only new messages. Everything adds up, both scoreboards exact. | `09_kafka/`, ADR-005 |
| 12 | **Drill 1: job killed mid-batch, restarted by hand** | `simulate_crash.py --during-write` at 10:50:08 while batch 118 was being written; runbook section 6 followed | Started 118, finished 117, 204 uncommitted rows in staging. The restart re-ran batch 118 in full (204 rows: 193 loaded, 7 quarantined, 4 duplicate) and caught up. 34,610 rows add up, scoreboard exact. Slowest file 94.9 s (waited out the 78 s outage). | `10_drill1/` |
| 13 | **Forced new checkpoint** (runbook 8.1) | Same job started as `events_v2` with an empty checkpoint | Re-read all 260 files: **20,633 rows, 0 loaded, 0 quarantined, 20,633 duplicate**, equal to the profiler's TOTAL (20,633). 13.9 s. All checks pass. | `11_new_checkpoint/` |

## What "without her calling anyone" means today

| Hiccup | Handled automatically? |
|---|---|
| Re-sent files, out-of-order files, late events, a restarted feed, bad rows | **Yes.** No one needs to do anything. |
| The job stops or crashes | **Yes**, in automatic-restart mode: it restarts by itself (test 8, 22 s). The alert fires only if it can't. |
| A damaged checkpoint | **Detected automatically** (the alert); the fix needs a person (runbook 8.1). |
| A second copy of the job | **Yes:** it refuses to start (D-41). |
| A file read half-written | **Detected by the daily check** (`check_files.py`), repaired with one command. |

## Not yet tested here

- **Volume:** a flash sale and tripled growth. That's the load test, reported
  in the "Is Spark justified?" ADR.
- Nothing outstanding: Drill 1 and the forced new checkpoint are rows 12 and 13.
