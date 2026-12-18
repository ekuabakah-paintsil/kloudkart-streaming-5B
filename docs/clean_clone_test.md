# Clean-Clone Test

**Author:** Ekua Micah Abakah-Paintsil
**Date:** 18 Dec 2026, 14:05–14:31 UTC
**Tested commit:** `e82351b` on `main` (pushed; GitHub `ekuabakah-paintsil/kloudkart-streaming-5B`)
**Evidence:** `docs/evidence/12_clean_clone/` (`clone_check_db.txt`, `clone_profile.txt`,
`clone_pipeline_log.txt`, `clone_watcher_log.txt`)

## Question

Can someone with only this repo, its README and their own `.env` build and run
the pipeline from scratch, and get the same numbers as the committed evidence?

## Method

- **A fresh clone** into a new folder, `clean-clone-5B`. Docker Compose names
  volumes after the folder, so the clone had its **own** database volume
  (`clean-clone-5b_pgdata`) and its own landing and checkpoint folders. The real
  stack's containers were removed first (`docker compose down`, keeping its
  volumes), because the database container has a fixed name and the same ports.
- **`.env` from `.env.example` only**, with a new test password typed in. This
  proves no password is needed from anywhere else.
- **A fresh build:** `docker compose build --no-cache spark`. The Spark base image
  was reused; every jar was downloaded again and checked against its SHA-1, and
  psycopg was installed again. Built in 19.6 s.
- **README steps only:** tables created with the README's loop over `sql\*.sql`,
  then the job and watcher in automatic-restart mode
  (`docker compose --profile alerts --profile auto up -d`).
- **The same feed as run 1**, so the counts can be compared exactly: a 5-minute
  `cohort_1` feed, then one deliberate re-upload
  (`event_generator.py --replay .\landing --out .\landing`).
- **Nothing committed from the clone.** Its evidence was copied into the real
  repo, then the clone's own containers and volumes were removed with
  `docker compose down -v` inside the clone folder.
- **Machine:** Intel Core i7-10510U laptop (4 cores / 8 threads, 31.7 GB RAM),
  Spark container limited to 2 CPUs / 4 GB, as in every other run.

## Results

| Check | Committed run 1 (15 Dec) | Clean clone (18 Dec) | Same? |
|---|---|---|---|
| Files | 150 | 150 | ✔ |
| Rows landed | 11,800 | 11,800 | ✔ |
| Loaded / quarantined / duplicate | 7,624 / 214 / 3,962 | 7,624 / 214 / 3,962 | ✔ exact |
| `adds_up`, tables agree, staging empty | t, t, t | t, t, t | ✔ |
| Scoreboard vs a fresh recount | 0 differences | 0 differences | ✔ |
| Quarantine reasons (F-08, F-10, F-07, F-11, F-06, F-09) | 60, 46, 42, 23, 22, 21 | 60, 46, 42, 23, 22, 21 | ✔ exact |
| The re-upload | 3,904 rows, 0 loaded | 3,904 rows (86 + 1,049 + 880 + 998 + 891), 0 loaded | ✔ |
| Profiler total (independent count) | 11,800 | 11,800 | ✔ |
| Finance: purchases, units, value | 224, 309, GHS 594,337.68 | 224, 309, GHS 594,337.68 | ✔ exact |
| Landed-to-queryable: median / p95 / worst | 4.6 / 7.0 / 15.7 s | 3.9 / 6.2 / 8.7 s | Times differ, as expected; both under 30 s |
| Freshness watcher | fresh | fresh throughout; largest lag 6 s, no alert | ✔ |

**Only times, dates and the order of rows within batches differ**, exactly as
expected. The Finance figure is dated by the day of the run (15 Dec vs 18 Dec)
because the feed stamps events with the time it runs. Every count, every
quarantine reason and the purchase value match to the last unit, because the
cohort name seeds the whole feed (D-03).

## What the clone found

1. **A wrong command in `latency_report.md`.** Its "How to reproduce" re-upload
   line was `--cohort cohort_1 --out .\landing --replay`, which fails: `--replay`
   needs a folder name after it. Corrected to `--replay .\landing --out .\landing`,
   the form used in this test and in the README.
2. **Only one copy of the stack can run at a time.** The database container has
   a fixed name (`kloudkart_analytics`, set by the lab's compose file) and the
   stack uses fixed host ports. The first `up` failed with "port 4040 is
   already allocated": Lab 5A's Spark was still running on 4040–4041. The
   README now lists the ports and says to stop other stacks first.
3. **Line endings: no problem, now guarded.** Unlike Lab 5A, 5B has no shell
   scripts, and the build passed. A `.gitattributes` (added before the test)
   keeps `*.py`, `*.sql`, `*.yml`, `Dockerfile` and `.env.example` as LF on
   every checkout, and `*.ps1` as CRLF. The clone confirmed it:
   `spark/Dockerfile` and `jobs/stream_events.py` checked out `w/lf`,
   `tools/organize_evidence.ps1` `w/crlf`.

4. **Found afterwards, in the code review of this test: the setup loop printed
   an error for `05_scoreboard_v2.sql`.** Run on its own (as the README's loop
   runs each file), its `LOCK TABLE` statement had no transaction to live in,
   so psql stopped there with an error. On an empty database that changes
   nothing (the table was already created, and there is no history to
   rebuild), which is why every count above still matched, but the error was
   missed during the test. The rebuild is now one `DO` block, which is always
   its own transaction. A second defect of the same kind was found with it:
   running the setup loop a **second** time failed at `02_scoreboard.sql`,
   because `CREATE OR REPLACE VIEW` can't change the columns that 06 gave the
   view; 02 now drops and recreates it. Both fixes were tested on PostgreSQL 16:
   the loop now runs clean twice in a row, the Drill 2 command (`05` + `03`
   under `psql -1`) still runs as one transaction, and 06's undo works.

## Not covered

The load test, both drills, the alert demo and the Kafka stretch were not
repeated in the clone; their evidence is from the working folder. This test
covers the build, the setup, the normal pipeline, a re-upload and freshness.
