# Lab 05B: Live Shopper Activity at Kloud Kart

**Author:** Ekua Micah Abakah-Paintsil

**Module:** DE05 Big Data and Processing Foundations, part B. Part A, two years of history on the same engine, is [kloudkart-history-5A](https://github.com/ekuabakah-paintsil/kloudkart-history-5A).

**Client:** Nana Adjei, Head of Operations, Kloud Kart.

**The question:** can Nana see what shoppers are doing within 30 seconds, with
numbers she can trust and a system that copes without her calling anyone, and
does that need Spark at all?

**Start here:** [`docs/client_memo.md`](docs/client_memo.md) (one page, for Nana),
then [`docs/runbook.md`](docs/runbook.md) (how to run and recover it).

**Contents:** [What is where](#what-is-where) · [Results in brief](#results-in-brief) ·
[Querying the live scoreboard](#querying-the-live-scoreboard) ·
[Versions and dependencies](#versions-and-dependencies) ·
[Rules this work keeps](#rules-this-work-keeps) · [Run order](#run-order) ·
[Use of AI](#use-of-ai)

## What is where

```
README.md                      this file
docker-compose.yml, spark/Dockerfile, .env.example, event_generator.py
                               the lab bundle, unchanged
docker-compose.override.yml    the improvement: job and watcher as self-restarting services (profile auto)
.gitignore                     keeps .env, landing data and checkpoints out of git

docs/data_findings.md          Deliverable 1: the data diagnosis, 17 findings, every row reconciled
jobs/, sql/                    Deliverable 2: the streaming job and the SQL for every table it writes
decisions/                     Deliverable 3: ADR-001..005, plus DECISIONS-AND-ASSUMPTIONS.md (every smaller choice)
docs/latency_report.md         Deliverable 3: landed-to-queryable time, and whether 30 s held
decisions/ADR-004-…            Deliverable 4: the load test and "Is Spark justified at this volume?"
docs/freshness_alert.md        Deliverable 5: the freshness alert, shown firing and clearing
docs/runbook.md                Deliverable 6: start, stop, check, recover (both drills), when to delete a checkpoint
docs/postmortem.md             Deliverable 6: Drill 1 in full (blameless), plus a real incident and Drill 2
docs/client_memo.md            Deliverable 7: one page for Nana, no tool names
docs/improvement.md            Deliverable 8: the pipeline restarts itself
decisions/ADR-005-…            Stretch: the same job reading a queue, with a dated recommendation
docs/resilience_tests.md       13 tests of a hiccuping feed, each with its evidence
docs/clean_clone_test.md       a fresh clone built and run from the README: same counts as run 1
docs/evidence/                 output of every run, one folder per test (see its README)

jobs/
  stream_events.py             the streaming job: clean, quarantine, stage, commit (folder or queue)
  freshness_alert.py           the freshness watcher: emails when data is over 30 s old
  check_files.py               daily check and repair for files read half-written (F-16)
  simulate_crash.py            kills the job on purpose, for the crash tests and Drill 1
sql/
  01_tables.sql .. 06_switch_readers.sql   tables, scoreboards, load_batch(); run in number order
tools/
  profile_feed.py              the diagnosis profiler (standard Python, separate from Spark)
  check_db.sql                 does everything add up? (rows, tables, scoreboard, latency, Finance)
  check_scoreboard_v2.sql, kafka_check.sql, lateness.sql   proofs for Drill 2, the stretch and late data
  load_test.py                 the repeatable load test
  test_partial_file.py, test_out_of_order.py   resilience tests
  organize_evidence.ps1        groups evidence files into one folder per test
```

## Results in brief

| Question | Answer | Where |
|---|---|---|
| Fresh within 30 s? | Median 4.2 s, slowest 15.7 s in run 1; under 30 s in every normal run. Only planned stops and crashes went over (up to 94.9 s when restarted by hand) | `docs/latency_report.md` |
| Re-sent files counted twice? | Never: 3,904 re-sent events, 0 counted; a full re-read of 20,633, 0 stored twice | `docs/resilience_tests.md` |
| Survives a hiccuping feed? | 13 tests (incl. both drills) on real runs, every row accounted for | `docs/resilience_tests.md` |
| Stale numbers noticed? | Email within about 40 s, one per incident, then reminders and an all-clear | `docs/freshness_alert.md` |
| Is Spark justified? | Not by the load (fresh to 1,000 events/s vs a 160/s peak); kept, not grown | `decisions/ADR-004-is-spark-justified-at-this-volume.md` |
| Improvement | Restarts itself: back 22 s after a kill | `docs/improvement.md` |
| Stretch: folder to queue | Same job on a topic, still duplicate-safe; swap later, not now | `decisions/ADR-005-keep-folder-review-queue-2027.md` |

## Querying the live scoreboard

The scoreboards are ordinary PostgreSQL tables and views, so any SQL client
works (`docker compose exec db psql -U kloudkart -d kloudkart`):

```sql
-- the last hour: 5-minute windows by category and city, newest first
SELECT * FROM scoreboard_last_hour LIMIT 20;

-- per minute and category (the original scoreboard, still kept up to date)
SELECT * FROM scoreboard WHERE minute >= now() - interval '1 hour' ORDER BY minute DESC, category;

-- Finance's figure: purchases per day, in cedis, on the day they happened
SELECT * FROM daily_purchases;
```

A day's figure is final 48 hours after the day ends (ADR-003). Cart adds are
stored as `add_to_cart`; Lab 5A's history calls them `cart_add` (D-43).

## Versions and dependencies

| Piece | Version | Where it is fixed |
|---|---|---|
| Spark | 4.1.3, Scala 2.13, Java 17, Python 3 (`apache/spark:4.1.3-scala2.13-java17-python3-ubuntu`) | `spark/Dockerfile` |
| PostgreSQL JDBC driver | 42.7.13 | `spark/Dockerfile` |
| Spark Kafka connector | `spark-sql-kafka-0-10_2.13` 4.1.3 | `spark/Dockerfile` |
| psycopg (inside the Spark image) | 3.3.6 | `spark/Dockerfile` |
| PostgreSQL | `postgres:16` | `docker-compose.yml` |
| Redpanda (Kafka API, stretch only) | v26.2.3 | `docker-compose.yml` |
| Mailpit (alert inbox) | v1.31.3 | `docker-compose.yml` |
| Host scripts | Python 3, standard library only | — |
| `kafka-python` (host, stretch only) | 3.0.11 | `pip install kafka-python==3.0.11` |

## Rules this work keeps

- **No password written down** anywhere except your own `.env`, which
  `.gitignore` keeps out of git. Code reads it from the environment.
- **Pinned limits.** Spark 2 CPUs / 4 GB. Every throughput or latency number
  states the machine it was measured on.
- **Built-in Spark functions only** in the cleaning; no Python UDFs.
- **Duplicate safety lives in the database**, by `event_id`, for raw events
  and scoreboards alike (ADR-002).
- **Nothing is dropped silently.** A row is loaded, quarantined with a reason,
  or recognised as a copy, and every file and batch is reconciled.
- **Every number in a document comes from a recorded run** in `docs/evidence/`.

## Run order

Run every command from the project folder in **PowerShell**. Times are from
my laptop (i7-10510U, 31.7 GB RAM; Spark limited to 2 CPUs / 4 GB). Across the
recorded normal runs the median landed-to-queryable time ranged from 3.9 s to
4.8 s, and the build takes about 20 s once the base image is downloaded
(`docs/latency_report.md`, `docs/clean_clone_test.md`).

### Step 0: set up (once)

```powershell
Copy-Item .env.example .env      # set POSTGRES_PASSWORD and PGPASSWORD to the same value
docker compose up -d --build
docker compose ps                # wait until db is "healthy"
Get-ChildItem sql\*.sql | Sort-Object Name | ForEach-Object { Get-Content $_ -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 }
```

The stack needs host ports 5432, 4040, 4041, 8025, 1025 and 19092, and the
database container is always named `kloudkart_analytics`, so only one copy
of this stack can run at a time. Stop any other stack using those ports first
(for example Lab 5A, whose Spark uses 4040–4041: `docker compose stop` in its
folder, and `docker compose start` to bring it back).

### Step 1: diagnosis

```powershell
python event_generator.py --cohort cohort_1 --out .\landing_diag
python event_generator.py --replay .\landing_diag --out .\landing_diag   # last month's re-upload
python tools\profile_feed.py .\landing_diag
```

### Step 2: run the pipeline

```powershell
docker compose --profile alerts --profile auto up -d          # job + watcher, self-restarting
python event_generator.py --cohort cohort_1 --out .\landing   # the feed (another terminal)
Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
```

The cohort name seeds the feed, so every run of `cohort_1` produces the same
event ids. Starting it again into a folder that already has files repeats
them (F-17): reset first (runbook section 10) unless a repeat is the test.
Mailpit (the alert inbox): http://localhost:8025. Spark: http://localhost:4041
in automatic mode, :4040 when run by hand.

### Step 3: tests, load test, drills and stretch

These were run in the working folder, not repeated in the clean clone (see
"Not covered" in [`docs/clean_clone_test.md`](docs/clean_clone_test.md)).

| What | How | Evidence |
|---|---|---|
| Resilience tests | `docs/resilience_tests.md`, one row per test | `docs/evidence/02_run1` … `11_new_checkpoint` |
| Load test | `python tools\load_test.py --rates 26 50 80 160 250 320 400 --tag <name>` with the job running. It appends to `load_test_results.csv`; the committed runs were then saved one file per run (`load_test_run1_results.csv` … `run7`) | `docs/evidence/05_load_test` |
| Freshness alert demo | `docs/freshness_alert.md` | `docs/evidence/03_alert` |
| Drill 1 (kill mid-batch) | runbook section 6 | `docs/evidence/10_drill1` |
| Drill 2 (scoreboard change) | runbook section 7.2 | `docs/evidence/08_drill2` |
| Stretch (queue) | ADR-005 | `docs/evidence/09_kafka` |

## Use of AI

I used an AI assistant to help write the code and drafts. I directed the work:
it acted on my instructions, and I made the final call on every decision,
pushing back where I disagreed. Every number comes from my own runs on the
pinned containers, and I can explain each decision without the tool.
