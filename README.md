# Kloud Kart: Live Shopper Activity (Module 5B)

Author: Ekua Micah Abakah-Paintsil

A Spark Structured Streaming pipeline that picks up Kloud Kart's shopper-event
files as they land, cleans them, and writes them duplicate-safe into
PostgreSQL. It feeds a live scoreboard (5-minute windows by category and
city) and a freshness alert that emails on-call when the numbers go stale.

**Start here:** `docs/client_memo.md` (one page, for the client), then
`docs/runbook.md` (how to run it).

## Results in brief

| Question | Answer | Where |
|---|---|---|
| Fresh within 30 s? | Median 4.2 s, slowest 15.7 s in run 1; under 30 s in every normal run. Only planned stops and crashes went over (up to 94.9 s when restarted by hand) | `docs/latency_report.md`, `docs/resilience_tests.md` |
| Re-sent files counted twice? | Never: 3,904 re-sent events, 0 counted | `docs/resilience_tests.md` |
| Survives a hiccuping feed? | 13 tests (incl. both drills) on real runs, every row accounted for | `docs/resilience_tests.md` |
| Stale numbers noticed? | Email within about 40 s, one per incident | `docs/freshness_alert.md` |
| Is Spark justified? | Not by the load (fresh to 1,000 events/s vs a 160/s peak); kept, not grown | `decisions/ADR-004-is-spark-justified-at-this-volume.md` |
| Improvement | Restarts itself: back 22 s after a kill | `docs/improvement.md` |
| Stretch: folder to queue | Same job on a Kafka topic, still duplicate-safe; swap later, not now | `decisions/ADR-005-keep-folder-review-queue-2027.md` |

## Layout

| Path | What it holds |
|---|---|
| `docker-compose.yml`, `spark/Dockerfile`, `.env.example`, `event_generator.py` | Provided by the lab, unchanged |
| `docker-compose.override.yml` | The improvement: job and watcher as self-restarting services (profile `auto`) |
| `jobs/stream_events.py` | The streaming job |
| `jobs/freshness_alert.py` | The freshness watcher (emails via Mailpit) |
| `jobs/check_files.py` | Daily check and repair for files read half-written (F-16) |
| `jobs/simulate_crash.py` | Kills the job on purpose, for the crash tests |
| `sql/` | Tables, scoreboards and `load_batch()`; run in number order |
| `tools/` | Profiler, database checks, the test scripts, the load test, evidence grouping |
| `decisions/` | The five ADRs (ADR-001 to ADR-005) |
| `docs/` | Data findings, decisions log, latency report, alert, resilience tests, improvement, post-mortem, runbook, client memo |
| `docs/evidence/` | Output of every run, one folder per test (see its README) |

## Setup (Windows, PowerShell)

Needs Docker Desktop and Python 3 (standard library only). The Kafka stretch
also needs `pip install kafka-python==3.0.11` on the host (ADR-005).

```powershell
Copy-Item .env.example .env      # set POSTGRES_PASSWORD and PGPASSWORD to the same value
docker compose up -d --build
docker compose ps                # db should be "healthy"
Get-ChildItem sql\*.sql | Sort-Object Name | ForEach-Object { Get-Content $_ -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 }
```

`.env` is git-ignored. No password is written anywhere else in this repo.

## Running

```powershell
docker compose --profile alerts --profile auto up -d          # job + watcher, self-restarting
python event_generator.py --cohort cohort_1 --out .\landing   # the feed (another terminal)
Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
```

The cohort name seeds the feed, so every run of cohort_1 produces the same
event IDs. Starting it again into a folder that already has files repeats
them (F-17). Reset first (runbook section 10) unless a repeat is the test.

Mailpit (the alert inbox): http://localhost:8025. Spark: http://localhost:4041
in automatic mode, :4040 when run by hand.
