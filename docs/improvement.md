# Improvement beyond the brief: The Pipeline Restarts Itself

**Author:** Ekua Micah Abakah-Paintsil
**Tested:** 16 Dec 2026, Intel Core i7-10510U laptop (4 cores / 8 threads, 31.7 GB RAM);
Spark container limited to 2 CPUs / 4 GB
**Decision record:** D-40 (and D-41, added after the first test attempt)

## The problem it solves

Nana wants a system that copes with problems **"without her calling anyone"**.
This week the most common problem was not bad data. It was **the job
stopping**: in the alert demo, through a leftover process, and while the
laptop slept. Each time the fix was the same: a person noticed and restarted
it by hand. Until then, the scoreboard was frozen.

Restarting is always safe, because every batch is all-or-nothing and the
database refuses to store an event twice (ADR-001, ADR-002). So a machine
can do it instead of a person.

## What I built

`docker-compose.override.yml` runs the job and the freshness watcher as
Docker services with the setting `restart: unless-stopped`. If either one
dies, Docker starts it again within seconds, and again after the computer
or Docker restarts. Nobody has to be watching. The lab's own
`docker-compose.yml` is unchanged, and the old manual way still works.
How to run it: runbook section 13.

### The test: kill the job and walk away

1. Reset to a clean start (runbook section 10), then started everything in
   automatic-restart mode with the feed running.
2. At **09:09:11**, `jobs/simulate_crash.py` killed the running job (after
   batch 14), as a real crash would.
3. Touched nothing. Let it run to the end of the feed, then checked.

### Result: passed

| Question | Answer | Evidence |
|---|---|---|
| Did it restart by itself? | **Yes, once** (`RestartCount` = 1). The next batch ran at **09:09:33**, 22 s after the crash. | `improvement_pipeline_log.txt` |
| Did it catch up? | Yes. The first batch after the restart picked up **727 rows** that had landed meanwhile. | `improvement_pipeline_log.txt` |
| Was anything lost or counted twice? | **No.** 80 files, **6,349 rows = 6,133 loaded + 177 quarantined + 39 duplicate**. The independent profiler also counted 80 files and 6,349 rows. The tables agree, staging is empty, and the scoreboard equals a fresh recount (0 differences). | `improvement_check_db.txt` |
| Were the numbers still fresh? | Yes. Every file was queryable within 30 s: median **4.1 s**, 95% within **16.9 s**, slowest **25.8 s** (the files caught in the restart). | `improvement_check_db.txt` |
| Did anyone get paged? | **No**, correctly. The watcher stayed "fresh" throughout (lag peaked at 12 s): the job recovered faster than the 30 s limit, so there was nothing to tell anyone. | `improvement_watcher_log.txt` |

### What it can't fix (found by the first attempt)

The first run of this test (08:57–09:05) went wrong, for a reason that had
nothing to do with the improvement: a job left over from the load test was
still running when the test environment was reset, and the reset deleted the
checkpoint while that job was writing to it. The job then failed on **every
one of 14 automatic restarts**. That showed the honest limit:

- **It fixes a job that stops.** It can't fix a job that can't start. A
  damaged checkpoint, a wrong password or a database that is down all need a
  person.
- **It never hides a fault.** In that run the alert fired **35 s** after the
  crash, and the data stayed correct (`adds_up` true for the 26 files
  loaded; the other 54 waited). The fix is in the runbook (section 8.1).

The full account is in `docs/postmortem.md` (Part 2). Its main action is that a second
copy of the job now refuses to start (D-41), so the cause can't happen again.

## What it is worth to Nana

**Before:** the job crashes → the scoreboard freezes → the alert fires after
30 s → someone has to notice the email and restart it by hand. During a
two-hour flash sale, a crash at lunchtime could freeze the numbers for as
long as it takes someone to read an email.

**After:** the job crashes → it is back in about 20 seconds → nobody notices,
and no email is needed. That is the difference between "copes without me
calling anyone" being a hope and being true for the most common failure seen
this week. And because the alert still fires when a restart can't fix the
problem, she never loses the warning she asked for.

## What it cost

- **Build time:** one Docker Compose file (51 lines) and one test run.
- **Running cost:** no new software and no new server. Two extra services in a
  file Docker already reads; the watcher is limited to a quarter of a CPU
  and 256 MB of memory.
- **One machine setting:** Docker Desktop must start when the user signs in,
  and Windows sleep must be off while it runs (runbook section 9).
