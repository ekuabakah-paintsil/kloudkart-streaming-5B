# Runbook: Kloud Kart Live Shopper Pipeline

**Author:** Ekua Micah Abakah-Paintsil
**For:** whoever is on call. You don't need to have seen the code.
**Last used:** 16 Dec 2026: Drill 1 recovered with section 6, Drill 2 shipped with
section 7.2, a damaged checkpoint recovered with section 8.1. Sections 2 and 10
were followed again, step by step, in the clean-clone test (18 Dec).

**Timings quoted here** (warm-up, catch-up, alert delay) were measured on an
Intel Core i7-10510U laptop (4 cores / 8 threads, 31.7 GB RAM) with the Spark
container limited to 2 CPUs / 4 GB. A slower machine takes longer.

All commands are for **Windows PowerShell**, run from the project folder
(`kloudkart-streaming`). Open it in VS Code and use **Terminal → New Terminal**.

---

## 1. What the system is, in one minute

```
website files ──► landing\ ──► Spark job (every 5 s) ──► PostgreSQL
                  (folder)     reads, checks, cleans      raw_events   (every valid event, once)
                                                          quarantine   (rejected rows + reason)
                                                          scoreboard   (per minute, per category)
                                                          ingest_files (one row per file: where its rows went)
                                                          batch_log    (one row per finished batch)
```

- **The job keeps its place in `checkpoints\events_v1\`.** That folder is
  how a restart knows which files are already done. **Don't delete it to
  fix a problem** (section 8).
- **Duplicates can't be counted twice.** Every event has an id, and the
  database refuses a second copy. A restart, a re-run or a re-upload is
  therefore always safe.
- **Target:** every file is queryable within **30 seconds** of landing. It
  normally takes 4–7 s, and up to about 16 s for the first file after a
  (re)start.

---

## 2. Start

**Before starting, on a laptop:** plugged in, Windows **Power mode: Best
performance**, and sleep set to **Never**. On "Balanced", Windows held the CPU
back and the pipeline's capacity fell by about two-thirds (ADR-004).

```powershell
docker compose up -d                       # database + Spark container (safe if already running)
docker compose ps                          # db must say "healthy", spark "Up"
docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py
```

**Started correctly when** it prints:
```
streaming /opt/kloudkart/landing -> PostgreSQL as events_v1, every 5 seconds
```
Leave that terminal open; the job runs in it. Use a **second terminal** for
everything else.

The first batch after a start takes about 10 s while Spark warms up. That's
normal.

**Then start the freshness alert too (section 12),** even when you run the job
by hand like this. Without it, nobody is told if the job stops (post-mortem,
Drill 1). In automatic-restart mode (section 13) it starts with the job.

## 3. Stop

Press **Ctrl+C** in the job's terminal. Python error text after Ctrl+C
(`Py4JError`, `reentrant call`) is normal and harmless.

**Check it really stopped:** http://localhost:4040 (the job's Spark page)
must no longer load. If it still loads, the job is running in the background:
run `docker compose restart spark`, which also stops the freshness watcher,
so start that again afterwards.

- Stopping at any moment is safe, even mid-batch. Files that land while
  the job is stopped wait in `landing\` and are loaded when it restarts.
- **Do not** empty `landing\`, delete `checkpoints\` or truncate tables
  after a stop. None of that is part of stopping.

## 4. Check: healthy or stuck?

### 4.1 The 10-second look
In the job's terminal, a **healthy** job prints one line about every
5 seconds while files are arriving:
```
13:12:01 batch 8: 216 rows -> 207 loaded, 8 quarantined, 1 duplicate (1.1 s)
```

| You see | Meaning |
|---|---|
| A line every ~5 s, times around 1 s | Healthy |
| No new lines, and no new files landing | Healthy and idle. Nothing to do. |
| No new lines, but files **are** landing | **Stuck.** Go to 4.2. |
| The prompt `PS C:\...>` is back | **The job has stopped.** Go to section 6. |
| `Current batch is falling behind` once, at start-up | Normal (warm-up) |
| `falling behind` repeating, batch times over 5 s | Overloaded. Note the time and see 4.3. |

### 4.2 Compare what landed with what was loaded

```powershell
# newest file in the folder
(Get-ChildItem landing\events_*.csv | Sort-Object Name | Select-Object -Last 1).Name

# newest file loaded, and how long ago
docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT max(source_file) AS newest_loaded, round(extract(epoch FROM now() - max(queryable_at))) AS seconds_ago FROM ingest_files;"
```

- **Same file name:** healthy, everything is loaded.
- **The folder is ahead and `seconds_ago` keeps growing:** stuck. Look at the
  last lines of the job's terminal for an error, then go to section 6.

### 4.3 Full check: does everything add up?

```powershell
Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
```

| Check | Healthy means |
|---|---|
| 1 | `adds_up` = **t** |
| 2 | all three **t** (`staging_empty` may be **f** for a moment while a batch is being written) |
| 3 | **0 rows** (the scoreboard equals a fresh count of raw events) |
| 5 | `max_s` under 30 |

---

## 5. When the freshness alert fires

The alert means a file has been waiting **more than 30 seconds** to become
queryable. (How the alert works is added in section 12 when it is built.)

**First response, in this order:**

1. **Is the job running?** Look at its terminal (section 4.1). If it has
   stopped → section 6 (restart). Most alerts are this.
2. **Is the database up?** `docker compose ps`. If `db` isn't `healthy`:
   `docker compose up -d`, then restart the job.
3. **Is it just a start-up or a burst?** If the job is running and printing,
   wait one minute and run section 4.2 again. A single slow batch after a
   restart clears by itself, and the alert clears with it.
4. **Still behind with the job running?** Note the time and the batch times,
   leave the job running (it catches up from the folder), and tell the owner.
   Don't delete anything.

**Nothing is lost while it's stale.** Files wait in `landing\`. The scoreboard
is late, not wrong.

---

## 6. Restart after the job stopped or crashed (also Drill 1)

**Rule: don't delete or empty anything. Just start the same job again.**

1. **Write down the time** you noticed (needed for the post-mortem).
2. **Record what was in flight** before restarting:
   ```powershell
   # highest batch Spark STARTED (offsets) and highest it FINISHED (commits)
   "started:  " + (Get-ChildItem checkpoints\events_v1\offsets -Name | Where-Object { $_ -match '^\d+$' } | Sort-Object { [int]$_ } | Select-Object -Last 1)
   "finished: " + (Get-ChildItem checkpoints\events_v1\commits -Name | Where-Object { $_ -match '^\d+$' } | Sort-Object { [int]$_ } | Select-Object -Last 1)
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT max(batch_id) AS last_batch_in_db, (SELECT count(*) FROM stage_events) AS rows_left_in_staging FROM batch_log;"
   ```
   How to read it:

   | What you find | What was happening when it died |
   |---|---|
   | started = finished = `last_batch_in_db` | Between batches. Nothing in flight. |
   | started is one higher than finished, and `last_batch_in_db` = started | The database finished that batch; Spark died before recording it. The restart will say **`already loaded, skipped`**. |
   | started is one higher than finished, and `last_batch_in_db` = finished | Died while that batch was being cleaned or written (staging may hold some of its rows). Nothing from it was committed. The restart loads it in full. |

   Keep a copy of this output for the post-mortem.
3. **Start the job** (section 2). If `docker compose ps` shows the spark
   container stopped, run `docker compose up -d` first.
4. **Watch the first line.** It's either the re-run of the unfinished batch
   (`already loaded, skipped`, or a normal batch line) or the next batch.
   Both are correct.
5. **Prove nothing was lost or double-counted:**
   ```powershell
   python tools\profile_feed.py .\landing | Select-String "TOTAL|rows read"
   Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
   ```
   - The profile's **TOTAL** must equal `rows_total` in check 1 (once the
     job has caught up, i.e. section 4.2 shows the same newest file).
   - Check 1 `adds_up` = **t**, check 2 all **t**, check 3 **0 rows**.
6. **Save the evidence** in its own folder (as done for Drill 1, `10_drill1`):
   ```powershell
   Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart | Set-Content -Encoding utf8 docs\evidence\10_drill1\drill1_check_db.txt
   python tools\profile_feed.py .\landing | Set-Content -Encoding utf8 docs\evidence\10_drill1\drill1_profile.txt
   ```
   Add the step 2 output and the first batch lines after the restart to
   `docs\evidence\10_drill1\drill1_state.txt`.

**Why this is safe:** each batch is written in one database transaction
(ADR-001). A batch is either fully in the database or not at all, and the
database refuses to store any event twice (ADR-002).

---

## 7. A change the checkpoint can't absorb (Drill 2)

Nana asks for a change to how the scoreboard is aggregated, for example a
different time window or an extra breakdown. **Ship it deliberately; never
"just restart and hope".**

### 7.1 First, decide what kind of change it is

| The change touches… | Then… |
|---|---|
| Only the scoreboard's shape (window size, extra column, new count) | The scoreboard is calculated **in PostgreSQL** from `raw_events` (ADR-002), so the Spark query and its checkpoint are unchanged. Follow 7.2 and **keep** the checkpoint (`STREAM_NAME` stays `events_v1`). |
| The Spark query itself (what it reads, or how it groups or keeps state) | The old checkpoint can't be reused. Follow 7.2 **with a new stream name** (`events_v2`), which starts a new checkpoint. |

### 7.2 Steps

Worked example (Drill 2, D-42): **5-minute windows, split by category and
city.** Files: `sql/05_scoreboard_v2.sql` (new table and history),
`sql/03_load_batch.sql` (step 4b keeps it up to date),
`tools/check_scoreboard_v2.sql` (proof), `sql/06_switch_readers.sql` (switch).

1. **Write down the exact change and the time.**
2. **Stop the job** (and the watcher, so a planned change doesn't page anyone):
   `docker compose --profile auto stop pipeline watcher`. Files keep landing
   and wait, so nothing is lost.
3. **Keep the checkpoint.** Don't delete it. A scoreboard change doesn't
   need a new one (7.1); a Spark-query change gets a new stream name and a new
   folder, and the old one stays as the way back.
4. **Create the new scoreboard next to the old one, rebuild its history from
   `raw_events`, and point `load_batch()` at it, all in ONE transaction:**
   ```powershell
   Get-Content sql\05_scoreboard_v2.sql, sql\03_load_batch.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart -1 -v ON_ERROR_STOP=1 -f -
   ```
   `-1` makes it all-or-nothing: if any line fails, nothing changes. Every
   event already stored is counted once in the new shape; every event after
   it is counted by `load_batch()`. The old scoreboard keeps working.
5. **Start the job and the watcher:** `docker compose --profile alerts --profile auto up -d`.
   The first batch continues the old numbering (not batch 0): the
   checkpoint carried on. The waiting files load in the next batch.
6. **Prove nothing was counted twice or skipped**, once the job has caught up:
   ```powershell
   Get-Content tools\check_scoreboard_v2.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
   Get-Content tools\check_db.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart
   python tools\profile_feed.py .\landing | Select-String "TOTAL|rows read"
   ```
   Check A: **0 rows**. Check B: **t, t, t**. `check_db`: `adds_up` **t**,
   check 3 **0 rows**, and its `rows_total` equals the profile's TOTAL.
7. **Switch readers** (only after step 6 passes), and record the time:
   ```powershell
   Get-Content sql\06_switch_readers.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart -1 -v ON_ERROR_STOP=1 -f -
   ```
   `scoreboard_last_hour` keeps its name, so readers need no change. To undo,
   run the view part of `02_scoreboard.sql` again.

**If the change touches the Spark query itself:** same steps, but in step 5
start the job with a new stream name (`STREAM_NAME=events_v2`, section 8.1).
It re-reads the folder; everything already stored comes back as `duplicate`.

---

## 7a. Files read while they were still being written (F-16)

About 2% of files are copied into the landing folder rather than appearing
in one step. If the job's 5-second check catches one mid-copy, it loads only
the part that existed, and the rest of that file's events are missing.
Spark records the size it read, so this is detectable.

**Check** (daily, and after any incident):
```powershell
docker compose exec spark python3 /opt/kloudkart/jobs/check_files.py
```
| Output | Meaning |
|---|---|
| `no file is waiting for repair` | Healthy |
| `PARTIAL READ events_… read at N bytes, now M bytes` | That file's later rows were never loaded. Repair it (below). |
| `REPAIRED …` | Read partly before, and already re-delivered. Nothing to do. |
| `SMALLER NOW …` | The file shrank after it was read. Don't repair; report it, because something else changed the file. |

**Repair** (with the job running):
```powershell
docker compose exec spark python3 /opt/kloudkart/jobs/check_files.py --repair
```
It drops a full copy of each partly-read file as
`events_<same number>_repair_<time>.csv`. The job loads it like any new file:
rows already stored come out as `duplicate` and only the missing rows are
added. **It is safe to run twice:** a second copy would be all duplicates.
Then run the check again; the file should now show as `REPAIRED`.

**Note:** if the partly-read file was cut off in the middle of a line, that
fragment is in quarantine as `F-09 truncated row`. Its full version is
loaded from the repair copy, so it needs no action.

## 8. Checkpoints: when it is safe to delete one

| Situation | Delete the checkpoint? |
|---|---|
| The job crashed or was killed (Drill 1) | **No.** Restart with it. It's what tells Spark where to resume. |
| The job seems stuck | **No.** Restart first (section 6). |
| A change the old checkpoint can't absorb (Drill 2) | **No.** Start a **new** stream name next to it, and keep the old one as the way back. |
| The new stream has run cleanly for a day after a Drill 2 change | **Yes**, the *old* stream's folder only. |
| Resetting a test environment from scratch (section 10) | Yes, together with emptying `landing\` and the tables. |

**Why deleting doesn't corrupt the numbers but is still wrong:** a stream
without a checkpoint re-reads every file in `landing\`. The database turns
all of it into duplicates, so the counts stay right (ADR-002). But that
costs time, a freshness alert, and the record of which batch did what.

**Never delete single files inside a checkpoint folder.** Spark keeps a
hidden `.crc` checksum next to each file. Removing one without the other
makes the job fail at the next batch with
`Multiple streaming queries are concurrently using …`. (Seen in testing.)

### 8.1 A damaged checkpoint: start a new one

*Tested 16 Dec: 260 files, 20,633 rows re-read, 0 stored twice (`11_new_checkpoint`).*

If the job fails on every start with a checkpoint error (section 9), don't
try to repair the folder by hand. Start the same job on a **new stream name**,
which gives it a new, empty checkpoint:

```powershell
docker compose --profile auto stop pipeline watcher     # stop the crash loop
docker compose restart spark
docker compose exec -e STREAM_NAME=events_v2 spark spark-submit /opt/kloudkart/jobs/stream_events.py
```
(In automatic-restart mode, set `STREAM_NAME: events_v2` for both the
`pipeline` and `watcher` services in `docker-compose.override.yml`, then
`docker compose --profile alerts --profile auto up -d`.)

**Why this is safe:** the new stream re-reads every file in the folder, but
the database already holds those events, so they come back as
**duplicates** and nothing is counted twice (ADR-002). Only the files the old
stream never loaded add new events. Then run section 4.3: `adds_up` must be
**t** and the scoreboard **0 rows**. Keep the damaged folder (rename it,
e.g. `events_v1_damaged`) for the post-mortem, and delete it later.

Point the freshness watcher at the same new name, or it watches the old one.

---

## 9. Known problems and fixes

| Symptom | Cause | Fix |
|---|---|---|
| `password authentication failed for user "kloudkart"` | The database's password doesn't match `PGPASSWORD` in `.env`. PostgreSQL only takes `POSTGRES_PASSWORD` the first time it's created. | Make the two `.env` values identical, then `docker compose exec db psql -U kloudkart -d kloudkart -c "\password kloudkart"` and type the `.env` value (it isn't shown or saved). Then `docker compose up -d` and restart the job. |
| `port is already allocated` on `docker compose up` | Another lab's container (e.g. 5A's `kloudkart-history-spark-1`) holds port 4040 or 5432 | `docker ps`, then `docker stop <that container>`, then `docker compose down; docker compose up -d` |
| First batch takes ~10 s; the first files take up to ~16 s | Spark warming up | Nothing; normal (`latency_report.md`) |
| `Multiple streaming queries are concurrently using …/commits` | A checkpoint file was deleted without its `.crc` partner, or two copies of the job are running | Make sure the job runs in only one terminal. Never edit checkpoint folders by hand. |
| Evidence file looks like gibberish in Git or other tools | Saved with `>` (UTF-16) | Save with `\| Set-Content -Encoding utf8 <file>` |
| `Service 'SparkUI' could not bind on port 4040`, then `Multiple streaming jobs detected` or `Concurrent update to the log` | **A second copy of the job is already running** in the container. On Windows, Ctrl+C on `docker compose exec` doesn't always stop the program inside. Spark refuses two jobs on one checkpoint, so nothing is double-counted, but the new copy dies. (Seen 15 Dec.) | Ctrl+C everywhere, then `docker compose restart spark`. It stops **every** process in the Spark container (job and watcher). Check that http://localhost:4040 no longer loads, then start **one** job, and the watcher again. |
| Long gap in the job's or watcher's output; times jump | The host computer went to sleep (seen 15 Dec: Modern Standby 14:18–14:34). Docker, the job, the watcher and the database all pause, so **no alert can fire**. | On wake, everything resumes by itself: the job catches up from the folder, and the watcher may fire and clear once. Confirm with `Get-WinEvent -FilterHashtable @{LogName='System'; ProviderName='Microsoft-Windows-Kernel-Power'} -MaxEvents 6`. Prevent it: Windows Settings → System → Power → set *sleep* to **Never** while the pipeline runs. |
| Thousands of `F-06 event_id reused with different content` in quarantine | The feed simulator was started again into a folder it had already filled. `cohort_1` repeats the same ids with new times (F-17). | Nothing is double-counted; the repeats are quarantined. For a clean test, reset with section 10 **before** starting the feed. |
| `another job is already running stream events_v1: not starting a second copy` | A copy of the job is already running (a terminal job, the `pipeline` service, or a leftover). The job now refuses to start a second copy on the same stream (D-41). | Nothing is wrong with the data. Decide which copy you want, stop the other (sections 3 and 13), then start again. In automatic-restart mode this message repeats until the other copy stops. |
| Job crashes on every start with `…/sources/0/<n>.compact doesn't exist (latestId: …)` or another checkpoint file error | **The checkpoint is damaged** (seen 16 Dec: deleted while a job was still writing to it). Restarting, by hand or by Docker, can't fix it. The alert fires. | See section 8.1. |

---

## 10. Reset a test environment (never in production)

Wipes all loaded data. Only for a clean test run.

**Step 0 is not optional: stop every job before deleting a checkpoint.**
On 16 Dec a leftover job was still writing while its checkpoint was deleted.
The checkpoint was left half-written and the job crashed on every restart
(post-mortem `docs/postmortem.md`).

```powershell
# 0. Stop EVERY copy of the job, in both modes
docker compose --profile auto stop pipeline watcher
docker compose restart spark          # stops anything started with "docker compose exec"
# 0b. Prove no job holds the stream (must say t)
docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT pg_try_advisory_lock(hashtext('kloudkart-stream:events_v1')) AS free_to_reset;"
# 1. Now it is safe to wipe
Remove-Item .\landing\* -Force
Remove-Item -Recurse -Force .\checkpoints\*     # every stream's checkpoint (events_v1, and any events_v2 or kafka_v1)
docker compose exec db psql -U kloudkart -d kloudkart -c "TRUNCATE stage_events, raw_events, quarantine, scoreboard, scoreboard_v2, ingest_files, batch_log, freshness_incidents;"
```
`free_to_reset = f` means a job is still running somewhere: find it
(`docker ps`, http://localhost:4040 and :4041) and stop it before step 1.
(The check takes the lock only for that one command; it is released when
`psql` exits.)

---

## 11. Daily checks

1. **Run section 4.3.** All checks healthy. Check that the freshness watcher
   is still printing `check:` lines (section 12).
2. **Review new quarantine rows:**
   ```powershell
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT reason, count(*) FROM quarantine WHERE quarantined_at > now() - interval '1 day' GROUP BY 1 ORDER BY 2 DESC;"
   ```
   Expect the usual reasons (F-07, F-08, F-09, F-10, F-11, F-06). **Look into
   any new reason**, and any `F-04 more than 48 h late`: those are possibly
   real events that need a decision (ADR-003).
3. **Look for partly-read files** (section 7a): `check_files.py` must say
   `no file is waiting for repair`.
4. **Finance's figure for a day is final 48 hours after the day ends**
   (ADR-003). Compare with Finance after that point:
   ```powershell
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT * FROM daily_purchases;"
   ```

## 12. The freshness alert

**What it watches:** every 10 seconds, the longest any file has waited between
landing and becoming queryable. That covers files still waiting, and files
loaded since the last check. Above **30 s** it emails the on-call person.

**Start it** (a terminal of its own, next to the job):
```powershell
docker compose --profile alerts up -d          # starts Mailpit, the mail catcher
docker compose exec spark python3 /opt/kloudkart/jobs/freshness_alert.py
```
Emails arrive at **http://localhost:8025**. A healthy watcher prints a
`check:` line about once a minute.

**What you'll receive:**

| Email | When |
|---|---|
| `Numbers are STALE: N s behind` | The lag first passes 30 s. One email per incident. |
| `STILL STALE: …, open N min` | Every 15 min while it stays stale. |
| `RECOVERED: numbers fresh again` | After 3 healthy checks in a row (30 s). |

If it goes stale again within 10 minutes of recovering, the same incident
reopens **without** a new email, so a flapping system doesn't flood the
inbox. A database outage counts as stale.

**Every incident is recorded:**
```powershell
docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT * FROM freshness_incidents ORDER BY incident_id;"
```

**What to do when it fires:** section 5.

**Is the watcher itself alive?** Its terminal shows a `check:` line about
once a minute. If it has stopped, start it again; it is safe to restart at
any time and never re-alerts on old history.

---

## 13. Automatic-restart mode (the improvement)

Instead of running the job and the watcher in terminals, Docker can run them
as services that **restart themselves** if they die, and again after Docker
restarts (for example after a reboot). Defined in `docker-compose.override.yml`.

**Use one mode at a time.** If a job is running in a terminal, stop it first
(section 3). A second copy now refuses to start (section 9), but stop the
first one anyway.

**Start everything** (database, Spark, Mailpit, job, watcher):
```powershell
docker compose --profile alerts --profile auto up -d
docker compose ps          # pipeline and watcher must say "Up"
```

**Watch them** (Ctrl+C here only stops *watching*; the services keep running):
```powershell
docker compose logs -f pipeline
docker compose logs -f watcher
```
The job's Spark page in this mode is http://localhost:**4041**.

**How many times has it restarted itself?**
```powershell
docker inspect -f "{{.RestartCount}}" (docker compose ps -q pipeline)
```

**Stop on purpose** (they stay stopped until started again):
```powershell
docker compose --profile auto stop pipeline watcher
```

**What still needs a person:** a job that crashes again straight after every
restart (e.g. the database is down, or the password is wrong) keeps
restarting, with Docker waiting longer each time. `RestartCount` climbs, and
the freshness alert fires because nothing loads. Read the cause with
`docker compose logs --tail 50 pipeline`, fix it, and the next restart succeeds.

**What automatic restart can't fix:** a damaged checkpoint (section 8.1).
The job then fails on every restart; Docker keeps trying and the alert fires.
That is the system working as designed: it never hides a fault, but the
fix needs a person.

**For Docker itself to come back after a reboot:** Docker Desktop →
Settings → General → *Start Docker Desktop when you sign in*.
