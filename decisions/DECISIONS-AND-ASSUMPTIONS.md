# Decisions and Assumptions Log (Lab 5B)

**Author:** Ekua Micah Abakah-Paintsil

Every judgement call made while building the pipeline, in the order it was made:
what was decided, why, what else was considered, and what it costs if wrong.
The larger decisions get a full ADR in this folder (`ADR-001` to `ADR-005`); this log points to them.

## Setup and environment

### D-01 Machine the numbers are measured on
- **Decision:** All throughput and latency figures are measured on one laptop:
  Intel Core i7-10510U @ 1.80 GHz (4 cores / 8 threads), 31.7 GB RAM, Windows,
  Docker Desktop. The Spark container is pinned to **2 CPUs and 4 GB** (the
  compose file defaults), and every report states both.
- **Why:** The brief rejects numbers from an unstated machine.
- **Cost if wrong:** Figures that can't be compared or repeated.

### D-02 Cohort
- **Decision:** The feed always runs with `--cohort cohort_1`, as assigned.
- **Why:** The cohort name is the generator's only random seed. The same cohort
  produces the same events and the same defects, so results can be repeated
  and checked.
- **Cost if wrong:** Counts that match nobody else's and can't be graded.

### D-03 Re-running the generator repeats its events
- **Finding behind it:** Because the cohort is the only seed, a fresh run of
  `cohort_1` restarts the same random sequence. File numbers continue from the
  folder, but the event IDs repeat those of the previous run.
- **Decision:** The 2-minute smoke test was written to a throwaway folder
  (`landing_smoke`) and deleted. Every fresh run starts from an empty folder
  unless a repeat is the thing being tested.
- **Why:** A careless re-run is indistinguishable from a re-upload and would
  pollute the evidence.
- **Cost if wrong:** Duplicates in the evidence that the feed itself didn't send.

### D-04 Where the landing folder lives (open; to be measured)
- **Decision for now:** The landing folder stays on the Windows disk (the
  compose file's default bind mount), so the files can be opened for the diagnosis.
- **Alternative:** A Docker volume, with the generator run inside the
  container. The compose file warns that Windows shared folders are slow and
  that listing a growing folder slows as it grows.
- **To settle:** Measure landed-to-queryable time on both in the latency step,
  and record the result in `latency_report.md` and here.
- **Cost if wrong:** Freshness lost to folder listing rather than processing.
- **Settled (run 1, 15 Dec):** It stays on the Windows disk. Steady files were
  queryable in under 7 s and the slowest of all in 15.7 s (`latency_report.md`).
  The load test re-checks this as the folder grows.

## Diagnosis (deliverable 1)

### D-05 Separate, fixed folder for the diagnosis evidence
- **Decision:** The diagnosis feed is written to `landing_diag`, not to
  `landing`, and is never processed or changed afterwards.
- **Why:** The evidence behind `data_findings.md` must stay exactly as it was
  when counted. The live pipeline's folder changes constantly.
- **Cost if wrong:** Counts in the report that no longer match the files.

### D-06 Run length: 20 minutes, the generator's default
- **Decision:** One full 20-minute run (~400 files, ~32,000 rows), followed by
  one `--replay`.
- **Why:**
  - The rarest row problems occur in roughly 2 to 5 rows per 1,000. About
    3,200 rows (a 2-minute run) can show a rare problem a handful of times or
    not at all; 32,000 rows shows each of them dozens of times, enough to
    count and quantify.
  - File-level problems (missing header, extra column) affect about 1 to 2
    files in 100. 40 files (2 minutes) can show none; ~400 files show several.
  - `--replay` re-uploads the most recent half of the folder. Half of 400
    files is a realistic "afternoon", like last month's outage.
  - 20 minutes is the generator's documented normal run, so anyone repeating
    the diagnosis with `cohort_1` gets the same numbers.
- **Alternative considered:** A longer run. Rejected: it adds waiting without
  showing any kind of problem that 20 minutes doesn't.
- **Cost if wrong:** A rare problem missed, and so not handled by the pipeline.

### D-07 The diagnosis script is independent of the pipeline
- **Decision:** `tools/profile_feed.py` uses standard Python only, runs on the
  laptop, and is read-only.
- **Why:** If the same Spark code produced both the pipeline's results and the
  check on them, a bug would hide itself. An independent count can catch it.
- **Cost if wrong:** A pipeline error that its own check agrees with.

### D-08 Reconciliation rules in the diagnosis
- **Files are read in sequence-number order**, so the first copy of an event
  is the one that counts and later copies are duplicates.
- **Each row goes into exactly one bucket**, decided by its first problem in
  the order: malformed → duplicate → bad time → bad price → bad quantity →
  bad product → no session → usable. The buckets must add up to the rows read.
- **A product is "in the catalogue" if it appears in at least 0.5% of rows.**
  Real products appear constantly; a stray id appears a handful of times.
- **Lateness counts first copies only**, because a re-sent copy is late by design.
- **Clock:** File names carry local time and events carry UTC. Ghana is UTC+0,
  so both share one clock. *Would need revisiting on a machine in another
  time zone.*
- **Cost if wrong:** Buckets that double-count or miss rows, or lateness
  inflated by re-sends.

### D-09 Where the evidence lives
- **Decision:** Every run that a document quotes is saved in `docs/evidence/`:
  the profile as text and CSV, and a CSV of every landed file with its Windows
  timestamp. The generator's own totals (399 files, 31,538 rows; replay of 199
  files holding 15,899 rows) are quoted in `data_findings.md`.
- **Why:** Every number in a document must trace back to a real run.

### D-10 Ranking the findings
- **Decision:** Findings are ranked by the size of the error they cause in the
  purchase value Finance checks, measured in the sample.
- **Result:** Pesewa prices first (+GHS 3.23M, 2.7×), duplicates second
  (+GHS 0.89M, +47% revenue and +53% purchases), spelling variants third
  (47% of purchases missed).
- **Alternative considered:** Putting duplicates first because they are
  Nana's stated fear. Rejected as the ranking rule, because the measured
  money effect of pesewas is larger. The findings say plainly that duplicates
  are the error Nana fears most and the only one that also inflates counts.
- **Cost if wrong:** Effort spent on a smaller risk first.

### D-11 Treat `checkout` as a purchase
- **Assumption:** `checkout` means a completed checkout, i.e. a purchase.
- **Why:** It is one of four spellings in the purchase family, and there is no
  separate "checkout started" step in the feed's funnel.
- **Cost if wrong:** Purchases overstated by up to 199 rows (15% of purchase
  rows) in the sample. Revisit if the web team defines it differently.

### D-12 Placeholder prices are not rescued
- **Decision:** `GHS 240.00` and `1,240.00` are quarantined, not cleaned into numbers.
- **Why:** Each is one fixed value repeated across many rows, while real
  prices vary by product.
- **Cost if wrong:** 130 rows quarantined that could have been used.

## Tables and the write path (step 3)

### D-13 How each micro-batch is written to PostgreSQL
- **Decision:** Spark writes each micro-batch, valid and rejected rows alike,
  into an unlogged `stage_events` table. One SQL function, `load_batch()`,
  then moves the batch into `raw_events`, `quarantine` and `scoreboard` and
  records it in `ingest_files` and `batch_log`, all in **one transaction**.
- **Why:** A transaction is all-or-nothing. If the job dies mid-batch, nothing
  is kept and the batch re-runs; nothing can be half-written.
- **Alternatives considered:** (a) Spark's plain JDBC append straight into
  `raw_events`: fails the whole batch on the first duplicate key, and can't
  skip copies. (b) Inserting row by row from the driver: simple, but slow
  and not atomic across the tables. Full comparison in the write-path ADR.
- **Cost if wrong:** A crash leaves raw events and scoreboard out of step.

### D-14 event_id is the identity of an event; the first copy wins
- **Decision:** `raw_events` has `event_id` as its primary key. Within a
  batch, the first copy in file order is kept. Across batches, a later copy
  is skipped.
- **Why:** A re-upload arrives under new file names (F-02), so only the
  event's own id can recognise it.
- **Cost if wrong:** If the source ever reused ids on purpose, real events
  would be lost. They would not be lost silently, though: F-06 conflicts go to quarantine.

### D-15 The scoreboard is incremented by new events only, in the same transaction
- **Decision:** `load_batch()` adds to the scoreboard only the rows that
  `INSERT ... ON CONFLICT DO NOTHING RETURNING` reports as newly stored.
- **Result:** The scoreboard always equals a count of `raw_events`. A
  duplicate can't reach it, however late or however often it is re-sent.
- **Alternative considered:** Spark windowed aggregation with a watermark and
  `dropDuplicatesWithinWatermark`. Rejected as the source of the counts: a
  re-upload older than the watermark is deduplicated only by being dropped
  as late, so the scoreboard and raw events would legitimately disagree and
  couldn't be reconciled exactly. It would also put state in the checkpoint
  that any change to the aggregation breaks. Full comparison in the
  duplicate-safety ADR.
- **Cost if wrong:** Every batch does a small extra upsert in PostgreSQL
  (measured in the load test).

### D-16 A batch that already committed is never applied twice
- **Decision:** `batch_log` has the key (stream_name, batch_id). If
  `load_batch()` finds its batch already there, it does nothing.
  `stream_name` is the checkpoint's name.
- **Why:** The job can die after our commit but before Spark records the
  batch as done. Spark then re-runs that batch. Without this guard the
  per-file statistics would be overwritten as "all duplicates". The events
  themselves are protected by D-14 either way.
- **Cost if wrong:** Misleading per-file records, not wrong counts.

### D-17 A quarantined row is stored once
- **Decision:** The quarantine key is the md5 of the original line. A
  re-uploaded bad row is counted as a duplicate, not quarantined again.
- **Why:** Reconciliation must add up: rows landed = loaded + quarantined + duplicate.

### D-18 Blank session_id is kept, not quarantined (F-14)
- **Why:** Losing a real purchase costs more than missing one link in a shopper's journey.

### D-19 Database CHECK constraints are a safety net, not the validation
- **Decision:** Spark validates every row and gives a reason. The table's
  CHECK constraints (category, event type, quantity > 0, price ≥ 0, currency
  GHS) only catch anything Spark misses.
- **Why:** A constraint failure stops the batch loudly instead of loading a
  bad value quietly. The job would then fail and the freshness alert would fire.

### D-20 "Queryable" is timed when the row is written in the load transaction
- **Decision:** `loaded_at` and `queryable_at` use `clock_timestamp()` inside
  `load_batch()`, which runs just before the commit.
- **Cost:** Each reading is early by the time left until the commit,
  milliseconds against a 30-second target. Accepted, and stated in the latency report.

## The streaming job (step 4)

### D-21 Files are read as plain text lines, then parsed by our own rules
- **Decision:** The stream reads each file with Spark's `text` source, one
  line per row, and parses it with `from_csv`. Fields are counted with a
  split that ignores commas inside quotes.
- **Why:** Spark's CSV reader can't tell a truncated row from a row with
  blank fields; it fills both with NULL (F-09). It also needs one header
  setting for all files, but 11 files have no header (F-05). Reading lines
  lets every row be checked and quarantined with its exact original text.
- **Alternative considered:** The CSV source with a corrupt-record column.
  Rejected, because truncated rows don't count as corrupt in Spark's CSV reader.
- **Cost if wrong:** Slightly more parsing code (one `from_csv` call).

### D-22 Header lines are dropped by content, not by file
- **Decision:** A line whose text starts with `event_id,` is a header and
  is skipped; every other line is data.
- **Why:** It works for files with and without a header (F-05), so no event
  is ever swallowed as a "header".

### D-23 Built-in Spark functions only; no Python per-row code
- **Why:** Python UDFs move every row out of the JVM and back, the slow path
  seen in 5A. Spelling maps are Spark `map` expressions; times use `try_to_timestamp`.

### D-24 Micro-batch trigger every 5 seconds (provisional)
- **Why:** A file lands about every 3 seconds. Checking every 5 seconds keeps
  the worst wait for pickup at about 5 seconds, against a 30-second budget,
  without starting an empty batch every few hundred milliseconds.
- **To confirm:** Measured landed-to-queryable time in `latency_report.md`.
  Settable with `TRIGGER_SECONDS` without changing code.
- **Confirmed (run 1):** A batch's processing is about 1 s, mostly fixed cost,
  so the 0–5 s wait for the trigger dominates. Steady maximum 6.9 s.

### D-25 Late-data limit: 48 hours (defended in ADR-003)
- **Decision:** Events more than 48 hours older than their file's arrival,
  or more than 5 minutes in the future, are quarantined. Everything else is
  stored, scoreboarded in its own minute, and counted on its own day.
- **Why:** The diagnosis saw events over 3 hours late (F-04). Their exact
  spread is measured on the pipeline's own data and recorded in the late-data ADR.
- **Cost if wrong:** Too tight a limit quarantines real sales; too loose
  lets a stale re-send change a day Finance has already closed.
- **Measured (run 1):** 7,624 stored events; the latest arrived 30.0 h after
  it happened, so 48 h covers all of them with 18 h of margin. 0 rows were
  quarantined as too late. A day's figure is final 48 h after the day ends.

### D-26 The catalogue is fixed in the job: product ids 9001-9026
- **Why:** Measured in the diagnosis (D-08). In production this would come
  from the product table; here no such table is provided.
- **Cost if wrong:** A real new product would be quarantined (visible, and
  recoverable), not lost.

## Evidence

### D-27 Evidence files are saved as UTF-8
- **Finding:** In Windows PowerShell 5, `>` saves output as UTF-16. The
  files open fine in Excel, but other tools misread them and Git shows them
  as binary.
- **Decision:** Evidence is saved with `| Set-Content -Encoding utf8 <file>`.
  The run-1 CSVs were converted to UTF-8; their content is unchanged.

## The freshness alert (deliverable 5)

### D-28 The alert is a separate watcher, not part of the job
- **Decision:** `jobs/freshness_alert.py` runs as its own process in the Spark
  container. It compares the landing folder with `ingest_files` and emails
  through Mailpit.
- **Why:** The likeliest cause of stale numbers is the job stopping. A check
  inside the job would stop with it.
- **Alternatives considered:** (a) A log-based alert on the job's output:
  silence would look the same as health. (b) Comparing only `max(queryable_at)`
  with the clock: fires falsely at night when no files arrive.
  Comparing *files waiting* with *files loaded* fires only when real data is stuck.
- **Cost if wrong:** The watcher itself can stop. The runbook's daily check
  looks for its "check:" heartbeat line.

### D-29 Threshold 30 s, checked every 10 s
- **Threshold:** 30 s is Nana's freshness bar. A lower one would fire on every
  restart, because the first files after a start take up to 16 s
  (`latency_report.md`). That's noise that teaches people to ignore the alert.
- **Check interval:** 10 s. A breach is noticed at most 10 s after it starts,
  so within about 40 s of a file landing. Each check costs one folder listing
  and one small indexed query. Checking every second would add load for no
  useful gain; every minute would leave the numbers up to 90 s stale before anyone knew.
- **Cost if wrong:** Alerts that are late, or too noisy to be trusted.

### D-30 Repeat behaviour: one email per incident
- **Fire:** One email when the lag first passes 30 s.
- **Remind:** One reminder every **15 minutes** while it stays stale. Over a
  2-hour flash-sale problem that's at most 9 emails, against 720 if it emailed
  every check.
- **Clear:** "Recovered" only after **3 healthy checks in a row** (30 s), so
  one good batch in a bad patch doesn't send recovered-then-stale.
- **Flapping:** If it goes stale again within **10 minutes** of clearing,
  the same incident reopens **without** a new email.
- **Database down:** Counts as stale (lag unknown), under the same rules.
- **Mail server down:** Logged, never fatal. The watcher keeps checking.
- **Record:** Every incident is a row in `freshness_incidents`: opened,
  cleared, worst lag, emails sent.
- **Tested before delivery:** quiet start on old history, fire, remind, clear,
  flap within the quiet window, database outage.

### D-31 Who acts and what they do first
- **Recipient:** The on-call data engineer (`ALERT_TO`, default
  `oncall@kloudkart.local`), not Nana. She needs the numbers fixed, not a page.
  Her team learns of it from the on-call person, if it lasts.
- **First response (in every email; runbook section 5):** 1. Is the job
  running? If not, restart it. 2. Is the database up? 3. If the job is
  running, wait a minute and re-check. 4. Still behind: leave it running,
  report, delete nothing.

### D-32 Every test run starts from a reset environment
- **Finding:** The alert demo ran the feed into the folder and tables left by
  run 1. `cohort_1` repeated run 1's 7,675 ids with new times, and all were
  quarantined as F-06 (none double-counted; F-17).
- **Decision:** Before every *test* run whose numbers go into a document
  (load-test steps, the out-of-order test), reset with runbook section 10.
  The incident drills run on whatever state exists at the time, as a real
  incident would.
- **Why:** Evidence for one test must not carry rows from another.

### D-33 Half-written files are detected and repaired, not prevented (F-16)
- **Decision:** `jobs/check_files.py` compares each file's size when Spark
  read it with its size now. `--repair` re-delivers any file that grew, as
  `events_<n>_repair_<time>.csv`.
- **Why not prevent it:** Spark's file source has no "only read files older
  than N seconds" setting, and the writer belongs to the web team. The real
  fix is theirs: always write under a temporary name and rename, as they
  already do for 98% of files. That is recommended in the memo.
- **Why repair is safe:** The copy's rows that were already stored are
  absorbed as duplicates (ADR-002), so a repair, or even a repeated repair,
  can't double-count.
- **Alternatives considered:** (a) Delaying every file by a fixed wait before
  reading: costs every file freshness to protect 2%, and isn't available as a
  Spark setting. (b) Deleting the file's rows and reloading: needs deletes in
  `raw_events` and the scoreboard, which is riskier than an additive repair.
- **Cost if wrong:** Between a partial read and the next check, those events
  are missing. The check runs daily, and after any incident.

### D-34 Files out of order: nothing depends on arrival order
- **Design:** Each event's minute and day come from its own `event_time`, and
  its identity from its own `event_id`, never from which file it was in or
  when that file arrived. The scoreboard is incremented by the minute the
  event happened.
- **Tested:** `tools/test_out_of_order.py` delivers a feed's files scrambled
  (odd-numbered first, then the held-back even ones newest-first). Evidence:
  `docs/evidence/out_of_order_*.txt`.
- **One consequence, stated plainly:** for an id that arrives twice with
  *different* content (F-06), the version that arrives **first** is kept and
  the other goes to quarantine. If files arrive out of order, the kept version
  can differ from the one that was written first. Totals are unaffected
  (one counted, one quarantined), and the other version is visible in
  quarantine for review.

## The load test (deliverable 4)

### D-35 Each load step uses its own cohort name
- **Decision:** Step N runs the simulator as `cohort_1_load_<rate>`.
- **Why:** `cohort_1` repeats the same ids every run (F-17). Repeated ids are
  cheaper to process than new events (no scoreboard update), which would
  flatter the results. A new cohort name gives new ids with the same kinds of defects.
- **Cost if wrong:** None to the conclusions. The defect mix is the
  generator's own and doesn't depend on the name.
- **Correction (run 2, 15 Dec):** A second run repeated 400/s with the same
  cohort name, so it re-sent run 1's 48,081 ids. It passed (95% under 27.0 s)
  where the first run, with new ids, broke (30.4 s). The repeat is **excluded**
  as flattered. The script now takes `--tag`, added to every cohort name, so
  any later run sends new ids.

### D-36 What "broken" means, and when the test stops
- **Freshness broken:** fewer than 95% of a step's files queryable within
  30 s, or the backlog taking over 30 s to clear after the feed stops, or
  files still unloaded after 10 minutes.
- **Generator ceiling:** the simulator achieves under 90% of the asked rate.
  Beyond that point the limit being measured is the generator, not the pipeline.
- **The test stops** at the first step that breaks or hits the ceiling.

### D-37 Each step starts with an empty landing folder
- **Decision:** After a step's files are all loaded, the script moves them to
  `landing_archive/step_<rate>`.
- **Why:** Spark lists the whole folder at every trigger. Without this, each
  step would also pay for every earlier step's files, mixing two effects. It
  also matches production, where processed files would be archived (Spark's
  `cleanSource` option).
- **Measured separately:** the cost of a growing folder at a full day's file
  count is a different question from rate. It is noted as untested in the ADR.

### D-38 Is Spark justified? Not by the load, but kept (ADR-004)
- **Measured, setup B (Best performance, restart, warm-up):** fresh up to
  1,000 events/s, broken at 1,500/s. Expected peak 160/s, so 6× headroom.
- **Measured, setup A (Balanced):** fresh to 320/s, broken at 400/s twice.
  Windows' power setting alone cut capacity by about two-thirds.
- **Excluded:** run 2's 400/s (repeated ids), run 3 (job not running),
  run 5's 320/s (cold start straight after a restart, no warm-up).
- **Decision:** Spark isn't justified by today's or next year's volume, and a
  simple poller would very likely be enough. Keep the built, proven job, don't
  grow it, run it with power saving off. Review at ~500 events/s; the answer
  flips near ~1,000/s or with a move to a partitioned queue.
- **Why keeping is safe:** duplicate safety, the scoreboard and reconciliation
  live in `load_batch()` (PostgreSQL), so Spark can be replaced without
  touching them.

### D-39 The load test warms the job up before measuring
- **Finding:** Run 5's first step, straight after a restart, broke at 320/s
  (36.7 s), where the same rate passed when warm (12.0 s, run 6).
- **Decision:** `load_test.py` runs an unrecorded 30-second warm-up at 26/s first.

## The improvement

### D-40 The job and the watcher restart themselves (Docker restart policy)
- **Decision:** `docker-compose.override.yml` adds `pipeline` and `watcher`
  services (profile `auto`) with `restart: unless-stopped`. The lab's
  `docker-compose.yml` is untouched.
- **Why:** The commonest failure seen this week was the job stopping (the
  alert demo, a leftover process, a laptop sleep). Restarting it is always
  the first runbook step, and it's always safe (ADR-001, ADR-002), so a
  machine can do it. That turns "someone must notice and restart it" into
  "it fixes itself within about a minute; the alert only fires if it can't".
- **Alternatives considered:** (a) A shell loop around spark-submit inside the
  container: it dies with the container and doesn't survive a reboot.
  (b) A Windows scheduled task: platform-specific and outside Docker.
  (c) Kubernetes or a process supervisor: far more than this needs.
- **Cost if wrong:** A job that crashes on every start restarts in a loop
  (Docker backs off), but the alert still fires and the logs show why. It
  never hides a fault: it only removes the need to restart by hand.
- **Measured (16 Dec, re-run 09:07–09:12):** the job was killed at 09:09:11;
  Docker restarted it once (`RestartCount` 1) and batch 15 ran at 09:09:33,
  22 s later. All 80 files loaded, `adds_up` true, scoreboard exact, slowest
  file 25.8 s. The watcher never fired, because recovery beat the 30 s limit.
  Evidence: `improvement_check_db.txt`, `improvement_pipeline_log.txt`,
  `improvement_watcher_log.txt`. Write-up: `docs/improvement.md`.
- **Limit found in testing (first attempt, 08:57–09:05):** automatic restart
  can't fix a **damaged checkpoint**. The job failed on every one of 14
  restarts; the alert fired 35 s after the crash. A person must start a new
  checkpoint (runbook 8.1). Post-mortem: `docs/postmortem.md`.

### D-41 Only one job may run a stream at a time (post-mortem action A-1)
- **Finding:** Twice (15 and 16 Dec) a second copy of the job ran on the same
  checkpoint without anyone meaning it to: a `docker compose exec` job that
  Ctrl+C didn't stop on Windows. The second time, the checkpoint was damaged.
- **Decision:** At start-up, `stream_events.py` takes a PostgreSQL advisory
  lock named after its stream (`kloudkart-stream:events_v1`) and holds it on
  one open connection. A second copy can't get it and exits with a message,
  before Spark opens the checkpoint. Each batch checks that connection is
  still alive, so a database restart can't leave the job running unguarded.
- **Why a database lock:** every copy of the job, whichever container it
  runs in, talks to the same database, and PostgreSQL frees the lock by
  itself the moment the job's connection drops, so a crashed job never
  leaves a stale lock behind. A lock *file* in the checkpoint folder would
  survive a crash and block the restart.
- **Alternatives considered:** (a) Rely on Spark's own check: it only
  notices a second copy part-way through, after both have written to the
  checkpoint. (b) A rule in the runbook only: already existed, and was missed.
- **Measured (16 Dec):** with the `pipeline` service running, a second copy
  started by hand stopped at once with `another job is already running stream
  events_v1`, before Spark opened the checkpoint. The reset check returned
  `free_to_reset = f` while the job ran and `t` after it stopped
  (`lock_test.txt`).
- **Cost if wrong:** If the lock connection drops while the job is healthy,
  the next batch fails and the job restarts (automatic in `auto` mode).
- **Also:** the reset (runbook 10) now starts by stopping every job and
  confirming with the same lock that none is running.


## Drill 2

### D-42 A new scoreboard shape is shipped in PostgreSQL, keeping the checkpoint
- **Change (16 Dec):** the scoreboard in 5-minute windows, split by category
  and city (`scoreboard_v2`).
- **Decision:** No change to the Spark query, so the checkpoint is kept
  (`events_v1`). With the job stopped, one transaction (`psql -1`) creates the
  table, rebuilds its history from `raw_events` and adds step 4b to
  `load_batch()`. Readers switch afterwards (`06_switch_readers.sql`).
- **Why it works:** the scoreboard was never Spark state. It is counted from
  the new events of each batch, inside the database (ADR-002). So the shape
  can change without touching what Spark remembers.
- **Measured:** job stopped 09:41:33, change applied 09:41:41 (367 rows of
  history), started 09:41:52. Batch numbers carried on (72 before, 73 after),
  so the checkpoint was reused. Batch 73 caught up 1,346 waiting rows. 34
  batches and 5,632 events were then counted live. `scoreboard_v2` equals a
  recount (0 differences); old and new totals match; `check_db` adds up
  (200 files, 15,903 rows = 15,376 + 412 + 115), equal to the profiler.
- **Cost:** a planned stop of about 50 s, so the files caught in it took up to
  57.8 s (the only files over 30 s). Both scoreboards are kept up to date
  until the old one is retired.

## Consistency with Lab 5A (the two-year history)

### D-43 The live feed keeps `add_to_cart`; 5A's history uses `cart_add`
- **Finding (checked 18 Dec against the 5A repo):** 5A maps both storefront
  vocabularies to `view, cart_add, search, wishlist, purchase`
  (5A `data_findings.md` F-01, `data_contract.md`). This live pipeline maps
  every spelling to `view, add_to_cart, purchase` (D-11, F-03).
- **Decision:** Keep `add_to_cart` here. It is the word the current platform
  writes (5A found the new platform switched to `view` and `add_to_cart` in
  July 2025), and every table, check and piece of evidence in 5B uses it.
  Renaming now would change stored values that the recorded runs prove.
- **Cost if wrong:** An analyst comparing live and historical cart adds must
  map one word to the other (`add_to_cart` = `cart_add`), or the live figures
  look like zero cart adds in a historical query. One `CASE` in a joining
  view removes the difference; agree a single word with the analyst before
  anyone builds a report across both.
- **Also checked, and consistent:** the client and her four categories; Lagos
  as the Nigeria pilot (5A "Looked wrong, is not wrong"); prices that arrive
  in pesewas (5A's platform events are priced in pesewas; here they are the
  rows labelled `GHp`, F-01); the author name; one-page memo with no tool names.
