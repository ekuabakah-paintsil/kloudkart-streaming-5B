# ADR-004: Is Spark justified at this volume? Not by the load: keep the built job, but don't grow it

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Ekua Micah Abakah-Paintsil

Related: ADR-001 (write path), `docs/latency_report.md`, decisions log D-35 to D-38.
Evidence: `docs/evidence/05_load_test/` (`load_test_run1_results.csv` … `load_test_run7_results.csv`,
`load_test_log.txt`); script `tools/load_test.py`.

## Context

A developer argued that a short Python script polling the folder would do
the job, and that Spark is too much machinery for this volume. Nana asks,
fairly, whether Kloud Kart has any "big data", and whether the system she is
paying for is the right size. This ADR answers from a load test, not from
reputation.

| Volume | Events per second |
|---|---:|
| Today (measured, `latency_report.md`) | **26** (~2.3 million events and ~29,000 files a day) |
| Today's flash sale (about double) | ~50 |
| Expected in a year (tripled) | **80** |
| Tripled, plus a flash sale on top | **160** |

### The load test

**Repeatable:** `python tools\load_test.py --rates … --tag …` with the job
running. Each step runs the feed simulator at a fixed `--rate` for 2 minutes,
waits for the job to load every file, and records the rate asked and
achieved, landed-to-queryable time, backlog clear time, batches, and the
Spark container's memory. Each step uses new event ids (D-35) and starts
with an empty landing folder (D-37). Runs 6 and 7 begin with an unrecorded
warm-up step.

**Machine (all runs):** Intel Core i7-10510U @ 1.80 GHz (a 15 W laptop chip,
4 cores / 8 threads), 31.7 GB RAM, Windows + Docker Desktop (WSL2), plugged
in, sleep off. **Spark container limited to 2 CPUs and 4 GB** (compose
defaults), local mode, driver memory 2 GB, trigger every 5 s. PostgreSQL 16
in its own container. The feed simulator ran on the same laptop.

**Two setups were measured**, because the first results raised the question
of whether the laptop itself was holding the pipeline back:

| Setup | Runs | Windows power mode | Laptop restarted first | Warm-up step |
|---|---|---|---|---|
| **A: Balanced** | 1, 2, 4 | Balanced | no | no |
| **B: Best performance** | 6, 7 | Best performance | yes | yes |

**"Broken"** means fewer than 95% of a step's files were queryable within
30 s, or the backlog took over 30 s to clear after the feed stopped (D-36).

#### Results: setup B (Best performance), the pipeline's real capacity

| Rate asked | Achieved | Events | Median | 95% under | Max | Backlog clear | Batches (≈2 min) | Biggest batch | Verdict |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 250 | 250 | 30,021 | 8.3 s | 11.3 s | 12.6 s | 8.2 s | 22 | 1,584 | fresh |
| 320 | 320 | 38,450 | 8.7 s | 12.0 s | 14.1 s | 9.3 s | 22 | 2,181 | fresh |
| 400 | 400 | 48,060 | 9.5 s | 22.5 s | 27.4 s | 18.3 s | 20 | 4,445 | fresh |
| 500 | 500 | 60,054 | 12.1 s | 18.4 s | 20.0 s | 15.2 s | 17 | 5,360 | fresh |
| 650 | 650 | 78,024 | 12.5 s | 18.8 s | 21.2 s | 15.7 s | 16 | 6,528 | fresh |
| 800 | 800 | 96,078 | 18.8 s | 27.1 s | 31.0 s | 14.6 s | 11 | 12,554 | fresh |
| **1,000** | 1,000 | 120,041 | 19.3 s | **28.8 s** | 32.3 s | 23.1 s | 11 | 15,615 | **fresh (at the edge)** |
| **1,500** | 1,500 | 180,073 | 36.1 s | **54.0 s** | 57.3 s | 32.1 s | 7 | 38,765 | **BROKEN** |

#### Results: setup A (Balanced), the same laptop held back by Windows

| Rate asked | Achieved | Median | 95% under | Max | Batches | Verdict | Run |
|---:|---:|---:|---:|---:|---:|---|---|
| 26 | 26 | 5.2 s | 15.8 s* | 17.2 s* | 23 | fresh | 1 |
| 50 | 50 | 4.6 s | 6.8 s | 7.4 s | 25 | fresh | 1 |
| **80** (tripled) | 80 | 5.7 s | 11.5 s | 14.1 s | 24 | **fresh** | 1 |
| **160** (tripled + flash) | 160 | 5.9 s | 8.4 s | 9.3 s | 25 | **fresh** | 1 |
| 250 | 250 | 13.4 s | 19.2 s | 21.5 s | 14 | fresh | 2 |
| 320 | 320 | 18.2 s | 25.5 s | 29.6 s | 11 | fresh | 2 |
| 400 | 400 | 12.1 s | 30.4 s | 34.3 s | 17 | **BROKEN** | 1 |
| 400 (repeat, new ids) | 400 | 13.6 s | 36.6 s | 43.0 s | 12 | **BROKEN** | 4 |

\* Step began right after the job started; includes its warm-up (first batch ~10 s).

**400/s on this setting is at the edge, and run-to-run sensitive.** With new
ids it broke twice (95% at 30.4 s, then 36.6 s). With repeated ids (run 2,
excluded below) it passed at 27.0 s. So setup A's breaking point is a band,
about 320–400/s, not one exact rate; the decision only relies on the bottom of
that band being twice the expected peak.

**Excluded readings, and why:**
- **Run 2, 400/s:** re-sent run 1's ids (same cohort name). Duplicates are
  cheaper to process, so it flattered the result (D-35).
- **Run 3:** aborted; the job wasn't running (0 files loaded).
- **Run 5, 320/s (95% under 36.7 s, broken):** the first step straight after
  a laptop restart, with no warm-up. Spark's first batches and every cache
  were cold, and the backlog from that slow start carried through the step.
  This led to the warm-up step used in runs 6–7.

#### What the numbers show

1. **The generator was never the limit.** It achieved every rate asked, up to
   1,500/s, so both breaking points belong to the pipeline.
2. **Real capacity (setup B): fresh up to ~1,000 events/s, broken at 1,500/s.**
   That's **6× Nana's expected peak** (160/s) and **about 38× today**.
3. **Windows' power setting alone moved the breaking point from ~1,000/s to
   ~320–400/s.** On Balanced, the same laptop ran 11–14 batches in 2 minutes
   at 250–320/s; on Best performance it kept its 5-second rhythm (22
   batches). The pipeline's capacity depends as much on how the machine is
   run as on the code.
4. **Nana's whole future fits with a wide margin in both setups.** At 160/s,
   even the held-back laptop stayed fresh (95% under 8.4 s).
5. **Up to a few hundred events per second, the job is mostly idle.** A batch
   finishes inside each 5-second trigger, and latency is set by the trigger,
   not by work. The cost per batch is mostly fixed overhead (~1 s at 26/s,
   whatever its size), plus a cost per file read through Docker's shared
   folder on Windows.
6. **How it breaks:** past ~800/s, batches take longer than the trigger (11
   batches in 2 minutes, then 7 at 1,500/s, with up to 38,765 rows each). The
   job is busy all the time, and files queue up behind each batch.
7. **Memory was flat:** 1.1–1.5 GB of the container's 4 GB at every rate. CPU
   was sampled once per step and swung between 2% and 200%, too noisy to use.

## Decision

I keep the Spark Structured Streaming job that is built and proven, at its
current size (2 CPUs, 4 GB), and run it with power saving off; **Spark is not
justified by the load**, and I would not add to it until the sustained rate
nears 500 events/s. The plain answer to Nana's question: by volume, Kloud Kart
does not have "big data" (26 events/s today, about 160/s at a tripled flash-sale
peak).

The reasons:
1. **The load doesn't need Spark.** The job is mostly idle up to a few
   hundred events per second, and nearly all its cost is fixed overhead a
   small script wouldn't pay. A simple poller would very likely be enough.
2. **But it is already built and proven** against every requirement, and
   rewriting it would add risk for no gain Nana would see. It has **6×
   headroom** over the expected peak (setup B), and still 2× when the laptop
   is held back (setup A).
3. **The parts that matter don't depend on Spark.** Duplicate safety, the
   scoreboards and reconciliation live in PostgreSQL (`load_batch()`), so a
   poller could replace Spark later without touching those guarantees.
4. **The machine must not throttle itself.** The power setting cut capacity
   by about two-thirds. Power saving off costs nothing and is in the runbook.

**Recommendation for Nana, in one line:** the system is far bigger than today
needs and comfortably sized for the next year and well beyond. Keep it, don't
add to it, run it with power saving off, and review if the sustained rate ever
reaches about 500 events per second.

## Alternatives considered

### Alternative A: The developer's simpler design, a Python poller

- **How it would work:** A Python script that every few seconds lists the
  folder, reads new files with the `csv` module, applies the same checks,
  `COPY`s rows into `stage_events` and calls the **same** `load_batch()`,
  recording each processed file name in the same transaction. (Polling
  "every minute", as first suggested, would miss the 30-second target by
  itself; it has to poll every few seconds.)
- **Why it is attractive:**
  - **Very likely fast enough (estimate):** Python's `csv` module typically
    parses tens of thousands of rows per second on one core, against an
    expected peak of 160. Not measured here.
  - **Latency the same or better:** set by the polling interval, with no JVM
    warm-up.
  - **Restart safety is no harder:** recording "file done" inside
    `load_batch()`'s transaction gives exactly-once per file, and duplicates
    are already handled in the database (ADR-002).
  - **Lighter and simpler:** likely tens of MB instead of 1.2 GB (estimate),
    one language, no Spark knowledge needed on call.
- **What it would need, at today's volume and at tripling.** The work per
  poll is measured: the load test's run 1 steps wrote 37, 122 and 231 files
  (3,141, 9,667 and 19,211 events) in 2 minutes at 26, 80 and 160 events/s,
  i.e. per 5 seconds the figures below. The last two rows are estimates, not
  measurements.

  | | Today (26/s) | Tripled (80/s) | Tripled + flash sale (160/s) |
  |---|---|---|---|
  | Poll interval | every 5 s | every 5 s | every 5 s |
  | Work per poll | ~2 files, ~130 rows | ~5 files, ~400 rows | ~10 files, ~800 rows |
  | Processes, CPU | one process, well under one core (estimate) | same | same |
  | Memory | tens of MB (estimate) | same | same |

  So at both today's volume and tripling, one small process on the same
  laptop would very likely be enough, with no other change to the design.
- **Why rejected (for now):** It isn't built or measured, and everything
  Spark provides would be hand-written: file tracking, retries,
  back-pressure, and a queue consumer (offsets, consumer groups, partition
  assignment) if the feed moves to a queue. It is one process on one machine,
  so past one machine's capacity it needs a redesign. Replacing a proven job
  with an unproven one weeks before the fashion sale is the riskier choice.

### Alternative B: Scale Spark up (more CPUs, a cluster)

- **How it would work:** Raise the container's CPU and memory limits, or run
  Spark on a cluster.
- **Why it is attractive:** More headroom for growth and flash sales.
- **Why rejected:** Nothing in the numbers asks for it. The expected peak
  (160/s) is about a sixth of a 2-CPU container's measured capacity, and Nana
  doesn't want to pay for what she doesn't need.

## Consequences

- **What this buys:** A proven system with 6× headroom over the expected
  peak, no rewrite risk before the fashion sale, and guarantees that would
  survive a later swap to a poller or a queue.
- **What this costs:** A JVM plus Python, 1.1–1.5 GB of memory even when
  idle, a ~10 s warm-up after every restart, and more to learn for whoever is
  on call. At today's volume almost all of that is fixed overhead.
- **What it costs the client if I am wrong:** If the real production machine
  is slower than this laptop (or runs throttled), the headroom shrinks: on
  the held-back setting it still handled 320/s, twice the expected peak. The
  memo asks for the production machine to be measured with the same test
  before the sale.
- **What would make me revisit this:**
  - **Toward more Spark:** the sustained rate approaching **~1,000 events/s**
    (about 38× today, 6× the expected peak), where this 2-CPU container stops
    keeping up, or a partitioned queue that needs parallel consumers. Review
    at **~500 events/s**, half the measured capacity, leaving time to act.
  - **Toward the poller:** volume staying near today's while running Spark
    (memory, warm-ups, skills on call) costs more than the code it saves.
    Then build the poller, load-test it with `tools/load_test.py`, and switch
    using the same `load_batch()`.

## What this survives

| Event | Result | Evidence |
|---|---|---|
| Today's volume (26/s) | Median 4.2 s | `docs/latency_report.md` |
| Tripled (80/s) | Fresh, 95% under 11.5 s, even on the held-back setting | Run 1 |
| Tripled plus a flash sale (160/s) | Fresh, 95% under 8.4 s, even on the held-back setting | Run 1 |
| Six times the expected peak (1,000/s) | Fresh at the edge, 95% under 28.8 s | Setup B (runs 6–7) |
| 1,500/s | **Broken** (95% at 54.0 s): the measured breaking point | Setup B (runs 6–7) |
| A swap of the folder for a queue | Same job, small change, same guarantees | ADR-005 |

**Limits of this test:**

- **One laptop, Windows.** Files are read through Docker Desktop's shared
  folder. A Linux server would likely do better per file; not measured.
- **The generator's file size is fixed** (40–120 rows per file), so a higher
  rate also means more files. The test can't separate the cost of rows from
  the cost of files.
- **One 2-minute run per rate** (two at 400/s on setup A). Results near the
  edge vary by several seconds from run to run: 400/s gave 30.4 s and 36.6 s
  on setup A, and on setup B 400/s (22.5 s) was slower than 500/s (18.4 s).
- **CPU was one snapshot per step**, too noisy to use. Memory was steady.
- **The feed simulator shared the laptop** with the pipeline. In production
  they'd be on different machines, which would help the pipeline.
- **Folder growth over a full day** (~29,000 files) wasn't tested: each step
  started with an empty folder (D-37).
- **The simple poller wasn't built or measured.** Its figures are estimates,
  labelled as such.
