"""
load_test.py - steps the feed's rate up until freshness breaks or the generator can't keep up,
and records every step (deliverable 4).

What it does, for each rate in turn (events per second):
    1. Runs the feed simulator with --rate for a fixed time, into the landing folder.
    2. Waits until the running job has loaded every file of that step (or gives up).
    3. Records: rate asked, rate achieved, events, files, landed-to-queryable time
       (median / 95% / max), how long the backlog took to clear after the feed
       stopped, the batches used, and the Spark container's CPU and memory.
    4. Moves that step's files to landing_archive\\<step>, so the next step
       starts with an empty landing folder (as Spark's cleanSource option would).
    It stops after the first step that breaks freshness, or where the
    generator falls short of the asked rate (its own ceiling).

How to run (on the laptop, with the job running in another terminal; reset first,
runbook section 10). It works from any folder, and refuses to start if the job isn't running:
    python tools\\load_test.py
    python tools\\load_test.py --rates 26 80 160 --minutes 2     (a shorter run)
    python tools\\load_test.py --rates 400 500 --tag r3           (a later run: new ids)

Results (a later run adds rows; it never erases earlier ones):
    docs\\evidence\\05_load_test\\load_test_results.csv   one row per step, labelled with its run
    docs\\evidence\\05_load_test\\load_test_log.txt       everything printed, including the generator's output
    (The committed runs were renamed per run afterwards: load_test_run1_results.csv ... run7.)

Assumptions and decisions (decisions log D-35 to D-37):
    - Each step uses its own cohort name (cohort_1_load_<rate>), so every event
      is new. Re-using cohort_1 would repeat ids, and duplicates are cheaper to
      process than new events, which would flatter the results.
    - "Freshness broken" = 95% of a step's files NOT queryable within 30 s, or
      the backlog taking more than 30 s to clear after the feed stopped.
    - "Generator ceiling" = it achieved less than 90% of the rate asked.
    - A short warm-up step runs first and is not recorded, so the first measured
      step doesn't pay for the job's start-up (first batch ~10 s).
    - Only the standard library and the docker CLI are used, so nothing needs installing.
"""
import argparse
import csv
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------- settings
# Every path below is relative to the project folder, wherever this is started from.
ROOT = Path(__file__).resolve().parent.parent
LANDING, ARCHIVE = Path("landing"), Path("landing_archive")
EVIDENCE = Path("docs/evidence/05_load_test")     # grouped evidence folder (docs/evidence/README.md)
STREAM = "events_v1"                           # the stream the load test measures (the default job)

# How every query reaches the database: psql inside the db container.
# -T: no terminal needed; -A -t: bare values, no headers or borders;
# -F ,: values separated by commas, so a row splits easily into a list.
PSQL = ["docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
        "-At", "-F", ","]
LIMIT_S = 30                                 # Nana's freshness bar
GENERATOR_MIN_SHARE = 0.9                    # achieving under 90% of the asked rate = its ceiling
SETTLE_S = 15                                # pause between steps, so the job is idle at each start
DRAIN_TIMEOUT_S = 600                        # give up waiting for a backlog after 10 min

log_file = None                              # opened in main(); say() writes to it


def say(msg):
    """Print and keep a copy in the log file."""
    line = f"{datetime.now(timezone.utc):%H:%M:%S} {msg}"   # UTC, like every other log
    print(line, flush=True)
    log_file.write(line + "\n")
    log_file.flush()


def sql(query):
    """Run one query in the database container; return the first row as a list of strings."""
    # check=True: if the query fails, stop with an error instead of carrying on with no data
    out = subprocess.run(PSQL + ["-c", query], capture_output=True, text=True, check=True).stdout
    # first line of the output, split at the commas -> ["value1", "value2", ...]
    return out.strip().splitlines()[0].split(",") if out.strip() else []


def spark_usage():
    """The Spark container's CPU % and memory right now, from `docker stats`."""
    try:
        # the Spark container's id, which `docker stats` needs
        cid = subprocess.run(["docker", "compose", "ps", "-q", "spark"],
                             capture_output=True, text=True).stdout.strip()
        # one snapshot (--no-stream) printed as "CPU%,used / limit", e.g. "56.5%,1.26GiB / 4GiB"
        out = subprocess.run(["docker", "stats", "--no-stream", "--format",
                              "{{.CPUPerc}},{{.MemUsage}}", cid],
                             capture_output=True, text=True, timeout=30).stdout.strip()
        cpu, mem = out.split(",", 1)
        return cpu, mem.split("/")[0].strip()    # keep "used", drop "/ limit"
    except Exception:                        # stats are a nice-to-have, never fatal
        return "n/a", "n/a"


def step_files(t0, t1):
    """Files in landing written during the step (their modification time is in the window)."""
    # one second of slack each side, because file times are rounded
    return [f for f in LANDING.glob("events_*.csv") if t0 - 1 <= f.stat().st_mtime <= t1 + 1]


def run_step(rate, minutes, tag=""):
    """Run one rate step from start to finish and return its row of results."""
    # A new cohort name per step, so every event is new (D-35). :g prints 26.0 as "26".
    # The run's tag is added too: repeating a rate in a later run would otherwise
    # re-send the same ids, which are cheaper to process and flatter the result.
    cohort = f"cohort_1_load_{rate:g}" + (f"_{tag}" if tag else "")
    say(f"--- step {rate:g} events/s for {minutes:g} min (cohort {cohort})")
    t0 = time.time()
    # The generator's output goes to a file, not a pipe: a full pipe would pause
    # the generator and distort the rate being measured.
    gen_out = EVIDENCE / "load_test_generator.tmp"
    with open(gen_out, "w", encoding="utf-8") as fh:
        gen = subprocess.Popen([sys.executable, "event_generator.py", "--cohort", cohort,
                                "--out", str(LANDING), "--rate", str(rate),
                                "--minutes", str(minutes)], stdout=fh, stderr=subprocess.STDOUT)
        # Sample the Spark container's CPU and memory halfway through the step.
        time.sleep(minutes * 60 / 2)
        cpu, mem = spark_usage()
        gen.wait()
    t1 = time.time()
    out = gen_out.read_text(encoding="utf-8")
    gen_out.unlink()
    log_file.write(out)
    # The generator's own measurement, from its last line: "achieved 400 events/s ..."
    # (commas removed, so "1,234" reads as 1234)
    found = re.search(r"achieved ([\d,.]+) events/s", out)
    if not found:                                # the generator failed: say so, with its output
        sys.exit(f"the generator did not report a rate; its output is in {EVIDENCE / 'load_test_log.txt'}")
    achieved = float(found.group(1).replace(",", ""))

    # Wait until every file the step wrote has been loaded, or give up.
    names = {f.name for f in step_files(t0, t1)}
    # The SQL condition that picks out this step's files in ingest_files:
    # landed between the step's start and end (to_timestamp turns seconds into a time).
    window = (f"stream_name = '{STREAM}' AND landed_at BETWEEN to_timestamp({t0 - 1}) "
              f"AND to_timestamp({t1 + 1})")
    while True:
        loaded = int(sql(f"SELECT count(*) FROM ingest_files WHERE {window}")[0])
        if loaded >= len(names) or time.time() - t1 > DRAIN_TIMEOUT_S:
            break
        time.sleep(5)

    # Times for this step's files: landed -> queryable, in seconds.
    # extract(epoch ...) turns the gap between two times into a number of seconds.
    lag = "extract(epoch FROM queryable_at - landed_at)"
    # One query returns: files, events, median, 95th percentile and max lag,
    # and when the last file became queryable (as seconds, to compare with t1).
    n_files, events, med, p95, mx, last_q = sql(
        f"SELECT count(*), coalesce(sum(rows_total), 0), "
        f"round(percentile_cont(0.5) WITHIN GROUP (ORDER BY {lag})::numeric, 1), "
        f"round(percentile_cont(0.95) WITHIN GROUP (ORDER BY {lag})::numeric, 1), "
        f"round(max({lag})::numeric, 1), extract(epoch FROM max(queryable_at)) "
        f"FROM ingest_files WHERE {window}")
    # Seconds the backlog took to clear after the feed stopped; 0 if it was
    # already clear (at low rates the last file is loaded before the feed ends).
    drain = max(0.0, round(float(last_q) - t1, 1)) if last_q else None
    # Batches the job committed during the step and its catch-up, and the biggest one.
    batches, max_rows = sql(
        f"SELECT count(*), coalesce(max(rows_total), 0) FROM batch_log WHERE stream_name = '{STREAM}' "
        f"AND committed_at BETWEEN to_timestamp({t0}) AND to_timestamp({float(last_q or t1) + 1})")

    # Did every file the step wrote get loaded?
    complete = int(n_files) >= len(names)

    # Move this step's files out of landing (kept for evidence), so the next
    # step starts with an empty folder. Only once all are loaded: moving a file
    # the job hasn't read yet would make the job fail.
    if complete:
        dest = ARCHIVE / f"step_{rate:g}"
        dest.mkdir(parents=True, exist_ok=True)
        for name in names:
            shutil.move(str(LANDING / name), str(dest / name))
    # The verdict rules (D-36). p95 is "" when no file loaded at all.
    broken = (not complete or p95 == "" or float(p95) > LIMIT_S
              or (drain is not None and drain > LIMIT_S))
    ceiling = achieved < GENERATOR_MIN_SHARE * rate
    # One row of results; the keys become the CSV's column names.
    row = {"rate_asked": rate, "rate_achieved": achieved, "events": events,
           "files_written": len(names), "files_loaded": n_files,
           "latency_median_s": med, "latency_p95_s": p95, "latency_max_s": mx,
           "backlog_clear_s": drain, "batches": batches, "max_rows_per_batch": max_rows,
           "spark_cpu": cpu, "spark_mem": mem,
           "verdict": "BROKEN" if broken else ("GENERATOR CEILING" if ceiling else "fresh")}
    say("    " + ", ".join(f"{k}={v}" for k, v in row.items()))   # name=value, name=value, ...
    return row


def main():
    global log_file                              # say() uses it from every function
    os.chdir(ROOT)                               # so the relative paths and docker compose work from anywhere
    # Command-line options: which rates to step through (nargs="+" = one or
    # more numbers) and how long each step lasts.
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", type=float, nargs="+",
                    default=[26, 50, 80, 160, 400, 1000, 2000, 4000, 8000])
    ap.add_argument("--minutes", type=float, default=2)
    # A short label for this run, added to every cohort name: use a new one for
    # each run after the first, so repeated rates still send new events.
    ap.add_argument("--tag", default="")
    args = ap.parse_args()

    # Pre-flight: the job must be running, or no file would ever load and every
    # step would just wait out its timeout. A running job serves its Spark page:
    # on port 4040 when started by hand, on 4041 in automatic-restart mode.
    def answers(port):
        try:
            urllib.request.urlopen(f"http://localhost:{port}", timeout=5)
            return True
        except OSError:
            return False
    if not (answers(4040) or answers(4041)):
        sys.exit("The streaming job isn't running (nothing on http://localhost:4040 or 4041). "
                 "Start it first:\n"
                 "  docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py")

    EVIDENCE.mkdir(parents=True, exist_ok=True)
    # "a" = append: a second run adds to the log instead of overwriting the first
    log_file = open(EVIDENCE / "load_test_log.txt", "a", encoding="utf-8")
    say(f"load test started {datetime.now(timezone.utc):%Y-%m-%d %H:%M UTC}: rates {args.rates}, "
        f"{args.minutes:g} min each. Spark container: 2 CPUs / 4 GB (compose defaults).")

    # Warm-up, not recorded: the job's first batches after a start are slow
    # (query compiled, connections opened, caches empty). Without this, the
    # first measured step pays for it. Seen 16 Dec: 320/s broke as the first
    # step after a restart, but passed when it came after another step.
    say("--- warm-up: 26 events/s for 0.5 min (not recorded)")
    run_step(26, 0.5, f"warmup{args.tag}")

    run_id = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")   # labels this run's rows
    results = EVIDENCE / "load_test_results.csv"
    for rate in args.rates:
        row = {"run": run_id, "tag": args.tag, **run_step(rate, args.minutes, args.tag)}
        # Append each step as soon as it finishes, so a stopped test still leaves
        # its results and a later run adds to the file instead of erasing it.
        # The header is written only when the file is new.
        # (newline="" stops Windows adding blank lines between CSV rows)
        new_file = not results.exists()
        with open(results, "a", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(row))
            if new_file:
                w.writeheader()
            w.writerow(row)
        if row["verdict"] != "fresh":
            say(f"stopping: {row['verdict']} at {rate:g} events/s")
            break
        time.sleep(SETTLE_S)
    say(f"load test finished: {results}")


if __name__ == "__main__":
    main()
