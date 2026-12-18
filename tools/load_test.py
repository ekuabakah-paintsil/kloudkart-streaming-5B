"""
load_test.py - steps the feed's rate up until freshness breaks or the generator can't keep up,
and records every step (deliverable 4).

What it does, for each rate in turn (events per second):
    1. Runs the feed simulator with --rate for a fixed time, into the landing folder.
    2. Waits until the running job has loaded every file of that step (or gives up).
    3. Records: rate asked, rate achieved, events, files, landed-to-queryable time
       (median / 95% / max), how long the backlog took to clear after the feed
       stopped, the batches used, and the Spark container's CPU and memory.
    4. Moves that step's files to landing_archive\\<run>_<step>, so the next step
       starts with an empty landing folder (as Spark's cleanSource option would)
       and no run can overwrite another run's files.
    It stops after the first step that breaks freshness, or where the
    generator falls short of the asked rate (its own ceiling).

How to run (on the laptop, with the job running in another terminal; reset first,
runbook section 10). It works from any folder, and refuses to start unless the
streaming job holds its stream's lock (D-41), i.e. is really running:
    python tools\\load_test.py
    python tools\\load_test.py --rates 26 80 160 --minutes 2     (a shorter run)
    python tools\\load_test.py --rates 400 500 --tag r3           (a later run: new ids)

Results (a later run adds rows; it never erases earlier ones):
    docs\\evidence\\05_load_test\\load_test_results.csv   one row per step, labelled with its run
    docs\\evidence\\05_load_test\\load_test_log.txt       everything printed, including the generator's output
    (The committed runs were renamed per run afterwards: load_test_run1_results.csv ... run7.
    They were recorded with an earlier version of this script that picked a step's
    files by a +-1 s time window instead of listing the folder; every step's
    files_written equals its files_loaded (except run 3, aborted because the job
    wasn't running), so no file was missed or double-counted.)

Assumptions and decisions (decisions log D-35 to D-37):
    - Each step uses its own cohort name (cohort_1_load_<rate>), so every event
      is new. Re-using cohort_1 would repeat ids, and duplicates are cheaper to
      process than new events, which would flatter the results.
    - A step's files are exactly the files that appear in landing while it runs
      (the folder is listed before and after), so no time window can include or
      miss a file by a second.
    - "Freshness broken" = 95% of a step's files NOT queryable within 30 s, the
      backlog taking more than 30 s to clear after the feed stopped, or no
      measurement at all (a missing figure is never counted as a pass).
    - "Generator ceiling" = it achieved less than 90% of the rate asked.
    - A short warm-up step runs first and is not recorded, so the first measured
      step doesn't pay for the job's start-up (first batch ~10 s).
    - Only the standard library and the docker CLI are used, so nothing needs installing.
"""
import argparse
import csv
import json
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------- settings
# Every path is absolute, built from this script's location, so the script
# behaves the same whichever folder it is started from.
ROOT = Path(__file__).resolve().parent.parent          # the project folder
LANDING = ROOT / "landing"
ARCHIVE = ROOT / "landing_archive"
EVIDENCE = ROOT / "docs" / "evidence" / "05_load_test"  # grouped evidence folder (docs/evidence/README.md)
GENERATOR = ROOT / "event_generator.py"
STREAM = "events_v1"                                   # the stream the load test measures (the default job)

# How every query reaches the database: psql inside the db container, run from
# the project folder so docker compose finds its compose file.
# -T: no terminal needed; -A -t: the bare value only, no headers or borders.
PSQL = ["docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart", "-At"]
LIMIT_S = 30                                 # Nana's freshness bar
GENERATOR_MIN_SHARE = 0.9                    # achieving under 90% of the asked rate = its ceiling
SETTLE_S = 15                                # pause between steps, so the job is idle at each start
DRAIN_TIMEOUT_S = 600                        # give up waiting for a backlog after 10 min
FILE_NAME = re.compile(r"events_\d{6}_\d{8}T\d{6}\.csv")   # the feed's file names, nothing else


class RunLog:
    """Prints each message with the time (UTC, like every other log) and keeps a copy in a file."""

    def __init__(self, path):
        # "a" = append: a second run adds to the log instead of overwriting the first
        self.file = open(path, "a", encoding="utf-8")

    def say(self, msg):
        line = f"{datetime.now(timezone.utc):%H:%M:%S} {msg}"
        print(line, flush=True)
        self.file.write(line + "\n")
        self.file.flush()

    def write(self, text):
        """Copy text (the generator's output) into the log without printing it."""
        self.file.write(text)


def sql(query):
    """Run one query in the database container and return its first row as a dict,
    by column name (empty dict if no row). The query is wrapped in row_to_json, so a
    NULL or a value containing a comma can never shift the columns."""
    wrapped = f"SELECT row_to_json(q) FROM ({query}) q"
    # check=True: if the query fails, stop with an error instead of carrying on with no data
    out = subprocess.run(PSQL + ["-c", wrapped], capture_output=True, text=True,
                         check=True, cwd=ROOT).stdout.strip()
    return json.loads(out.splitlines()[0]) if out else {}


def sql_names(names):
    """The step's file names as an SQL array literal. Only real feed names get in,
    so nothing typed into a file name can reach the query."""
    safe = [n for n in sorted(names) if FILE_NAME.fullmatch(n)]
    return "ARRAY[" + ",".join(f"'{n}'" for n in safe) + "]::text[]"


def spark_container():
    """The Spark container's id, which `docker stats` and `docker inspect` need."""
    return subprocess.run(["docker", "compose", "ps", "-q", "spark"], capture_output=True,
                          text=True, cwd=ROOT).stdout.strip()


def spark_limits():
    """The Spark container's real CPU and memory limits, read from Docker, not assumed."""
    try:
        out = subprocess.run(["docker", "inspect", "-f",
                              "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", spark_container()],
                             capture_output=True, text=True, timeout=30).stdout.split()
        cpus, mem = int(out[0]) / 1e9, int(out[1]) / 2**30   # nano-CPUs -> CPUs, bytes -> GiB
        return f"{cpus:g} CPUs / {mem:g} GiB"
    except (IndexError, ValueError, subprocess.SubprocessError):
        return "limits unknown"


def spark_usage():
    """The Spark container's CPU % and memory right now, from `docker stats`."""
    try:
        # one snapshot (--no-stream) printed as "CPU%,used / limit", e.g. "56.5%,1.26GiB / 4GiB"
        out = subprocess.run(["docker", "stats", "--no-stream", "--format",
                              "{{.CPUPerc}},{{.MemUsage}}", spark_container()],
                             capture_output=True, text=True, timeout=30).stdout.strip()
        cpu, mem = out.split(",", 1)
        return cpu, mem.split("/")[0].strip()    # keep "used", drop "/ limit"
    except (ValueError, subprocess.SubprocessError):   # stats are a nice-to-have, never fatal
        return "n/a", "n/a"


def landing_names():
    """Names of the feed files in landing right now."""
    return {f.name for f in LANDING.glob("events_*.csv")}


def job_is_running():
    """True if the streaming job holds its stream's lock (stream_events.py, D-41).
    Trying the lock from psql succeeds only when no job holds it; psql's session
    ends straight away, so the lock is never kept."""
    free = sql(f"SELECT pg_try_advisory_lock(hashtext('kloudkart-stream:{STREAM}')) AS free")
    return free.get("free") is False


def run_step(log, rate, minutes, tag, archive_label):
    """Run one rate step from start to finish and return its row of results."""
    # A new cohort name per step, so every event is new (D-35). :g prints 26.0 as "26".
    # The run's tag is added too: repeating a rate in a later run would otherwise
    # re-send the same ids, which are cheaper to process and flatter the result.
    cohort = f"cohort_1_load_{rate:g}" + (f"_{tag}" if tag else "")
    log.say(f"--- step {rate:g} events/s for {minutes:g} min (cohort {cohort})")
    before = landing_names()
    # The generator's output goes to a file, not a pipe: a full pipe would pause
    # the generator and distort the rate being measured.
    gen_out = EVIDENCE / "load_test_generator.tmp"
    with open(gen_out, "w", encoding="utf-8") as fh:
        gen = subprocess.Popen([sys.executable, str(GENERATOR), "--cohort", cohort,
                                "--out", str(LANDING), "--rate", str(rate),
                                "--minutes", str(minutes)],
                               stdout=fh, stderr=subprocess.STDOUT, cwd=ROOT)
        # Sample the Spark container's CPU and memory halfway through the step.
        time.sleep(minutes * 60 / 2)
        cpu, mem = spark_usage()
        gen.wait()
    t1 = time.time()
    out = gen_out.read_text(encoding="utf-8")
    gen_out.unlink()
    log.write(out)
    # The generator's own measurement, from its last line: "achieved 400 events/s ..."
    # (commas removed, so "1,234" reads as 1234)
    found = re.search(r"achieved ([\d,.]+) events/s", out)
    if not found:                                # the generator failed: say so, with its output
        sys.exit(f"the generator did not report a rate; its output is in {EVIDENCE / 'load_test_log.txt'}")
    achieved = float(found.group(1).replace(",", ""))

    # This step's files: exactly the ones that appeared in landing while it ran.
    names = landing_names() - before
    in_step = f"stream_name = '{STREAM}' AND source_file = ANY({sql_names(names)})"

    # Wait until every one of them has been loaded, or give up.
    while True:
        loaded = sql(f"SELECT count(*) AS n FROM ingest_files WHERE {in_step}")["n"]
        if loaded >= len(names) or time.time() - t1 > DRAIN_TIMEOUT_S:
            break
        time.sleep(5)

    # Times for this step's files: landed -> queryable, in seconds.
    # extract(epoch ...) turns the gap between two times into a number of seconds.
    lag = "extract(epoch FROM queryable_at - landed_at)"
    # One query returns: files, events, median, 95th percentile and max lag,
    # and when the last file became queryable (as seconds, to compare with t1).
    m = sql(f"SELECT count(*) AS files, coalesce(sum(rows_total), 0) AS events, "
            f"round(percentile_cont(0.5) WITHIN GROUP (ORDER BY {lag})::numeric, 1) AS med, "
            f"round(percentile_cont(0.95) WITHIN GROUP (ORDER BY {lag})::numeric, 1) AS p95, "
            f"round(max({lag})::numeric, 1) AS max, "
            f"extract(epoch FROM max(queryable_at)) AS last_q "
            f"FROM ingest_files WHERE {in_step}")
    # Seconds the backlog took to clear after the feed stopped; 0 if it was
    # already clear (at low rates the last file is loaded before the feed ends).
    # None when nothing loaded at all: that counts as broken below, never as a pass.
    drain = max(0.0, round(m["last_q"] - t1, 1)) if m["last_q"] is not None else None
    # Batches that committed this step's files, and the biggest of them.
    b = sql(f"SELECT count(*) AS batches, coalesce(max(rows_total), 0) AS max_rows FROM batch_log "
            f"WHERE stream_name = '{STREAM}' AND batch_id IN "
            f"(SELECT batch_id FROM ingest_files WHERE {in_step})")

    # Did every file the step wrote get loaded?
    complete = m["files"] >= len(names)

    # Move this step's files out of landing (kept for evidence), so the next
    # step starts with an empty folder. Only once all are loaded: moving a file
    # the job hasn't read yet would make the job fail. The folder is named after
    # the run, so a later run can never overwrite or mix with an earlier one.
    if complete:
        dest = ARCHIVE / f"{archive_label}_step_{rate:g}"
        dest.mkdir(parents=True, exist_ok=True)
        for name in names:
            shutil.move(str(LANDING / name), str(dest / name))
    # The verdict rules (D-36). A missing measurement is broken, never fresh.
    broken = (not complete or m["p95"] is None or m["p95"] > LIMIT_S
              or drain is None or drain > LIMIT_S)
    ceiling = achieved < GENERATOR_MIN_SHARE * rate
    # One row of results; the keys become the CSV's column names.
    row = {"rate_asked": rate, "rate_achieved": achieved, "events": m["events"],
           "files_written": len(names), "files_loaded": m["files"],
           "latency_median_s": m["med"], "latency_p95_s": m["p95"], "latency_max_s": m["max"],
           "backlog_clear_s": drain, "batches": b["batches"], "max_rows_per_batch": b["max_rows"],
           "spark_cpu": cpu, "spark_mem": mem,
           "verdict": "BROKEN" if broken else ("GENERATOR CEILING" if ceiling else "fresh")}
    log.say("    " + ", ".join(f"{k}={v}" for k, v in row.items()))   # name=value, name=value, ...
    return row


def parse_args():
    """Command-line options: the rates to step through (one or more numbers),
    how long each step lasts, and a label for the run."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", type=float, nargs="+",
                    default=[26, 50, 80, 160, 400, 1000, 2000, 4000, 8000])
    ap.add_argument("--minutes", type=float, default=2)
    # A short label for this run, added to every cohort name: use a new one for
    # each run after the first, so repeated rates still send new events.
    ap.add_argument("--tag", default="")
    return ap.parse_args()


def preflight():
    """Stop before anything runs if the streaming job isn't running; otherwise no
    file would ever load and every step would just wait out its timeout."""
    if not job_is_running():
        sys.exit(f"The streaming job isn't running (nothing holds the {STREAM} lock). Start it first:\n"
                 "  docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py")


def write_result(path, row):
    """Append one step's row as soon as it finishes, so a stopped test still leaves
    its results and a later run adds to the file instead of erasing it."""
    new_file = not path.exists()                 # the header is written only when the file is new
    # newline="" stops Windows adding blank lines between CSV rows
    with open(path, "a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(row))
        if new_file:
            w.writeheader()
        w.writerow(row)


def main():
    args = parse_args()
    preflight()
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    log = RunLog(EVIDENCE / "load_test_log.txt")
    started = datetime.now(timezone.utc)
    run_id = f"{started:%Y-%m-%d %H:%M UTC}"                         # labels this run's rows
    archive_label = f"{started:%Y%m%dT%H%M}" + (f"_{args.tag}" if args.tag else "")
    log.say(f"load test started {run_id}: rates {args.rates}, {args.minutes:g} min each. "
            f"Spark container: {spark_limits()}.")

    # Warm-up, not recorded: the job's first batches after a start are slow
    # (query compiled, connections opened, caches empty). Without this, the
    # first measured step pays for it. Seen 16 Dec: 320/s broke as the first
    # step after a restart, but passed when it came after another step.
    log.say("--- warm-up: 26 events/s for 0.5 min (not recorded)")
    run_step(log, 26, 0.5, f"warmup{args.tag}", archive_label + "_warmup")

    results = EVIDENCE / "load_test_results.csv"
    for rate in args.rates:
        row = {"run": run_id, "tag": args.tag, **run_step(log, rate, args.minutes, args.tag, archive_label)}
        write_result(results, row)
        if row["verdict"] != "fresh":
            log.say(f"stopping: {row['verdict']} at {rate:g} events/s")
            break
        time.sleep(SETTLE_S)
    log.say(f"load test finished: {results.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
