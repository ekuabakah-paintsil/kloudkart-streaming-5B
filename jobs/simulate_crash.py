"""
simulate_crash.py - kills the running streaming job abruptly, the way a crash would.

What it does:
    Finds the Python process running stream_events.py inside this container
    and kills it with SIGKILL: no clean shutdown, nothing gets to finish.
    With --during-write it first waits until a batch is being written (rows
    appear in stage_events), so the kill lands mid-write, as in Drill 1.

How to run:
    automatic-restart mode:  docker compose exec pipeline python3 /opt/kloudkart/jobs/simulate_crash.py --during-write
    manual mode:             docker compose exec spark python3 /opt/kloudkart/jobs/simulate_crash.py --during-write

What should happen next:
    automatic mode - Docker restarts the job by itself within seconds
    manual mode    - the job's terminal shows it died; restart it (runbook section 6)
    Either way the restarted job re-runs the unfinished batch, and the checks
    (tools/check_db.sql) show nothing lost and nothing counted twice.
"""
import os
import signal
import sys
import time

import psycopg


def job_pids():
    """Process ids of Python processes running stream_events.py (never this script)."""
    pids = []
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            # /proc/<pid>/cmdline holds the command line, with NUL bytes between words
            cmd = open(f"/proc/{pid}/cmdline", "rb").read().split(b"\0")
        except OSError:
            continue                               # process ended while we looked
        if cmd and b"python" in cmd[0] and any(b"stream_events.py" in c for c in cmd):
            pids.append(int(pid))
    return pids


WAIT_TIMEOUT_S = 180                               # give up if no batch starts writing in 3 minutes


def wait_for_write(timeout=WAIT_TIMEOUT_S):
    """Wait until a batch is being staged, so the kill lands in the middle of a write."""
    deadline = time.time() + timeout
    with psycopg.connect(autocommit=True) as db:   # connection details from PG* variables
        while time.time() < deadline:
            if db.execute("SELECT count(*) FROM stage_events").fetchone()[0] > 0:
                return True
            time.sleep(0.05)                       # check 20 times a second
    return False


if __name__ == "__main__":
    pids = job_pids()
    if not pids:
        sys.exit("no running stream_events.py job found in this container")
    if "--during-write" in sys.argv[1:]:
        print("waiting for a batch to start writing (needs files landing) ...", flush=True)
        if not wait_for_write():
            sys.exit(f"no batch started writing within {WAIT_TIMEOUT_S} s: is the feed running?")
    for pid in pids:
        os.kill(pid, signal.SIGKILL)               # no warning, no clean-up: a crash
    print(f"{time.strftime('%H:%M:%S')} killed job process(es) {pids} with SIGKILL", flush=True)
