"""
test_out_of_order.py - delivers a feed's files to the landing folder in a scrambled order,
to prove the pipeline doesn't depend on files arriving in sequence.

What it does:
    Takes the files the feed simulator wrote into a holding folder (which the job
    doesn't watch) and moves them into landing:
        1. every odd-numbered file, in order  (the even ones are "held back")
        2. then the held-back even files, NEWEST FIRST
    So older files keep arriving after newer ones, as in a hiccuping feed.
    One file per second, so the job sees them across many micro-batches.

How to run (on the laptop, with the job running; reset first, runbook section 10).
Works from any folder: paths are taken from the project folder.
    python event_generator.py --cohort cohort_1 --out .\\holding --minutes 2
    python tools\\test_out_of_order.py

Assumptions:
    - Each file's modification time is set to the moment it is delivered, so
      "landed" means "arrived in landing", as it would in production. Otherwise
      the file would keep the time it was written to holding.
    - Moving within the same disk is a single rename, so the job never sees a
      half-moved file.
"""
import os
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent          # the project folder
HOLDING, LANDING = ROOT / "holding", ROOT / "landing"


def file_number(f):
    """The feed's file number: events_000123_... -> 123."""
    return int(f.name.split("_")[1])


def main():
    files = sorted(HOLDING.glob("events_*.csv"))
    if not files:
        raise SystemExit(f"no events_*.csv files in {HOLDING}: run the generator into it first")
    odd = [f for f in files if file_number(f) % 2 == 1]
    even = [f for f in files if file_number(f) % 2 == 0]
    order = odd + even[::-1]               # odd in order, then even newest-first

    print(f"delivering {len(order)} files out of order: {len(odd)} odd in order, "
          f"then {len(even)} even newest-first")
    for i, f in enumerate(order, 1):
        os.utime(f)                        # "landed" = now, set BEFORE the file appears in landing
        os.replace(f, LANDING / f.name)    # one-step move: never seen half-moved
        if i <= 3 or i == len(odd) + 1 or i == len(order):
            print(f"  {i:>3}. {f.name}")
        time.sleep(1)
    print("done. Delivery order is recorded in ingest_files (queryable_at) for the checks.")


if __name__ == "__main__":
    main()
