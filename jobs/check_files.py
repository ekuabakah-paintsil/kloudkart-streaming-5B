"""
check_files.py - finds files the job read while they were still being written (F-16),
and re-delivers them so their missing rows are loaded.

What it does:
    Spark records each file's size at the moment it read it (ingest_files.file_size).
    If the file on disk is now BIGGER, Spark read it mid-copy, and the rows
    written after that point were never loaded. This script lists every such file.
    With --repair it drops a full copy of each under a new name. Spark loads
    the copy as a new file: the rows already stored come out as duplicates
    (ADR-002) and only the missing rows are added, so nothing is double-counted.

How to run (inside the Spark container, where the landing folder and PG* variables are):
    docker compose exec spark python3 /opt/kloudkart/jobs/check_files.py
    docker compose exec spark python3 /opt/kloudkart/jobs/check_files.py --repair

Assumptions:
    - A file only ever grows while it is being written; a file smaller than
      recorded is reported but never repaired (that would need a person).
    - The copy is named events_<same number>_repair_<time>.csv. It still matches
      the job's events_*.csv filter, and the original name stays traceable.
"""
import os
import shutil
import sys
import time

import psycopg

LANDING = os.environ["LANDING_DIR"]
STREAM = os.environ.get("STREAM_NAME", "events_v1")


def file_number(name):
    """The feed's file number: events_000123_... -> 000123 (repair copies keep it)."""
    return name.split("_")[1]


def main(repair):
    # Size of every file as Spark read it.
    with psycopg.connect() as db:                  # connection details from PG* variables
        read_sizes = dict(db.execute(
            "SELECT source_file, file_size FROM ingest_files WHERE stream_name = %s",
            (STREAM,)).fetchall())

    # File numbers that already have a loaded repair copy (events_<n>_repair_...),
    # so a file repaired earlier isn't reported again.
    repaired = {file_number(n) for n in read_sizes if "_repair_" in n}

    # Compare with the size of each file now.
    grew, shrank, done = [], [], []
    for name, size_read in sorted(read_sizes.items()):
        path = os.path.join(LANDING, name)
        if not os.path.exists(path):
            continue                               # archived or removed: nothing to compare
        size_now = os.path.getsize(path)
        if size_now > size_read and file_number(name) in repaired:
            done.append(name)                      # partial read, already re-delivered
        elif size_now > size_read:
            grew.append((name, size_read, size_now))
        elif size_now < size_read:
            shrank.append((name, size_read, size_now))

    print(f"checked {len(read_sizes)} loaded files in {LANDING} (stream {STREAM})")
    for name in done:
        print(f"  REPAIRED      {name}: was read partly; its repair copy has been loaded")
    for name, before, now in grew:
        print(f"  PARTIAL READ  {name}: read at {before} bytes, now {now} bytes")
    for name, before, now in shrank:
        print(f"  SMALLER NOW   {name}: read at {before} bytes, now {now} bytes (needs a person)")
    if not grew and not shrank:
        print("  no file is waiting for repair")
        return

    if repair:
        for name, _, _ in grew:
            seq = file_number(name)                # keeps the original file number visible
            new = f"events_{seq}_repair_{time.strftime('%Y%m%dT%H%M%S')}.csv"
            # Write under a hidden name first (Spark ignores names starting with "."),
            # then rename in one step, so the copy can never itself be read half-written.
            tmp = os.path.join(LANDING, f".{new}.partial")
            shutil.copyfile(os.path.join(LANDING, name), tmp)
            os.rename(tmp, os.path.join(LANDING, new))
            print(f"  REDELIVERED   {name} -> {new}")
            time.sleep(1)                          # distinct timestamps in the names
    else:
        print("run again with --repair to re-deliver the files listed as PARTIAL READ")


if __name__ == "__main__":
    main("--repair" in sys.argv[1:])
