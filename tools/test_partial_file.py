"""
test_partial_file.py - re-creates F-16 on purpose: a file the job reads while it
is still being copied into the landing folder.

What it does:
    1. Takes a file from the diagnosis folder (landing_diag) and gives every
       event a new id starting with "t16-", so none of them exist in the database yet.
    2. Writes the FIRST HALF of it into the landing folder under its real name.
    3. Waits long enough for the job's 5-second trigger to read that half.
    4. Appends the SECOND HALF, the way a slow copy would finish.
    Afterwards the job has loaded only the first half: exactly the F-16 risk.

How to run (on the laptop, with the job running; works from any folder):
    python tools\\test_partial_file.py

Then prove and repair it (see runbook section 7a):
    docker compose exec spark python3 /opt/kloudkart/jobs/check_files.py
    docker compose exec spark python3 /opt/kloudkart/jobs/check_files.py --repair

Assumptions:
    - landing_diag holds the diagnosis run (data_findings.md).
    - File numbers from 900001 up are far above anything the feed writes. Each
      run takes the first one not already in landing, so a rerun can't collide
      with an earlier test file or its repair copy.
    - Only the event_id field (the first column) is changed: e-18d8... becomes
      t16-<run time>-18d8..., so every run's ids are new, and all of them are
      found with LIKE 't16-%'.
"""
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent          # the project folder
LANDING = ROOT / "landing"
WAIT_S = 12            # more than two 5-second triggers, so the job reads the half
FIRST_TEST_NUMBER = 900001


def free_file_number():
    """The first test file number from 900001 up with no file in landing yet."""
    n = FIRST_TEST_NUMBER
    while any(LANDING.glob(f"events_{n}_*.csv")):    # taken by an earlier run or its repair copy
        n += 1
    return n


def new_id(line, stamp):
    """The same row with a new event_id: only the first field changes, never any other text."""
    event_id, rest = line.split(",", 1)
    return f"t16-{stamp}-{event_id.removeprefix('e-')},{rest}"


def main():
    diag_files = sorted((ROOT / "landing_diag").glob("events_*.csv"))
    if len(diag_files) <= 10:
        raise SystemExit("landing_diag has no diagnosis run: run README step 1 first")
    source = diag_files[10]                # the 11th file: any normal diagnosis file will do
    stamp = time.strftime("%Y%m%dT%H%M%S")
    target = LANDING / f"events_{free_file_number()}_{stamp}.csv"

    # New ids, so every row is a genuinely new event. The header line is kept as it is.
    lines = source.read_text(encoding="utf-8").splitlines(keepends=True)
    lines = [ln if ln.startswith("event_id,") else new_id(ln, stamp) for ln in lines]
    half = len(lines) // 2
    data_rows = sum(1 for ln in lines if not ln.startswith("event_id,"))

    # Write the first half under the real name: the file now "exists" but is incomplete.
    with target.open("w", encoding="utf-8", newline="") as fh:
        fh.writelines(lines[:half])
    print(f"wrote first {half} of {len(lines)} lines to {target.name}; waiting {WAIT_S} s")
    time.sleep(WAIT_S)

    # Finish the copy.
    with target.open("a", encoding="utf-8", newline="") as fh:
        fh.writelines(lines[half:])
    print(f"appended the rest. The file holds {data_rows} events with ids starting 't16-{stamp}-'.")
    print("Check how many were loaded:")
    print('  docker compose exec db psql -U kloudkart -d kloudkart -c '
          f'"SELECT count(*) FROM raw_events WHERE event_id LIKE \'t16-{stamp}-%\';"')


if __name__ == "__main__":
    main()
