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
    - The file number 900001 is far above anything the feed writes, so it can't collide.
    - The feed's event ids start with "e-", so "t16-" makes every id new.
"""
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent          # the project folder
DIAG_FILES = sorted((ROOT / "landing_diag").glob("events_*.csv"))
if len(DIAG_FILES) <= 10:
    raise SystemExit("landing_diag has no diagnosis run: run README step 1 first")
SOURCE = DIAG_FILES[10]                    # the 11th file: any normal diagnosis file will do
TARGET = ROOT / "landing" / f"events_900001_{time.strftime('%Y%m%dT%H%M%S')}.csv"
WAIT_S = 12            # more than two 5-second triggers, so the job reads the half

# New ids, so every row is a genuinely new event: e-18d8... becomes t16-18d8...
lines = SOURCE.read_text(encoding="utf-8").splitlines(keepends=True)
lines = [ln.replace("e-", "t16-", 1) if not ln.startswith("event_id,") else ln
         for ln in lines]
half = len(lines) // 2
data_rows = sum(1 for ln in lines if not ln.startswith("event_id,"))

# Write the first half under the real name: the file now "exists" but is incomplete.
with TARGET.open("w", encoding="utf-8", newline="") as fh:
    fh.writelines(lines[:half])
print(f"wrote first {half} of {len(lines)} lines to {TARGET.name}; waiting {WAIT_S} s")
time.sleep(WAIT_S)

# Finish the copy.
with TARGET.open("a", encoding="utf-8", newline="") as fh:
    fh.writelines(lines[half:])
print(f"appended the rest. The file holds {data_rows} events with ids starting 't16-'.")
print("Check how many were loaded:")
print('  docker compose exec db psql -U kloudkart -d kloudkart -c '
      '"SELECT count(*) FROM raw_events WHERE event_id LIKE \'t16-%\';"')
