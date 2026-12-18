"""
profile_feed.py - the data diagnosis for Lab 5B (deliverable 1, data_findings.md).

What it does:
    Reads every shopper-event file in a landing folder, counts every kind of
    problem in it, and puts every data row into exactly one bucket. The buckets
    must add up to the number of rows read; that is how every row is reconciled.
    It also totals purchase value per bucket, so problems can be ranked by how
    much they would distort Nana's revenue.

How to run (from the project folder):
    python tools\\profile_feed.py .\\landing_diag
    python tools\\profile_feed.py .\\landing_diag docs\\evidence\\01_diagnosis\\profile_landing_diag.csv

    The optional second argument also saves every count as a CSV table
    (section, value, rows), as evidence that opens in Excel.

Why it is built this way:
    - Standard Python only, so it runs on the laptop with nothing to install.
    - Read-only: it never changes, moves or deletes a file it looks at.
    - Independent of the Spark job, so its counts can later be used to check
      that the job loaded the right number of rows.

Assumptions:
    - Files are read in sequence-number order. The first copy of an event is
      the one that counts; any later copy is a duplicate.
    - File names carry the writer's local clock time and event times are UTC.
      Ghana is UTC+0, so both use the same clock here.
    - The expected layout is the 12 columns in the brief. A 13th column
      (ab_variant) is reported but not treated as an error.
    - A product id is "in the catalogue" if it appears in at least 0.5% of rows.
      Real products show up constantly; a stray id shows up a handful of times.
"""
import csv
import hashlib
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

# The 12 columns the brief says every file should have, in this order.
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]

# File names look like events_000042_20261215T112008.csv, or
# events_000042_repair_20261216T090501.csv for a copy re-delivered by
# jobs/check_files.py (F-16). The two groups pull out the sequence number
# (000042) and the time it was written.
NAME_RE = re.compile(r"events_(\d{6})_(?:repair_)?(\d{8}T\d{6})\.csv$")

# A product id is in the catalogue if it appears in at least this share of rows.
CATALOGUE_MIN_SHARE = 0.005


def parse_time(s):
    """Try each time format the feed uses. Returns (time in UTC, format name),
    or (None, reason) when the value is blank or not a time at all."""
    s = s.strip()
    if not s:
        return None, "blank"

    # The three text formats seen in the feed, each with a readable label.
    formats = [("%Y-%m-%d %H:%M:%S", "YYYY-MM-DD HH:MM:SS"),
               ("%Y-%m-%dT%H:%M:%S%z", "ISO 8601 with offset"),
               ("%d/%m/%Y %H:%M", "DD/MM/YYYY HH:MM")]
    for fmt, label in formats:
        try:
            t = datetime.strptime(s, fmt)
            # A value with a time zone (+00:00) is converted to UTC, then the zone
            # label is dropped so every time can be compared with every other.
            if t.tzinfo is not None:
                t = t.astimezone(timezone.utc)
            return t.replace(tzinfo=None), label
        except ValueError:
            pass                         # not this format; try the next one

    # A 13-digit number is milliseconds since 1 Jan 1970 (epoch time).
    if s.isdigit() and len(s) == 13:
        t = datetime.fromtimestamp(int(s) / 1000, timezone.utc)
        return t.replace(tzinfo=None), "epoch milliseconds"
    return None, "unparseable"


def to_number(s):
    """The value as a number, or None if it isn't one ("N/A", "1,240.00", ...)."""
    try:
        return float(s)
    except ValueError:
        return None


def lateness_bucket(sec):
    """Name the band a delay falls in: seconds between the event happening and
    its file being written."""
    # File names only have whole seconds, so up to 1 second "early" is rounding.
    if sec < -1:
        return "in the future"
    for limit, label in [(30, "up to 30 s"), (120, "30 s-2 min"), (1800, "2-30 min"),
                         (3 * 3600, "30 min-3 h")]:
        if sec <= limit:
            return label
    return "over 3 h"


def main(folder, csv_path=None):
    # Every file, in sequence-number order, so first copies come before re-sends.
    files = sorted(Path(folder).glob("events_*.csv"),
                   key=lambda p: int(NAME_RE.search(p.name).group(1)))

    c = defaultdict(Counter)        # c["check name"]["value seen"] = number of rows
    seen = {}                       # event_id -> content of its first copy
    content_hash_first = {}         # fingerprint of a file's bytes -> first file with them
    partition = Counter()           # the reconciliation: each row counted in one bucket
    purchases = Counter()           # purchase rows and their value, per bucket
    rows_per_product = Counter()    # how often each product id appears
    rows = []                       # every data row, kept for the second pass
    seqs = []                       # every sequence number, to look for gaps

    # ---------- pass 1: the files ----------
    for f in files:
        seq, stamp = NAME_RE.search(f.name).groups()
        seqs.append(int(seq))
        raw = f.read_bytes()

        # A fingerprint of the whole file. Two files with the same fingerprint
        # have identical content: that is a re-upload under a new name.
        h = hashlib.sha256(raw).hexdigest()
        if h in content_hash_first:
            c["files"]["re-upload: same bytes as an earlier file"] += 1
        else:
            content_hash_first[h] = f.name

        # Split into rows and fields. The csv module respects quotes, so a city
        # like "Accra, Greater Accra" stays one field instead of breaking the row.
        lines = list(csv.reader(raw.decode("utf-8", "replace").splitlines()))

        # A file either starts with the header line or goes straight into data.
        if lines and lines[0][:1] == ["event_id"]:
            header = lines.pop(0)        # remove the header so only data rows remain
            c["files"]["with header"] += 1
            if header != HEADER:
                c["files"]["header has extra columns: " + ",".join(header[12:])] += 1
        else:
            header = None
            c["files"]["NO header line"] += 1

        file_time = datetime.strptime(stamp, "%Y%m%dT%H%M%S")
        for fields in lines:
            rows.append((f.name, file_time, header, fields))
            # count product ids now, to decide the catalogue before pass 2
            if fields[4:5] and fields[4].isdigit():
                rows_per_product[fields[4]] += 1

    c["files"]["total files"] = len(files)

    # Sequence numbers that should exist (1 up to the highest) but don't.
    gaps = sorted(set(range(1, max(seqs) + 1)) - set(seqs)) if seqs else []
    c["files"]["missing sequence numbers: " + (",".join(map(str, gaps)) or "none")] += 1

    # The catalogue: product ids common enough to be real products.
    catalogue = {p for p, n in rows_per_product.items() if n >= CATALOGUE_MIN_SHARE * len(rows)}

    # Each product's usual price in cedis, so a pesewa price (100x) can be
    # recognised by comparing against it.
    price_mode = defaultdict(Counter)
    for _, _, _, f in rows:
        if len(f) >= 12 and f[4] in catalogue and f[9] == "GHS" and to_number(f[8]):
            price_mode[f[4]][f[8]] += 1

    # ---------- pass 2: every data row ----------
    for name, file_time, header, f in rows:
        c["row width"][f"{len(f)} fields"] += 1

        # Fewer than 12 fields means the row was cut off: nothing in it can be trusted.
        if len(f) < 12:
            partition["1 malformed: too few fields"] += 1
            continue

        # Give each of the 12 fields a name (any 13th field, ab_variant, is ignored).
        eid, etime, sid, cust, pid, cat, etype, qty, price, cur, dev, city = f[:12]
        content = tuple(f[1:12])         # everything except the id, to compare copies

        # --- profile every value, whichever bucket the row ends up in ---
        t, fmt = parse_time(etime)
        c["event_time format"][fmt] += 1
        # 03/04/2026 could be 3 April or 4 March: ambiguous when the day is 12 or less.
        if fmt == "DD/MM/YYYY HH:MM" and int(etime[:2]) <= 12:
            c["event_time format"]["  of which day <= 12 (reads either way)"] += 1

        # Lateness = file time minus event time. Only first copies count: a
        # re-sent copy is late by design and would inflate the late bands.
        if t and eid not in seen:
            c["lateness vs file time"][lateness_bucket((file_time - t).total_seconds())] += 1

        c["event_type spelling"][etype] += 1
        c["category spelling"][cat] += 1
        c["currency"][cur] += 1
        c["device"][dev] += 1
        c["city"][city] += 1
        c["customer_id"]["blank (guest?)" if not cust else "present"] += 1
        c["session_id"]["blank" if not sid else "present"] += 1

        # Quantities of 1-5 are normal and grouped together; anything else is
        # shown as written so odd values stand out.
        q = to_number(qty)
        c["quantity"][qty if q is None or q <= 0 or q > 5 else "1-5"] += 1

        p = to_number(price)
        if p is None:
            c["unit_price unparseable"][price or "(blank)"] += 1

        # A GHp row is a pesewa price if it is ~100 times the product's usual cedi price.
        if cur == "GHp" and p and price_mode[pid]:
            usual = float(price_mode[pid].most_common(1)[0][0])
            if abs(p / usual - 100) < 1:             # within 1% of exactly 100 times
                c["currency"]["  GHp rows priced ~100x the GHS price"] += 1

        c["product_id"]["blank" if not pid else "in catalogue" if pid in catalogue
                        else "not in catalogue"] += 1

        # --- reconciliation: the row's first problem decides its bucket ---
        # Checked in this order so each row lands in one bucket only, and the
        # buckets add up to the total.
        if eid in seen:
            # Same id as an earlier row: an exact copy, or a different event
            # that reuses an old id.
            bucket = ("2 duplicate: exact copy of an earlier row" if seen[eid] == content
                      else "3 duplicate id: same event_id, different content")
        elif not t:
            bucket = "4 event_time blank or unparseable"
        elif p is None:
            bucket = "5 unit_price blank or not a number"
        elif q is None or q <= 0:
            bucket = "6 quantity zero or negative"
        elif pid not in catalogue:
            bucket = "7 product_id blank or not in catalogue"
        elif not sid:
            bucket = "8 session_id blank"
        else:
            bucket = "9 usable (may still need normalising)"
        seen.setdefault(eid, content)    # remember the first copy only
        partition[bucket] += 1

        # Purchases (any spelling) and their value, per bucket, to rank problems
        # by how much money they would add or remove.
        if etype.lower() in ("purchase", "checkout"):
            purchases[bucket + " | rows"] += 1
            if p is not None and q:
                purchases[bucket + " | value as written"] += round(p * q, 2)
                if cur == "GHp":
                    purchases[bucket + " | value as written, of which GHp (100x)"] += round(p * q, 2)

    # ---------- report ----------
    # Every line printed is also kept as (section, value, rows) for the CSV.
    table = []

    # One section per check, most common value first.
    for check in ["files", "row width", "event_time format", "lateness vs file time",
                  "event_type spelling", "category spelling", "currency",
                  "unit_price unparseable", "quantity", "product_id", "session_id",
                  "customer_id", "device", "city"]:
        print(f"\n== {check}")
        for value, n in sorted(c[check].items(), key=lambda kv: -kv[1]):
            print(f"  {n:>8}  {value}")
            table.append((check, value.strip(), n))

    print(f"\n== catalogue: {len(catalogue)} product ids, {min(catalogue)}-{max(catalogue)}")

    # The reconciliation: the two totals at the bottom must be equal.
    print("\n== RECONCILIATION: every data row in exactly one bucket")
    for bucket in sorted(partition):
        print(f"  {partition[bucket]:>8}  {bucket}")
        table.append(("reconciliation", bucket, partition[bucket]))
    table.append(("reconciliation", "TOTAL data rows", sum(partition.values())))
    table.append(("reconciliation", "rows read from files", len(rows)))
    print(f"  {sum(partition.values()):>8}  TOTAL data rows (header lines excluded)")
    print(f"  {len(rows):>8}  rows read from files  <- must equal the TOTAL above")

    print("\n== purchases by bucket (value = quantity x unit_price, as written)")
    for k in sorted(purchases):
        fmt = ",.0f" if k.endswith("| rows") else ",.2f"     # rows as whole numbers, money to 2 dp
        print(f"  {purchases[k]:>14{fmt}}  {k}")
        table.append(("purchases", k, round(purchases[k], 2)))

    # Optional: save every count as a table that opens in Excel.
    if csv_path:
        with open(csv_path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["section", "value", "rows"])
            w.writerows(table)
        print(f"\nsaved {len(table)} counts to {csv_path}")


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        sys.exit("usage: python tools\\profile_feed.py <landing folder> [counts.csv]")
    main(*sys.argv[1:])
