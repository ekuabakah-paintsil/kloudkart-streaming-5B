# Data Findings: Kloud Kart Live Shopper Feed

**Author:** Ekua Micah Abakah-Paintsil
**Lab:** DE05 Module 5B, Live Shopper Activity
**Feed:** `event_generator.py --cohort cohort_1`, one 20-minute run, then one `--replay`
**Evidence:** `docs/evidence/profile_landing_diag.txt` and `.csv` (counts),
`docs/evidence/landing_diag_files.csv` (every file with its Windows timestamp)

## Summary for Nana

If the feed were loaded as it arrives, the day's purchase figure would be wrong
in both directions at once. Copies of the same purchase would be counted twice,
some prices are in pesewas but treated as cedis, and almost half of all
purchases are spelt in ways a simple count would miss. In this 20-minute sample,
adding up every purchase row as written gives **GHS 8,736,515.37**. The 860
purchases that survive every check are worth **GHS 1,882,181.56**. The first
figure is **4.6 times** the second.

Every problem below is countable, and the pipeline handles each one: rows are
fixed by a stated rule, set aside with a reason, or dropped as a proven copy.
Nothing is lost silently.

## How the diagnosis was done

1. The feed ran for its default 20 minutes into a separate folder,
   `landing_diag`, so the evidence would stay fixed (decisions log D-05, D-06).
   The generator reported **399 files and 31,538 rows**, 11:40:44 to 12:00:43.
2. Last month's outage was re-created with `--replay`. It re-uploaded the most
   recent **199 files** (`000202`–`000400`) under new names. Those files hold
   **15,899 rows**, according to the generator's own per-file counts.
3. `tools/profile_feed.py` read every file and counted every value. It uses
   standard Python, separate from the Spark job (D-07). Each data row was put
   into exactly one bucket, decided by its first problem (D-08).

## Reconciliation: every row accounted for

| Check | Count | Adds up? |
|---|---:|---|
| Files: original run + re-upload | 399 + 199 = **598** | Profile counted 598 ✓ |
| Rows: original run + re-upload | 31,538 + 15,899 = **47,437** | Profile read 47,437 ✓ |
| Header lines (not data) | 587 | 598 files − 11 with no header ✓ |
| Re-uploaded files byte-identical to an earlier file | **199** | = files re-uploaded ✓ |

**Every data row in exactly one bucket** (first problem wins):

| # | Bucket | Rows | Share |
|---|---|---:|---:|
| 1 | Malformed: too few fields | 116 | 0.24% |
| 2 | Duplicate: exact copy of an earlier row | 16,041 | 33.82% |
| 3 | Duplicate id: same event_id, different content | 152 | 0.32% |
| 4 | event_time blank or unparseable | 88 | 0.19% |
| 5 | unit_price blank or not a number | 198 | 0.42% |
| 6 | quantity zero or negative | 172 | 0.36% |
| 7 | product_id blank or not in catalogue | 213 | 0.45% |
| 8 | session_id blank | 125 | 0.26% |
| 9 | Usable (may still need normalising) | 30,332 | 63.94% |
| | **Total** | **47,437** | = rows read ✓ |

**Purchases reconcile the same way.** Purchase rows by bucket:
455 + 1 + 2 + 7 + 6 + 5 + 1 + 860 = **1,337**. That equals the 1,337 rows
spelt as any form of purchase (710 + 218 + 210 + 199) ✓.

A row can have more than one problem. The bucket shows its first one; the
per-problem counts in each finding below count every row with that problem.
That is why some findings are larger than their bucket.

## Findings ranked by danger to revenue

Value figures are purchase value (quantity × unit price) in this 20-minute sample.

| Rank | ID | Problem | Category | Rows | Effect on Nana's numbers if uncaught |
|---:|---|---|---|---:|---|
| 1 | F-01 | Pesewa prices labelled `GHp` | Wrong unit | 542 | Clean purchase value inflated by **GHS 3,229,028.55**: reported as 2.7× the truth |
| 2 | F-02 | Duplicate rows: re-upload and repeats | Duplication | 16,041 | **455 purchases worth GHS 890,784.40 counted twice**: purchases +53%, revenue +47% |
| 3 | F-03 | Event-type spelling variants | Vocabulary | 23,311 | Counting only the standard spelling **misses 47% of purchases**, 41% of cart adds and 51% of views |
| 4 | F-04 | Late and very late events | Timeliness | 1,028 first copies late by more than 2 min | Sales land in the wrong window or day, so a daily total closed early won't match Finance |
| 5 | F-05 | Files with no header line | Structure | 11 files | Each file's first event silently lost, or header lines read as data |
| 6 | F-06 | Same event_id reused for a different event | Duplication | 152 | Keeping one version discards a possibly real event (1 purchase, GHS 2,702.68) |
| 7 | F-07 | Zero or negative quantity | Invalid value | 268 | Subtracts **GHS 20,712.42** from revenue; can't be returns |
| 8 | F-08 | Unreadable prices | Invalid value | 292 | 7 purchases with no value; the "readable-looking" ones are fixed placeholders |
| 9 | F-09 | Truncated rows | Structure | 116 | Missing price, currency, device or city: values shift or go blank |
| 10 | F-10 | Blank or unknown product_id | Completeness | 331 | Can't be placed in a category (5 purchases, GHS 5,880.35) |
| 11 | F-11 | Blank or unreadable event_time | Completeness | 130 | Can't be placed in time; 2 purchases, GHS 3,099.73 |
| 12 | F-12 | Category spelling variants | Vocabulary | 242 | Scoreboard shows 9 categories instead of 4; real categories undercounted |
| 13 | F-13 | Four event_time formats | Format | 9,499 not in the main format | A parser that knows one format loses 20% of rows; one format keeps minutes only |
| 14 | F-14 | Blank session_id | Completeness | 184 | Shopper journeys break; counts unaffected |
| 15 | F-15 | Extra `ab_variant` column | Structure | 10 files, 806 rows | A strict reader may reject or misalign these files |
| 16 | F-16 | Files that can be read half-written | Process | ~2% of files (from the simulator's code) | A file read mid-copy loses its tail; the rest arrives as a "new" file |
| 17 | F-17 | Re-running the feed repeats its events | Process | a whole run | Every earlier id comes back with a new time; counted naively, everything twice |

**Why this order.** It follows the size of the error in the money figure Finance
checks. F-01 is the largest error, and it happens every day without any outage.
F-02 is close behind, it is the error Nana fears most, and it grows with every
re-upload: a whole-day re-upload would double the day. F-02 is also the only
problem that inflates *counts* as well as value, so it corrupts the scoreboard
too. F-03 hides almost half of all purchases and cart adds. That would recreate
last month's phone-accessories blind spot, where cart adds went unseen.

## Findings in detail

### F-01 Pesewa prices labelled `GHp` (rank 1)
- **What:** 542 rows (1.1%) have currency `GHp`, with the price in pesewas:
  100 times the cedi price.
- **How detected:** The currency count shows two currencies. For 533 of the 542
  rows, the price is within 1% of exactly 100 times the same product's usual
  `GHS` price. The other 9 have a second problem (an unreadable price or an
  unknown product), so the check couldn't run on them.
- **Effect if uncaught:** The clean purchases are worth GHS 5,111,210.11 as
  written, of which GHS 3,261,645.00 comes from `GHp` rows. Their true value is
  GHS 32,616.45, so the total is overstated by **GHS 3,229,028.55**: 2.7× the
  real figure of GHS 1,882,181.56.
- **Handling:** Convert by rule (price ÷ 100, currency set to GHS). Keep the
  original values in the raw record, so the change can be checked.

### F-02 Duplicate rows: the re-upload and repeats within the feed (rank 2)
- **What:** 16,041 rows are exact copies of an earlier row (same event_id, same content).
- **How detected:** The event_id was compared with every earlier row; the
  content was compared with the first copy's. At file level, 199 files have
  byte-identical content to an earlier file under a different name.
- **Where they come from:** The re-upload added 15,899 rows. At least
  **142** exact copies (16,041 − 15,899) come from the normal feed itself:
  rows repeated inside a batch, with no outage involved.
- **Effect if uncaught:** 455 duplicate purchase rows. As written they're worth
  GHS 3,628,687.81; after the F-01 conversion they're worth **GHS 890,784.40**.
  Against the 860 real purchases, that's **+53% purchases and +47% revenue**,
  and every per-category scoreboard count is inflated the same way.
- **Handling:** The event_id is the identity of an event, not the file name.
  The re-upload has new file names, so de-duplicating by file would miss all
  of it. A copy is written once and never counted twice, in raw events and in
  the scoreboard. (ADR on duplicate safety.)

### F-03 Event-type spelling variants (rank 3)
- **What:** Three actions are written eleven ways.

| Action | Spellings (rows) | Total | Missed by counting the standard spelling only |
|---|---|---:|---:|
| View | view 19,637 · product_view 6,743 · View 6,709 · PAGE_VIEW 6,689 | 39,778 | 20,141 (51%) |
| Cart add | add_to_cart 3,663 · cart_add 1,317 · AddToCart 1,226 | 6,206 | 2,543 (41%) |
| Purchase | purchase 710 · PURCHASE 218 · Purchase 210 · checkout 199 | 1,337 | 627 (47%) |

- **How detected:** A count of every distinct `event_type` value.
- **Effect if uncaught:** Every funnel number is too low by 41 to 51%, unevenly.
  The cart-to-purchase ratio, the signal Nana needed during the last flash
  sale, would be wrong.
- **Handling:** Map all eleven spellings to `view`, `add_to_cart` and
  `purchase`. Quarantine any new, unknown spelling instead of guessing.
  `checkout` is treated as a purchase, meaning a completed checkout. This is
  an assumption, recorded in the decisions log.

### F-04 Late and very late events (rank 4)
- **What:** The delay between an event happening and its file being written,
  first copies only (31,040 rows with a readable time):

| Delay | Rows | Share |
|---|---:|---:|
| Up to 30 s | 29,620 | 95.4% |
| 30 s – 2 min | 392 | 1.3% |
| 2 – 30 min | 900 | 2.9% |
| 30 min – 3 h | 8 | 0.03% |
| Over 3 h | 120 | 0.39% |

- **How detected:** The file name's write time minus the event time.
- **Note:** The 30 s – 2 min band is consistent with the minute-only time
  format (F-13): it drops up to 59 seconds, so on-time events written in it
  look later than they are.
- **Effect if uncaught:** Late events still belong to their own time. Counted
  by arrival, they land in the wrong scoreboard minute. Events over 3 hours
  late can belong to the previous day, so a daily total closed at midnight
  would miss them and disagree with Finance. Dropping late events outright
  would lose real sales.
- **Handling:** The late-data threshold is set and defended in the late-data
  ADR. Raw events are always kept and dated by event time, so the daily total
  stays exact however late an event arrives.

### F-05 Files with no header line (rank 5)
- **What:** 11 of 598 files start straight with data.
- **How detected:** The first line of each file was checked for `event_id`.
- **Effect if uncaught:** A reader told "every file has a header" throws away
  each of these files' first event without a trace: 11 events in this sample,
  any of them possibly a purchase. A reader told "no file has a header" turns
  587 header lines into junk rows.
- **Handling:** Read with no header assumption, and drop only rows whose
  event_id is literally `event_id`. That treats both kinds of file correctly.

### F-06 Same event_id reused for a different event (rank 6)
- **What:** 152 rows carry an event_id already used by an earlier event, but
  their content is different.
- **How detected:** Same event_id, but different content from the first copy.
- **Effect if uncaught:** It's either a corrupted copy or a real event with a
  wrong id. Counting both risks double-counting; silently keeping only the
  first risks losing a real event (1 purchase, GHS 2,702.68 here).
- **Handling:** The first copy is kept, so the id stays unique and nothing is
  counted twice. The conflicting copy goes to quarantine with its reason, so
  it can be reviewed rather than lost.

### F-07 Zero or negative quantity (rank 7)
- **What:** 268 rows: −1 (100 rows), −2 (93), 0 (75).
- **How detected:** Quantity count; normal values are 1 to 5.
- **Why these aren't returns:** Only 6 of the 172 rows bucketed here are
  purchases. The other 166 are views and cart adds, where a negative quantity
  means nothing.
- **Effect if uncaught:** Takes GHS 20,712.42 off revenue in this sample.
- **Handling:** Quarantine.

### F-08 Unreadable prices (rank 8)
- **What:** 292 rows: `GHS 240.00` (74), blank (64), `1,240.00` (56), `null` (51), `N/A` (47).
- **How detected:** Prices that don't convert to a number, listed by value.
- **Why the readable-looking ones aren't rescued:** `GHS 240.00` and
  `1,240.00` are each one fixed value, repeated 74 and 56 times, while real
  prices vary by product. They read as placeholders, not prices, so stripping
  the text would most likely produce a wrong price.
- **Effect if uncaught:** 7 purchases with no value; a crash if parsed strictly.
- **Handling:** Quarantine.

### F-09 Truncated rows (rank 9)
- **What:** 116 rows have 4 to 11 fields instead of 12 (19 rows with 4 fields,
  15 with 5, … 8 with 11).
- **How detected:** Field count per row.
- **Effect if uncaught:** The trailing fields (price, currency, device, city)
  are missing. A permissive reader fills them with blanks; a strict one fails
  the whole file.
- **Handling:** Quarantine the row with its original text. The rest of the
  file loads normally.

### F-10 Blank or unknown product_id (rank 10)
- **What:** 189 blank and 142 outside the catalogue. The catalogue is the 26
  ids 9001–9026, the ids common enough to be real products (D-08).
- **How detected:** The product_id count against the catalogue.
- **Effect if uncaught:** The event can't be placed in a category, so the
  scoreboard can't count it (5 purchases, GHS 5,880.35).
- **Handling:** Quarantine.

### F-11 Blank or unreadable event_time (rank 11)
- **What:** 101 unreadable and 29 blank (130 rows; 88 of them have this as
  their first problem).
- **How detected:** None of the four known formats parse the value.
- **Effect if uncaught:** The event has no minute or day, so it can't be
  scoreboarded or included in the daily total (2 purchases, GHS 3,099.73).
- **Handling:** Quarantine. The time the file arrived is not used as a
  substitute, because that would invent a time.

### F-12 Category spelling variants (rank 12)
- **What:** 242 rows (0.5%): `phones & accessories` 57, `Phones and accessories`
  53, `Groceries ` with a trailing space 49, `fashion` 44, `PHONES AND ACCESSORIES` 39.
- **How detected:** A count of every distinct category value.
- **Effect if uncaught:** The per-category scoreboard shows 9 categories
  instead of 4, and the real four are slightly undercounted.
- **Handling:** Trim spaces, ignore case, and treat `&` as "and", which maps
  every variant to one of the four categories. Quarantine any value that still
  doesn't match.

### F-13 Four event_time formats (rank 13)
- **What:** `YYYY-MM-DD HH:MM:SS` 37,692 rows · ISO 8601 with `+00:00` 6,123 ·
  epoch milliseconds 2,600 · `DD/MM/YYYY HH:MM` 776.
- **How detected:** Each value was tried against each format.
- **Effect if uncaught:** A parser that knows only the main format would lose
  9,499 rows (20%). `DD/MM/YYYY HH:MM` keeps minutes only, so up to 59 seconds
  are lost. On days 1 to 12 of a month it can also be misread as month/day:
  "03/04" could be 3 April or 4 March. None were ambiguous in this sample,
  because it ran on the 15th, but it will happen on other days.
- **Handling:** Parse all four explicitly, with day-first fixed for the
  slash format.

### F-14 Blank session_id (rank 14)
- **What:** 184 rows.
- **Effect if uncaught:** A shopper's view → cart → purchase journey can't be
  joined up for these events. Category counts are unaffected.
- **Handling:** Keep the event and flag it. Losing a real purchase would cost
  more than missing one link in a journey.

### F-15 Extra `ab_variant` column (rank 15)
- **What:** 10 files carry a 13th column, `ab_variant` (806 rows).
- **How detected:** The header check, and rows with 13 fields.
- **Effect if uncaught:** A reader with a fixed 12-column layout may reject
  the file or shift the columns.
- **Handling:** Read the first 12 columns by position and ignore any extra.
  This is an A/B test label, not an error, so it is noted rather than quarantined.

### F-16 Files that can be read half-written (rank 16)
- **What:** Most files are written under a hidden temporary name and appear
  under their real name in one step. The feed simulator's code shows that about
  2% are instead copied into place. For a moment, a half-written file exists
  under its real name.
- **How detected:** Reading the web team's simulator, which reproduces
  production. It can't be seen in the finished files. Demonstrated
  against the running pipeline.
- **Effect if uncaught:** A job that reads the file mid-copy loads only part
  of it. Spark then treats the rest as already processed, so those events are
  lost.
- **Handling:** Detected and repaired, not prevented. Spark records the
  size of every file it reads (`ingest_files.file_size`).
  `jobs/check_files.py` compares that with each file's size now. A file that
  grew was read mid-copy, and `--repair` re-delivers a full copy under a new
  name. The copy's already-stored rows come out as duplicates (ADR-002) and
  only the missing rows are loaded (runbook section 7a; decisions log D-33).
  Proven with `tools/test_partial_file.py`, which writes half a file, waits
  for the job to read it, then finishes it.

### F-17 Re-running the feed repeats its events (rank 17)
- **What:** The cohort name is the feed's only random seed, so a fresh run
  repeats the previous run's event IDs (decisions log D-03).
- **Effect if uncaught:** A restarted feed re-sends every earlier event id,
  each stamped with the *new* run's time, so it is not an exact copy. Loaded
  naively, every event would be counted twice.
- **Measured (alert demo, 15 Dec):** A 6-minute run started into the folder
  that already held run 1. The ~100 files that repeated run 1's ids added
  **0 events**; **7,675 rows were quarantined** as
  `F-06 event_id reused with different content`. Only the 1,545 genuinely
  new ids were loaded, and the scoreboard still matched a fresh recount
  (`docs/evidence/check_db_alert_demo.txt`).
- **Handling:** Nothing is double-counted (ADR-002). The repeats are
  quarantined, visible, not silently dropped. For clean test evidence, every
  fresh test run starts from an empty folder and empty tables (runbook section 10).

## Looked wrong, but isn't

| Observation | Why it's fine |
|---|---|
| File `000001` never exists; numbering starts at `000002` | The simulator adds one to its counter before writing its first file. No data is missing. |
| `customer_id` blank on 19,880 rows (42.0%) | Guest shoppers who aren't logged in. Their sessions continue normally and they do buy. |
| `Lagos` on 4,747 rows (10%) | A share in line with the other cities, consistent with the Nigeria pilot seen in the 5A history. Kept. |
| Cities with a comma, e.g. `"Tema, Greater Accra"` (110 rows) | The value is quoted, so the comma doesn't break the row. The region suffix is wrong on non-Accra cities, so the city is normalised to the text before the comma; it doesn't affect any count Nana uses. |
| Quantities from 2 to 5 | Normal multi-buys. All 47,053 rows with a quantity of 1 to 5 are treated as valid. |
| Event times a few seconds before their file's time | The normal gap between a shopper clicking and the file being written; 95.4% are within 30 s. |
| 13-column files | An A/B test label (F-15), not corruption. |

## What this diagnosis could not verify

- **Finance's actual figure.** No Finance file came with the lab, so
  "matches Finance" is proven here as "every purchase counted once, at the
  right price, on the right day". It is not compared with an external number.
- **Half-written reads (F-16)** were inferred from the simulator's code, then
  re-created on purpose against the running pipeline
  (`tools/test_partial_file.py`; evidence `docs/evidence/partial_file_test.txt`).
  Result: the job read 19 of the file's 40 rows; the repair loaded the 21
  it missed, and the 19 already handled came back as duplicates (38 loaded +
  2 quarantined = 40). How often partial reads happen naturally on this
  machine wasn't measured.
- **How late is "very late".** The profile groups everything over 3 hours
  together. The late-data ADR examines that group's spread.
