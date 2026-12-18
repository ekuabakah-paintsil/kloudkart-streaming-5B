# Data findings — Kloud Kart

**Author:** Ekua Micah Abakah-Paintsil
**Feed:** `event_generator.py --cohort cohort_1`, one 20-minute run, then one `--replay`
**Evidence:** `docs/evidence/01_diagnosis/` (`profile_landing_diag.txt` and `.csv` counts,
`landing_diag_files.csv` every file with its Windows timestamp)

## Summary

If the feed were loaded as it arrives, the day's purchase figure would be wrong
in both directions at once. Copies of the same purchase would be counted twice,
some prices are in pesewas but treated as cedis, and almost half of all
purchases are spelt in ways a simple count would miss. In this 20-minute sample,
adding up every purchase row as written gives **GHS 8,736,515.37**. The 860
purchases that survive every check are worth **GHS 1,882,181.56**. The first
figure is **4.6 times** the second.

I found **17 problems**. Every one is counted, and the pipeline handles each:
rows are fixed by a stated rule, set aside in quarantine with a reason, or
recognised as a proven copy. Nothing is lost silently, and every row
reconciles.

**How the diagnosis was done:**
1. The feed ran for its default 20 minutes into a separate folder,
   `landing_diag`, so the evidence would stay fixed (decisions log D-05, D-06).
   The generator reported **399 files and 31,538 rows**, 11:40:44 to 12:00:43.
2. Last month's outage was re-created with `--replay`. It re-uploaded the most
   recent **199 files** (`000202`–`000400`) under new names, holding
   **15,899 rows** by the generator's own per-file counts.
3. `tools/profile_feed.py` read every file and counted every value, in
   standard Python, separate from the Spark job (D-07). Each data row was put
   into exactly one bucket, decided by its first problem (D-08).

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Original 20-minute run (generator's count) | 31,538 | | 399 files |
| + Re-upload (`--replay`, generator's count) | 47,437 | +15,899 | 199 files re-sent under new names |
| Rows read by the profiler | 47,437 | 0 | Matches the generator exactly ✓ |
| − Too few fields | 47,321 | −116 | F-09 |
| − Exact copies of an earlier row | 31,280 | −16,041 | 15,899 from the re-upload + 142 repeated inside the normal feed (F-02) |
| − Same id, different content | 31,128 | −152 | F-06 |
| − event_time blank or unreadable | 31,040 | −88 | F-11 |
| − unit_price blank or not a number | 30,842 | −198 | F-08 |
| − Quantity zero or negative | 30,670 | −172 | F-07 |
| − product_id blank or not in catalogue | 30,457 | −213 | F-10 |
| − session_id blank | 30,332 | −125 | F-14 (these rows are kept and loaded; the profiler buckets them separately) |
| **Usable rows** | **30,332** | | 63.94% of rows read |

Each row is counted once, at its **first** problem, checked in the order above (the profiler's order, D-08). A row
can have more than one problem, so the per-finding counts below (every row
with that problem) can be larger than its row here.

**Files reconcile:** 399 + 199 = **598** files counted ✓; 587 header lines =
598 files − 11 with no header ✓; **199** re-uploaded files are byte-identical
to an earlier file ✓.

**Purchases reconcile the same way:** purchase rows by first problem,
455 + 1 + 2 + 7 + 6 + 5 + 1 + 860 = **1,337**, equal to the 1,337 rows spelt
as any form of purchase (710 + 218 + 210 + 199) ✓.

## Findings, ranked by risk

Ranked by the size of the error in the money figure Finance checks.
**Severity:** *Critical* changes the daily revenue or counts materially, every
day. *High* makes a figure wrong in specific cases or silently loses real
events. *Medium* removes or distorts a small number of rows. *Low* doesn't
change any count Nana uses. Value figures are purchase value
(quantity × unit price) in this 20-minute sample.

| Rank | ID | Problem | Severity | Rows | Effect on Nana's numbers if uncaught |
|---:|---|---|---|---:|---|
| 1 | F-01 | Pesewa prices labelled `GHp` | Critical | 542 | Clean purchase value inflated by **GHS 3,229,028.55**: 2.7× the truth |
| 2 | F-02 | Duplicate rows: re-upload and repeats | Critical | 16,041 | **455 purchases worth GHS 890,784.40 counted twice**: purchases +53%, revenue +47% |
| 3 | F-03 | Event-type spelling variants | Critical | 23,311 | Counting only the standard spelling **misses 47% of purchases**, 41% of cart adds and 51% of views |
| 4 | F-04 | Late and very late events | High | 1,028 first copies over 2 min late | Sales land in the wrong window or day |
| 5 | F-05 | Files with no header line | High | 11 files | Each file's first event silently lost, or header lines read as data |
| 6 | F-06 | Same event_id reused for a different event | High | 152 | A possibly real event discarded (1 purchase, GHS 2,702.68) |
| 7 | F-07 | Zero or negative quantity | Medium | 268 | Subtracts **GHS 20,712.42** from revenue |
| 8 | F-08 | Unreadable prices | Medium | 292 | 7 purchases with no value |
| 9 | F-09 | Truncated rows | Medium | 116 | Price, currency, device or city missing or shifted |
| 10 | F-10 | Blank or unknown product_id | Medium | 331 | 5 purchases (GHS 5,880.35) can't be placed in a category |
| 11 | F-11 | Blank or unreadable event_time | Medium | 130 | 2 purchases (GHS 3,099.73) can't be placed in time |
| 12 | F-12 | Category spelling variants | Medium | 242 | Scoreboard shows 9 categories instead of 4 |
| 13 | F-13 | Four event_time formats | Medium | 9,499 not in the main format | A one-format parser loses 20% of rows |
| 14 | F-14 | Blank session_id | Low | 184 | Shopper journeys break; counts unaffected |
| 15 | F-15 | Extra `ab_variant` column | Low | 10 files, 806 rows | A strict reader may reject or misalign these files |
| 16 | F-16 | Files that can be read half-written | Low | ~2% of files | A file read mid-copy loses its tail (repaired daily) |
| 17 | F-17 | Re-running the feed repeats its events | Low | a whole run | Test runs only: every earlier id comes back with a new time |

**Why this order.** F-01 is the largest error, and it happens every day
without any outage. F-02 is close behind, it is the error Nana fears most, and
it grows with every re-upload: a whole-day re-upload would double the day. It
is also the only problem that inflates *counts* as well as value, so it would
corrupt the scoreboard too. F-03 hides almost half of all purchases and cart
adds, which would recreate last month's phone-accessories blind spot.

### F-01: Pesewa prices labelled `GHp` — Severity: Critical

- **What it is:** Rows with currency `GHp` carry the price in pesewas, 100
  times the cedi price.
- **How I detected it:** The currency count showed two currencies. For 533 of
  the 542 rows, the price is within 1% of exactly 100 times the same product's
  usual `GHS` price. The other 9 have a second problem (an unreadable price or
  an unknown product), so the comparison couldn't run on them.
- **Scale:** 542 rows (1.1%).
- **Effect on the client's number:** The clean purchases are worth
  GHS 5,111,210.11 as written, of which GHS 3,261,645.00 comes from `GHp` rows.
  Their true value is GHS 32,616.45, so the total is overstated by
  **GHS 3,229,028.55**: 2.7× the real GHS 1,882,181.56.
- **What I did about it:** Convert by rule: price ÷ 100, currency set to GHS.
  The original line stays in the raw record, so the change can be checked.
- **Residual risk:** A third currency code would be quarantined
  (`F-01 unknown currency`), not guessed. A `GHp` row whose price is already
  in cedis would be under-valued 100×; none were seen (533 of 533 checkable
  rows matched the 100× pattern).

### F-02: Duplicate rows, from the re-upload and within the feed — Severity: Critical

- **What it is:** Rows that are exact copies of an earlier row: same event_id,
  same content.
- **How I detected it:** Each event_id was compared with every earlier row,
  and the content with the first copy's. At file level, 199 files are
  byte-identical to an earlier file under a different name.
- **Scale:** 16,041 rows. The re-upload added 15,899; at least **142** more
  (16,041 − 15,899) come from the normal feed, repeated inside a batch with no
  outage involved.
- **Effect on the client's number:** 455 duplicate purchase rows, worth
  **GHS 890,784.40** after the F-01 conversion. Against the 860 real
  purchases, that is **+53% purchases and +47% revenue**, and every
  per-category scoreboard count is inflated the same way.
- **What I did about it:** The event_id is the event's identity, not the file
  name (a re-upload has new names, so de-duplicating by file would miss all
  of it). Each id is stored once, and the scoreboard counts only events stored
  for the first time (ADR-002). Proven: a re-upload of 3,904 rows loaded 0.
- **Residual risk:** If the web team ever reused an id on purpose for a
  different event, the second event would go to quarantine (F-06), visible
  and recoverable, not counted.

### F-03: Event-type spelling variants — Severity: Critical

- **What it is:** Three actions are written eleven ways.

  | Action | Spellings (rows) | Total | Missed by counting the standard spelling only |
  |---|---|---:|---:|
  | View | view 19,637 · product_view 6,743 · View 6,709 · PAGE_VIEW 6,689 | 39,778 | 20,141 (51%) |
  | Cart add | add_to_cart 3,663 · cart_add 1,317 · AddToCart 1,226 | 6,206 | 2,543 (41%) |
  | Purchase | purchase 710 · PURCHASE 218 · Purchase 210 · checkout 199 | 1,337 | 627 (47%) |

- **How I detected it:** A count of every distinct `event_type` value.
- **Scale:** 23,311 rows not in the standard spelling.
- **Effect on the client's number:** Every funnel number too low by 41–51%,
  unevenly. The cart-to-purchase ratio, the signal Nana needed during the last
  flash sale, would be wrong.
- **What I did about it:** All eleven spellings map to `view`, `add_to_cart`
  and `purchase`. `checkout` is treated as a completed purchase, an
  assumption recorded in the decisions log (D-11).
- **Residual risk:** A new spelling is quarantined (`F-03 unknown
  event_type`), not guessed, so it shows up in the daily check rather than
  being silently missed. If `checkout` ever means "started checkout", 199
  purchases in this sample (15%) would be overstated. Lab 5A's history calls
  a cart add `cart_add`, not `add_to_cart`; a report across both must map
  one to the other (D-43).

### F-04: Late and very late events — Severity: High

- **What it is:** The delay between an event happening and its file being
  written. First copies only, 31,040 rows with a readable time:

  | Delay | Rows | Share |
  |---|---:|---:|
  | Up to 30 s | 29,620 | 95.4% |
  | 30 s – 2 min | 392 | 1.3% |
  | 2 – 30 min | 900 | 2.9% |
  | 30 min – 3 h | 8 | 0.03% |
  | Over 3 h | 120 | 0.39% |

- **How I detected it:** The file name's write time minus the event time. The
  30 s – 2 min band is consistent with the minute-only format (F-13), which
  drops up to 59 seconds.
- **Scale:** 1,028 first copies more than 2 minutes late; 120 over 3 hours.
- **Effect on the client's number:** Counted by arrival, late events land in
  the wrong scoreboard minute. Events over 3 hours late can belong to the
  previous day, so a daily total closed at midnight would miss them and
  disagree with Finance. Dropping them would lose real sales.
- **What I did about it:** Accept events up to 48 hours late, counted in the
  minute and day they happened; quarantine anything older or more than
  5 minutes in the future (ADR-003). In run 1 the latest event was 30.0 h
  late and none were quarantined.
- **Residual risk:** A day's figure is final 48 hours after it ends. An event
  more than 48 hours late waits in quarantine for a person.

### F-05: Files with no header line — Severity: High

- **What it is:** Files that start straight with data.
- **How I detected it:** The first line of every file was checked for `event_id`.
- **Scale:** 11 of 598 files.
- **Effect on the client's number:** A reader told "every file has a header"
  throws away each such file's first event without a trace (11 events here,
  any of them possibly a purchase). A reader told "no file has a header"
  turns 587 header lines into junk rows.
- **What I did about it:** Read with no header assumption, and drop only
  lines that start with `event_id,`. Both kinds of file are read correctly.
- **Residual risk:** None seen. A header with different column names would be
  read as a data row and quarantined as malformed, not lost.

### F-06: Same event_id reused for a different event — Severity: High

- **What it is:** Rows carrying an event_id already used by an earlier event,
  with different content.
- **How I detected it:** Same event_id, content different from the first copy.
- **Scale:** 152 rows (1 purchase, GHS 2,702.68).
- **Effect on the client's number:** Counting both risks double-counting;
  silently keeping only the first risks losing a real event.
- **What I did about it:** The first copy is kept, so the id stays unique and
  nothing is counted twice. The conflicting copy goes to quarantine with its
  reason (D-14), for review.
- **Residual risk:** If the second version is the correct one, the stored
  event is the wrong version until someone reviews quarantine.

### F-07: Zero or negative quantity — Severity: Medium

- **What it is:** Quantities of −1, −2 or 0; normal values are 1 to 5.
- **How I detected it:** A count of every quantity value.
- **Scale:** 268 rows: −1 (100), −2 (93), 0 (75). They aren't returns: only 6
  of the 172 rows bucketed here are purchases; the other 166 are views and
  cart adds, where a negative quantity means nothing.
- **Effect on the client's number:** Takes **GHS 20,712.42** off revenue.
- **What I did about it:** Quarantine (`F-07 quantity zero or negative`).
- **Residual risk:** If the business later introduces real returns as
  negative quantities, they would be quarantined until the rule changes.

### F-08: Unreadable prices — Severity: Medium

- **What it is:** Prices that aren't a plain number.
- **How I detected it:** Prices that don't convert to a number, listed by value.
- **Scale:** 292 rows: `GHS 240.00` (74), blank (64), `1,240.00` (56),
  `null` (51), `N/A` (47).
- **Effect on the client's number:** 7 purchases with no value; a crash if
  parsed strictly.
- **What I did about it:** Quarantine. The readable-looking ones are not
  rescued (D-12): `GHS 240.00` and `1,240.00` are each one fixed value,
  repeated 74 and 56 times, while real prices vary by product. They read as
  placeholders, so stripping the text would most likely produce a wrong price.
- **Residual risk:** If those two values are real prices, 130 rows are held
  back; they are in quarantine and can be released.

### F-09: Truncated rows — Severity: Medium

- **What it is:** Rows with fewer than the 12 expected fields.
- **How I detected it:** Field count per row, respecting quoted commas.
- **Scale:** 116 rows with 4 to 11 fields (19 with 4, 15 with 5, … 8 with 11).
- **Effect on the client's number:** The trailing fields (price, currency,
  device, city) are missing. A permissive reader fills them with blanks; a
  strict one fails the whole file.
- **What I did about it:** Quarantine the row with its original text
  (`F-09 truncated row`). The rest of the file loads normally.
- **Residual risk:** None for counts; the row is kept for inspection.

### F-10: Blank or unknown product_id — Severity: Medium

- **What it is:** product_id blank, or outside the catalogue. The catalogue
  is the 26 ids 9001–9026, the ids common enough to be real products (D-08).
- **How I detected it:** The product_id count against the catalogue.
- **Scale:** 331 rows: 189 blank, 142 outside the catalogue (5 purchases,
  GHS 5,880.35).
- **Effect on the client's number:** The event can't be placed in a category,
  so the scoreboard can't count it.
- **What I did about it:** Quarantine
  (`F-10 product_id blank or not in catalogue`).
- **Residual risk:** A genuinely new product launched mid-sale would be
  quarantined until the catalogue range is updated; the daily check shows it.

### F-11: Blank or unreadable event_time — Severity: Medium

- **What it is:** event_time blank, or in none of the four known formats.
- **How I detected it:** Every value was tried against the four formats (F-13).
- **Scale:** 130 rows, 101 unreadable and 29 blank; 88 have this as their
  first problem (2 purchases, GHS 3,099.73).
- **Effect on the client's number:** The event has no minute or day, so it
  can't be scoreboarded or included in the daily total.
- **What I did about it:** Quarantine. The file's arrival time is not used as
  a substitute, because that would invent a time.
- **Residual risk:** A new time format would be quarantined until added.

### F-12: Category spelling variants — Severity: Medium

- **What it is:** The four categories written in several ways.
- **How I detected it:** A count of every distinct category value.
- **Scale:** 242 rows (0.5%): `phones & accessories` 57,
  `Phones and accessories` 53, `Groceries ` with a trailing space 49,
  `fashion` 44, `PHONES AND ACCESSORIES` 39.
- **Effect on the client's number:** The per-category scoreboard would show 9
  categories instead of 4, and the real four would be undercounted.
- **What I did about it:** Trim spaces, ignore case and treat `&` as "and",
  which maps every variant to one of the four categories.
- **Residual risk:** A value that still doesn't match is quarantined
  (`F-12 unknown category`), not guessed.

### F-13: Four event_time formats — Severity: Medium

- **What it is:** event_time arrives in four formats.
- **How I detected it:** Each value was tried against each format.
- **Scale:** `YYYY-MM-DD HH:MM:SS` 37,692 rows · ISO 8601 with `+00:00` 6,123 ·
  epoch milliseconds 2,600 · `DD/MM/YYYY HH:MM` 776; 9,499 rows (20%) not in
  the main format.
- **Effect on the client's number:** A parser that knows only the main format
  would lose 20% of rows. `DD/MM/YYYY HH:MM` keeps minutes only, so up to
  59 seconds are lost.
- **What I did about it:** Parse all four explicitly, with day-first fixed
  for the slash format.
- **Residual risk:** On days 1 to 12 of a month, the slash format could be
  meant month-first ("03/04" as 4 March or 3 April). None were ambiguous in
  this sample, which ran on the 15th, so day-first is an assumption to
  confirm with the web team.

### F-14: Blank session_id — Severity: Low

- **What it is:** Events with no session.
- **How I detected it:** A count of blank values per column.
- **Scale:** 184 rows (125 with this as their first problem).
- **Effect on the client's number:** None on counts. A shopper's view → cart
  → purchase journey can't be joined up for these events.
- **What I did about it:** Keep the event and count it. Losing a real
  purchase would cost more than missing one link in a journey.
- **Residual risk:** Journey analysis would under-count these sessions.

### F-15: Extra `ab_variant` column — Severity: Low

- **What it is:** Some files carry a 13th column, `ab_variant`, an A/B test
  label.
- **How I detected it:** The header check, and rows with 13 fields.
- **Scale:** 10 files, 806 rows.
- **Effect on the client's number:** None if read correctly. A reader with a
  fixed 12-column layout may reject the file or shift the columns.
- **What I did about it:** Read the first 12 columns by position, and
  ignore any extra. It is noted, not quarantined.
- **Residual risk:** If the A/B label is wanted later, it isn't stored.

### F-16: Files that can be read half-written — Severity: Low

- **What it is:** Most files are written under a hidden temporary name and
  appear under their real name in one step. The simulator's code shows that
  about 2% are instead copied into place, so for a moment a half-written file
  exists under its real name.
- **How I detected it:** Reading the web team's simulator, which reproduces
  production; it can't be seen in finished files. Then demonstrated against
  the running pipeline with `tools/test_partial_file.py`.
- **Scale:** About 2 files in 100. In the test, the job read 19 of a file's
  40 rows.
- **Effect on the client's number:** The events in the unread tail are lost,
  because the job treats the file as already processed.
- **What I did about it:** Detect and repair. Spark records the size of every
  file it reads; `jobs/check_files.py` compares it with each file's size now,
  and `--repair` re-delivers a full copy under a new name. The rows already
  stored come back as duplicates; only the missing ones load (runbook 7a,
  D-33). Tested: 38 loaded + 2 quarantined = 40 rows, nothing doubled.
- **Residual risk:** Between a partial read and the daily check, those events
  are missing. The real fix is at the source: the website should write every
  file under a temporary name and rename it when done (client memo).

### F-17: Re-running the feed repeats its events — Severity: Low

- **What it is:** The cohort name is the feed's only random seed, so a fresh
  run repeats the previous run's event ids, each stamped with the new run's
  time (D-03).
- **How I detected it:** By accident in the alert demo (15 Dec), when a run
  started into a folder that still held run 1.
- **Scale:** A whole run. In that demo, the ~100 repeating files added
  **0 events**, 7,675 rows were quarantined as
  `F-06 event_id reused with different content`, and only the 1,545 new ids
  were loaded (`03_alert/check_db_alert_demo.txt`).
- **Effect on the client's number:** None in production. In tests, a naive
  load would count every event twice.
- **What I did about it:** Nothing is double-counted (ADR-002); the repeats
  are quarantined and visible. For clean test evidence, every fresh test run
  starts from an empty folder and empty tables (runbook section 10, D-32).
- **Residual risk:** None for Nana's numbers; a test-process rule only.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| File `000001` never exists; numbering starts at `000002` | Looks like a lost first file | The simulator adds one to its counter before writing its first file. No data is missing. |
| `customer_id` blank on 19,880 rows (42.0%) | Looks like missing data | Guest shoppers who aren't logged in. Their sessions continue normally and they do buy. |
| `Lagos` on 4,747 rows (10%) | A Nigerian city in a Ghanaian retailer's feed | A share in line with the other cities, consistent with the Nigeria pilot seen in the 5A history. Kept. |
| Cities with a comma, e.g. `"Tema, Greater Accra"` (110 rows) | Could break the CSV row | The value is quoted, so the row is intact. The region suffix is wrong on non-Accra cities, so the city is normalised to the text before the comma; no count Nana uses changes. |
| Quantities from 2 to 5 | Could look like inflated counts | Normal multi-buys. All 47,053 rows with a quantity of 1 to 5 are valid. |
| Event times a few seconds before their file's time | Could look like clock errors | The normal gap between a shopper clicking and the file being written; 95.4% are within 30 s. |
| 13-column files | Could look like corruption | An A/B test label (F-15). |

## Could not verify

- **Finance's actual figure.** No Finance file came with the lab, so
  "matches Finance" is proven here as "every purchase counted once, at the
  right price, on the right day". It is not compared with an external number.
- **How often half-written reads happen naturally** (F-16). The rate comes
  from the simulator's code; the effect was re-created on purpose, not
  observed by chance.
- **Which way round ambiguous slash dates are meant** (F-13). None were
  ambiguous in this sample; day-first is an assumption.
- **Whether `checkout` means a completed purchase** (F-03). Treated as one;
  to confirm with the web team.
- **The spread of very late events over a longer period.** This sample's
  latest was over 3 hours; run 1's was 30.0 hours (ADR-003). A longer run
  could show later ones.
