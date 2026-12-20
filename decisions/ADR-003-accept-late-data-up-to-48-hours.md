# ADR-003: Accept events up to 48 hours late, count them where they happened, quarantine the rest

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ekua Micah Abakah-Paintsil

Related: ADR-002 (duplicate safety), `data_findings.md` F-04, decisions log D-25.

## Context

Events don't always arrive soon after they happen. Lateness here means the
time between an event happening (`event_time`) and its file landing
(`landed_at`). It matters in three places:

- **The live scoreboard** counts events in the minute they *happened*, so a
  late event changes a minute that has already been shown.
- **Finance's daily figure** must count each purchase on the day it
  *happened*. A purchase arriving after midnight still belongs to yesterday.
- **Very old rows** can be stale re-sends. Accepting them without limit would
  let a long-past re-send quietly change a day that's already closed.

The brief asks for late data to be handled "per a defended threshold".

**What the data shows.** Measured on all 7,624 events stored in run 1
(`tools/lateness.sql`; evidence `02_run1/lateness_run1.txt`):

| Lateness | Events | Share | Purchases | Latest |
|---|---:|---:|---:|---:|
| Up to 30 s | 7,267 | 95.3% | 213 | |
| 30 s – 2 min | 85 | 1.1% | 4 | |
| 2 – 30 min | 239 | 3.1% | 7 | 0.4 h |
| 30 min – 3 h | 0 | 0% | 0 | |
| 3 – 24 h | 28 | 0.37% | 0 | 23.0 h |
| Over 24 h | 5 | 0.07% | 0 | **30.0 h** |
| **Total** | **7,624** | | **224** | |

This matches the diagnosis's 20-minute sample (F-04): 95.4% within 30 s,
2.9% at 2–30 min, 0.39% over 3 h. There are two groups: a large one
**minutes** late, and a small one **hours** late, up to **30 hours**, which
reaches into the previous day. Nothing arrived more than 30 hours late.

## Decision

I accept every event up to **48 hours** late (`LATE_LIMIT_HOURS=48`, settable
without code changes) and count it in the minute and on the day it happened;
I quarantine anything older, and anything more than 5 minutes in the future.

| Where | What happens to a late event within the limit |
|---|---|
| `raw_events` | Stored once, with its real `event_time`. Lateness changes nothing. |
| Scoreboards | Added to the minute (and 5-minute window) it **happened**, in the same transaction (ADR-002), so they stay exactly equal to a count of raw events. |
| `daily_purchases` (Finance) | Counted on the day it **happened**. |

Duplicate safety doesn't depend on lateness: a late copy is caught by its id
like any other (ADR-002).

## Alternatives considered

### Alternative A: A Spark watermark that drops events older than a few minutes

- **How it would work:** A 10-minute watermark on `event_time`; Spark drops
  anything later from its windowed counts.
- **Why it is attractive:** The usual Structured Streaming answer, and it
  bounds the state Spark has to keep.
- **Why rejected:** It would drop the 33 real hours-late events from the
  scoreboard, and a stateful count would lose them for good. Raw events and
  the scoreboard would then disagree, which is what ADR-002 avoids.

### Alternative B: No limit at all

- **How it would work:** Accept any `event_time`, however old.
- **Why it is attractive:** Nothing real is ever rejected.
- **Why rejected:** A first arrival of a genuinely ancient event (a stale
  re-send from last month) would change a month Finance has already closed,
  without anyone noticing. Copies are caught by ADR-002, but first arrivals
  aren't.

### Alternative C: A tight limit, 3 or 24 hours

- **How it would work:** Quarantine anything later than 3 h (or 24 h).
- **Why it is attractive:** Days settle sooner.
- **Why rejected:** 3 h would quarantine all 33 hours-late events; 24 h would
  quarantine the 5 events at 24–30 h. Both are real events from yesterday,
  lost to the numbers. Too tight for the measured spread.

## Consequences

- **What this buys:** Every measured event is covered (the latest was 30.0 h,
  leaving 18 hours of margin), and 48 h covers a whole day plus the next. No
  late event inside the limit is lost or counted twice: run 1 quarantined
  **0** rows as too late. Beyond 48 h a row is very likely a stale re-send; it
  goes to quarantine, visible and recoverable, not dropped. Future times can
  only be clock or data errors; 5 minutes allows for small clock differences.
- **What this costs:** A day's figure is **final 48 hours after the day
  ends** (Monday is final at midnight on Wednesday). In the measured data it
  really settles after about 30 hours, and no purchase arrived more than
  30 minutes late. Past scoreboard minutes change when hours-late events land
  (views and cart adds; 0 purchases in run 1), but the live "last hour" view
  isn't affected by events from yesterday.
- **What it costs the client if I am wrong:** If real events arrive more than
  48 h late, they sit in quarantine (`F-04 more than 48 h late`) and are
  missing from the numbers until a person releases them. The runbook's daily
  check reviews quarantine, so they wouldn't go unnoticed for more than a day.
- **What would make me revisit this:** Lateness spreading further (re-run
  `tools/lateness.sql` on a longer run or after a feed change; widen the
  limit if anything nears 48 h), or Finance needing a hard close earlier than
  48 h (late purchases for a closed day would then go to an adjustment day).

## What this survives

| Event | Result | Evidence |
|---|---|---|
| Events up to 30 h late in a real run | All stored and counted where they happened; 0 quarantined as too late | `02_run1/lateness_run1.txt` |
| Files delivered out of order | 3,219 rows reconcile; scoreboard exact | `04_resilience/` |
| A late copy of an event already stored | Caught by its id, like any copy | ADR-002 |
| Tripled volume | Lateness handling costs nothing extra per row; fresh to 1,000 events/s (Spark container limited to 2 CPUs / 4 GB, i7-10510U laptop) | ADR-004 |
| A change to the scoreboard's shape | Late events counted in the new 5-minute windows too | `08_drill2/` |
