# ADR-003: Handling Late Data

**Status:** Accepted
**Date:** 15 December 2026
**Decision owner:** Ekua Micah Abakah-Paintsil
**Related:** ADR-002 (duplicate safety), data_findings F-04, decisions log D-25

## Context

Events don't always arrive soon after they happen. Lateness here means the
time between an event happening (`event_time`) and its file landing
(`landed_at`). It matters in three places:

- **The live scoreboard** counts events in the minute they *happened*, so a
  late event changes a minute that has already been shown.
- **Finance's daily figure** must count each purchase on the day it
  *happened*. A purchase that arrives after midnight still belongs to
  yesterday, and a figure that has already been compared with Finance would change.
- **Very old rows** can be stale re-sends. Accepting them without limit would
  let a long-past re-send quietly change a day that's already closed.

The brief asks for late data to be handled "per a defended threshold".

## What the data shows

Measured on all 7,624 events stored in run 1 (`tools/lateness.sql`;
evidence in `docs/evidence/lateness_run1.txt`):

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
2.9% at 2–30 min, 0.39% over 3 h. There are two distinct groups: a large one
**minutes** late, and a small one **hours** late, up to **30 hours**, which
reaches into the previous day. Nothing arrived more than 30 hours late.

## Options considered

### A. Spark watermark: drop events older than X minutes from the counts
The usual Structured Streaming answer, e.g. a 10-minute watermark.
- **Against:** It would drop 33 real events (the 3–30 h group) from the
  scoreboard, and a stateful count would also lose them for good. Raw events
  and the scoreboard would disagree, the problem ADR-002 avoids. Rejected.

### B. No limit at all
- **For:** Nothing real is ever rejected.
- **Against:** A re-send from last month would be accepted and would change
  a month that Finance has already closed, without anyone noticing.
  Copies are already caught by ADR-002, but a *first* arrival of a genuinely
  ancient event would still slip in. Rejected.

### C. A tight limit (e.g. 3 h or 24 h)
- **Against:** 3 h would quarantine all 33 hours-late events. 24 h would
  quarantine the 5 events at 24–30 h: real events from yesterday, lost to the
  numbers. Too tight for the measured spread.

### D. Accept everything up to 48 hours late, quarantine beyond; reject times more than 5 minutes in the future (**chosen**)
- **For:**
  - It covers **every** event measured: the latest was 30.0 h, leaving
    18 hours of margin.
  - 48 h covers a whole day plus the next: anything from yesterday is
    accepted, whenever today it arrives.
  - Beyond 48 h a row is very likely a stale re-send. It goes to quarantine,
    **visible and recoverable**, not dropped.
  - Future times (more than 5 minutes ahead) can only be clock or data
    errors. 5 minutes allows for small clock differences between systems.
- **Against:** A real event delayed more than 48 h would need a person to
  release it from quarantine. None were seen.

## Decision

**Option D.** `LATE_LIMIT_HOURS=48` (settable without code changes), and a
5-minute future tolerance.

How late events are treated within the limit:

| Where | What happens to a late event |
|---|---|
| `raw_events` | Stored once, with its real `event_time`. Lateness changes nothing. |
| Scoreboard | Added to the minute it **happened**, in the same transaction (ADR-002), so the scoreboard stays exactly equal to a count of raw events. |
| `daily_purchases` (Finance) | Counted on the day it **happened**. |

Duplicate safety doesn't depend on lateness: a late copy is caught by its id
like any other (ADR-002).

## Consequences

- **Exact, at any lateness:** No late event inside the limit is lost or
  counted twice. Run 1 quarantined **0** rows as too late.
- **Yesterday's figure can still move, by design.** An event can arrive up to
  48 h late, so **a day's figure is final 48 hours after that day ends**.
  For example, Monday is final at midnight on Wednesday. In the measured
  data the real settling point is about 30 hours, and no purchase arrived
  more than 30 minutes late. Recommendation for Nana's memo: compare a day
  with Finance once it is final, or accept that a same-day comparison may
  differ by a few late events.
- **Past scoreboard minutes change when hours-late events land.** These are
  views and cart adds from earlier (0 purchases in run 1). The live
  "last hour" view isn't affected by events from yesterday.
- **Quarantine needs an owner.** Rows marked
  `F-04 more than 48 h late` are reviewed in the runbook's daily check.

## Revisit when

- Lateness spreads further: re-run `tools/lateness.sql` on a longer run, or
  after a feed change. If anything gets near 48 h, widen the limit.
- Finance needs a hard close earlier than 48 h. Then late purchases for a
  closed day would be booked to an adjustment day instead.
