# Memo to Nana

**From:** Ekua Micah Abakah-Paintsil
**Date:** 16 December 2026
**Subject:** The live shopper scoreboard is ready for the fashion sale

## What I found

The feed is usable, but not clean. About 3 rows in every 100 are broken
(blank prices, unknown products, cut-off lines). Some prices arrive in
pesewas instead of cedis, and last month's re-upload sent thousands of rows
a second time. Each problem is now caught: broken rows are set aside with a
reason, pesewas are converted, and every row is accounted for.

**Can a re-upload double-count anything? No.** Every shopper event carries
its own number, and each number is stored once. The scoreboard counts only
events stored for the first time, so it can't double-count either. In tests,
3,904 re-sent events were counted zero times, and a full re-read of 20,633
events stored none twice.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Numbers under 30 seconds old | Met: typically 4 seconds | Every recorded run |
| A day's purchases match Finance, nothing counted twice | Met for double counting; the daily total is ready to check against Finance | Re-upload and re-read tests |
| Copes with late, out-of-order or re-sent files without a call | Met, and it now restarts itself after a crash | 13 recorded tests |
| A live scoreboard per category, about every minute | Met: updates every few seconds, by category, and by city in 5-minute blocks | Recounts matched exactly every time |
| You hear when numbers go stale, not from a shopper | Met: an email within about 40 seconds, then reminders, then an all-clear | Recorded alert test |

**One improvement beyond the brief:** if the system stops, it now starts
itself again. I stopped it on purpose and walked away. It was back in
22 seconds, with nothing lost or doubled.

## What I recommend

- **Is the system the right size? Yes, and Kloud Kart doesn't have "big
  data".** Today's feed is about 26 events a second. On one ordinary laptop
  (2 processors, 4 GB of memory) the system kept up with 1,000 a second,
  over six times a flash-sale peak of about 160. If traffic triples, it
  still keeps up. Keep it as it is, don't make it bigger, and review at
  about 500 a second.
- **Keep the computer awake.** With power saving on, it managed a third as
  much, and a sleeping computer sends no alerts.
- **Don't switch to a message queue yet.** I tested it: a small change, still
  no double counting. Reconsider by June 2027, or sooner if traffic nears
  500 a second.
- **Ask the website team for one fix.** About 2 files in 100 can be read
  before they are finished. A daily check repairs them, but the website
  should save each file under a temporary name and rename it when done.

## What I could not stand behind

- **A match with Finance's figure.** I had no Finance numbers to compare.
- **Production traffic and hardware.** All tests used the web team's
  simulated feed on one laptop. Measure the real machine before the sale.
- **Alerts to the real on-call mailbox.** They went to a test inbox only.
