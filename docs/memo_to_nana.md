# Memo: The Live Shopper Scoreboard

**To:** Nana, Kloud Kart
**From:** Ekua Micah Abakah-Paintsil
**Date:** 16 December 2026

## The short answer

The live scoreboard is built and working. Shopper activity shows up on it
**about 4 seconds** after it arrives (typical), and within the **30 seconds**
you asked for in normal running.

**Can a re-upload like last month's double-count anything? No.** Every
shopper event carries its own unique number, and the system stores each
number once. The scoreboard is counted only from events stored for the first
time, so it can't double-count either. In testing, 3,904 re-sent events were
all recognised and counted zero times, and the same held when the whole
history was read again (20,633 events, none stored twice).

## What you asked for, and what we found

| You asked | Result |
|---|---|
| Numbers fresh within 30 s | Typically 4 s. Only after a deliberate stop or a crash did a few files take longer (up to 95 s when restarted by hand). |
| A day's purchases match Finance, nothing counted twice | Each purchase is counted once, in cedis, on the day it happened. The daily figure is ready to check against Finance's number. |
| Survive files out of order, late or re-sent, without calling anyone | Proven on real runs. Late events (up to 30 hours in this feed) count in the minute they happened. |
| A live scoreboard per category, roughly every minute | Updates every few seconds, by minute and category, and also in 5-minute windows by city. Your analyst queries it directly. |
| Hear about stale numbers from the system | An email reaches the on-call address within about 40 seconds, then one reminder every 15 minutes, then an all-clear. |
| Proof, not assurances | Every claim above comes from a real, recorded run. |

**About the data itself:** about 3% of rows arrive broken (blank prices,
unknown products, cut-off lines). They are set aside with a reason, never
silently dropped, and every row is accounted for. Prices sent in pesewas are
converted to cedis.

## Is this the right size for Kloud Kart?

**Yes, and it shouldn't grow.** On one ordinary laptop, with the system given
2 processors and 4 GB of memory, it kept up with **1,000 events a second**:
more than six times the flash-sale peak of about 160 a second. **If traffic
triples** (about 480 a second at peak), it still keeps up with room to spare.
The processing engine is more than today's volume needs, and a simpler design
would very likely do, but it is built, proven and costs nothing more to keep.
We recommend keeping it as it is and reviewing at about 500 events a second.

One condition: the computer running it must have **power saving and sleep
turned off**. In power-saving mode the same laptop managed only a third as
much, and a sleeping computer sends no alerts.

**Would a message queue be better?** Not yet. We tested it: a small change,
and still no double counting. Worth switching only near 500 events a second
or when a second system needs the feed. We will review it by June 2027.

## One improvement, already made

The system now **restarts itself** if it stops. We stopped it on purpose and
walked away: it was back in **22 seconds**, nothing was lost or doubled, and
no one needed to be called. If it ever can't restart, the alert still emails
a person.

## One request for the website team

About 2 files in every 100 can be read while the website is still writing
them. A daily check finds and repairs these, so no data is lost, but the fix
belongs at the source: **write each file under a temporary name, then rename
it when it's complete.**

## What we couldn't verify

- **Finance's actual figure.** We had no Finance numbers to compare with, so
  the daily total is ready to reconcile but hasn't been matched yet.
- **Real production traffic and hardware.** All tests used the web team's
  simulated feed on one laptop; the production machine should be measured
  the same way before the fashion sale.
- **How often half-written files happen in production.** We know the rate
  only from the simulator.
- **Email to a real mailbox.** Alerts went to a test inbox; the real
  on-call address needs one setting and a test.
