# Memo: The Live Shopper Scoreboard

**To:** Nana, Kloud Kart
**From:** Ekua Micah Abakah-Paintsil
**Date:** 16 December 2026

## The short answer

The live scoreboard is built and working. Shopper activity is on the
scoreboard **about 4 seconds** after it lands (typical), and always within
the **30 seconds** you asked for in every test run. Last month's problem,
the same activity counted twice when files were re-sent, **can't happen
again**: in testing, 3,904 re-sent events were all recognised and counted
zero times.

## What you asked for, and what we found

| You asked | Result |
|---|---|
| Numbers fresh within 30 s | Typically 4 s; slowest 25.8 s, in the moment just after a restart. |
| A day's purchases match Finance, nothing counted twice | Each event is stored once, whatever arrives again, and the scoreboard counts only newly stored events, so it can't double-count either. The daily figure (each purchase once, in cedis, on the day it happened) is ready to check against Finance's number. |
| Survive files out of order, late or re-sent, without calling anyone | Proven on real runs. Late events (up to 30 hours in this feed) count in the minute they happened. |
| Know when the numbers go stale | An email goes to the on-call address within about 40 seconds, with a reminder every 15 minutes, and an all-clear. |
| Proof, not assurances | Every claim has a run and an evidence file behind it (`resilience_tests.md`). |

**About the data itself:** about 3% of rows arrive broken (blank prices,
unknown products, cut-off lines). They are set aside with a reason, never
silently dropped, and every row is accounted for. Prices sent in pesewas
are converted to cedis. The full list is in `data_findings.md`.

## Is this the right size for Kloud Kart?

**Yes, and it shouldn't grow.** On this laptop it kept up with **1,000
events a second**, more than six times the flash-sale peak of about 160 a
second. The heavy-duty tool behind it (Spark) is more than today's volume
needs, and a simpler tool would very likely do. But it is built, proven,
and costs nothing more to keep, so we recommend **keeping it as it is** and
reviewing at about 500 events a second. **If traffic triples** (about 480 a second at peak), it still keeps up, with room to spare. Anything that protects your numbers
lives in the database, so swapping the tool later wouldn't put them at risk.

One condition: the machine running it must have **power saving and sleep
turned off**. In Windows' power-saving mode the same laptop managed only a
third as much, and a sleeping laptop sends no alerts.

## One improvement, already made

The job now **restarts itself** if it stops. In a test, we killed it and
walked away: it was back in **22 seconds**, nothing was lost or doubled,
and no one needed to be called. If it ever can't restart, the alert still
emails a person.

## One request for the website team

The website's own simulator copies about 2 files in every 100 into place
instead of placing them in one step, so a file can be read while it is still
being written. We tested this: the daily check finds such a file and one
command repairs it, so no data is lost. But it should be fixed at the source: **write each file under a temporary name,
then rename it when it's complete.** It is a small change for them.

## Would a queue be better?

Not yet. We tested the same system reading a message queue instead of a
folder: it took a small code change and stayed duplicate-safe. It is worth
switching only when traffic nears 500 a second or a second system needs the
feed. We'll review it by June 2027.

## What a person still does

A two-minute daily check (in the runbook), and acting on an alert email in
the rare case the job can't restart itself.
