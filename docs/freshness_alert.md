# Freshness Alert: Design and Demonstration

**Author:** Ekua Micah Abakah-Paintsil
**Lab:** DE05 Module 5B, deliverable 5
**Code:** `jobs/freshness_alert.py`, `sql/04_freshness_incidents.sql`
**Decisions:** D-28 to D-31 in `decisions/DECISIONS-AND-ASSUMPTIONS.md`; operating guide in `runbook.md`, sections 5 and 12
**Evidence:** `docs/evidence/03_alert/alert_demo_log.txt` (the watcher's log), `mailpit_messages.json`
(Mailpit's own record of the emails received), `freshness_incidents.csv` (the incident record),
`check_db_alert_demo.txt` (the reconciliation after the outage)

## What Nana asked for

> To hear about it from the system, not from a shopper, when the numbers stop being fresh.

## What it does

A small watcher runs next to the streaming job. Every **10 seconds** it
measures the **lag**: the longest any file has waited between landing and
becoming queryable. It counts files still waiting in the landing folder, and
files loaded since the last check. When the lag passes **30 seconds**, it
emails the on-call person through Mailpit, the local mail server.

It runs **outside the job on purpose.** The commonest cause of stale numbers
is the job stopping, and a check inside the job would stop with it (D-28).
Because it compares files *waiting* with files *loaded*, it fires when data
is really stuck, not just because the shop is quiet at night.

## Demonstration on a real run, 15 Dec 2026

Set-up: the job, the watcher and a 6-minute `cohort_1` feed running together.
The job was then stopped with Ctrl+C, left down, and restarted. Same machine
as all other figures: i7-10510U, 31.7 GB; Spark container 2 CPUs / 4 GB.

| Time (UTC) | What happened | Source |
|---|---|---|
| 14:10:41 | Watcher started: threshold 30 s, every 10 s | watcher log |
| 14:11:02 / 14:12:04 | Healthy: lag 7 s, 2–3 files briefly waiting (normal) | watcher log |
| ≈14:12:07 | **Job stopped.** The oldest file left waiting landed at about this time (38 s before the alert). | inferred from the alert's 38 s lag |
| ≈14:12:37 | The waiting file passed 30 s | inferred |
| **14:12:45** | **Alert fired.** One email: *"Numbers are STALE: 38 s behind (limit 30 s)… 13 files waiting to load"*, with the first-response steps | watcher log, `mailpit_messages.json` |
| 14:13:06 | Still stale: lag 58 s, 20 files waiting. **No further email.** | watcher log |
| 14:14:08 | Still stale: lag 120 s, 40 files waiting. **No further email.** | watcher log |
| ≈14:14:40 | Job restarted and caught up on the waiting files | inferred: healthy from the check 30 s before the clear |
| **14:15:09** | **Alert cleared**, after 3 healthy checks. One email: *"RECOVERED… stale for 2.4 min; worst lag 144 s"* | watcher log, `mailpit_messages.json` |
| 14:15:09 → | Healthy again: lag 0–7 s | watcher log |

**Recorded incident** (`freshness_incidents.csv`):

| incident | opened | cleared | worst lag | emails |
|---:|---|---|---:|---:|
| 1 | 14:12:45 | 14:15:09 | **144.4 s** | **2** |

**Results:**
- **Detection time:** about **8 s** after the lag crossed 30 s, within one
  10-second check. About 38 s after the stuck file landed.
- **Delivered where a person sees it:** both emails are in the on-call inbox,
  as Mailpit's own record shows (`mailpit_messages.json`).
- **Emails for a 2.4-minute incident: 2.** One when it started, one when it
  ended. While it was stale, the lag was rechecked every 10 s and
  climbed from 38 s to 144 s without a single extra email.
- **Nothing was lost:** the waiting files loaded as soon as the job
  restarted. The reconciliation after the run (`tools/check_db.sql` →
  `docs/evidence/03_alert/check_db_alert_demo.txt`) shows every row accounted for and
  the scoreboard equal to a fresh recount. The numbers were late, not wrong.

## Why these settings (defended)

| Setting | Value | Why, and the cost if it were different |
|---|---|---|
| Threshold | **30 s** | Nana's bar. Lower (e.g. 15 s) would fire on every restart, because the first files after a start take up to 16 s (`latency_report.md`). An alert that fires on normal events teaches people to ignore it. |
| Check interval | **10 s** | A breach is noticed within 10 s. Every 60 s would let numbers go 90 s stale unannounced; every 1 s would add load for 9 s of earlier warning. Each check is one folder listing and one small indexed query. |
| First email | **Once per incident** | The on-call person needs to know it started, not be told 6 times a minute. |
| Reminder | **Every 15 min** while stale | Over a 2-hour flash-sale problem that's at most **9 emails**, against **720** if it emailed every check. Often enough that a forgotten incident is noticed. |
| Clear | **3 healthy checks** (30 s) | One good batch in a bad patch mustn't send "recovered" and then "stale" again. The demo cleared 30 s after the job caught up. |
| Flapping | Stale again within **10 min** of clearing → the same incident reopens, **no new email** | Stops an inbox flood when the system hovers around 30 s, e.g. at peak flash-sale load. |
| Database down | Counts as stale, under the same rules | If the database is unreachable, the numbers can't be fresh. Tested before delivery. |
| Mail server down | Logged, not fatal | The watcher keeps checking and keeps recording incidents in the database. |

## Who acts, and what they do first

**The on-call data engineer receives it** (`oncall@kloudkart.local`), not
Nana. She needs the numbers fixed, not a page, and hears from the on-call
person if it lasts. Every alert email carries these first steps (runbook
section 5):

1. **Is the streaming job running?** If it has stopped, restart it (runbook
   section 6). This was the cause in the demonstration, and the commonest one.
2. **Is the database up?** `docker compose ps`; `db` must be `healthy`.
3. **If the job is running,** wait one minute and re-check. A start-up or a
   burst clears by itself.
4. **Still behind:** leave it running, note the batch times, tell the owner.
   **Delete nothing.** Files wait safely in the landing folder.

## A gap in the log, explained: the laptop slept

The watcher's once-a-minute `check:` line stops at **14:18:05** and resumes at
**14:35:07**. Windows' power log shows why: the laptop entered **Modern
Standby at 14:18:15–14:18:21** and woke at **14:34:42** (a key press). While
it slept, Docker and everything in it was paused: the job, the watcher and
the database. The feed had already finished at about 14:16, so no files were
waiting and nothing could go stale. When it woke, the watcher carried on
and reported fresh (lag 0 s) at its first check.

This isn't a fault in the alert, but it is a real operational lesson,
now in the runbook's known problems: **a sleeping host pauses the whole
pipeline, watcher included, so nothing can alert about it.** In production
the pipeline runs on a machine that doesn't sleep. On this laptop, sleep is
switched off while the pipeline, the load test or a drill is running.

Two small hardening changes were made to the watcher after the demonstration:
- **The heartbeat line is now timed by the clock** ("60 s since the last
  line") instead of by counting checks, so slow checks can never skip it.
- **Ctrl+C now stops it** with a clean `watcher stopped` line instead of a traceback.

## Limits

- **Two clocks.** File times come from Windows; the watcher's clock is the
  container's. As in `latency_report.md`, the offset wasn't measured. A skew
  under a second doesn't change an alert at 30 s.
- **If the watcher itself stops, nothing alerts.** The daily check in the
  runbook looks for its heartbeat. It now restarts automatically, like the
  job, in automatic-restart mode (`improvement.md`).
- **Delivery is to a local mail catcher.** In production the same email
  would go to a real mailbox or a chat channel by changing `SMTP_HOST` and
  `ALERT_TO`. No code changes needed.
