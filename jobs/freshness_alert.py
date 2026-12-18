"""
freshness_alert.py - emails the on-call person when Kloud Kart's numbers stop being fresh.

What it does:
    Every 10 seconds it measures how stale the data is: the longest any file
    has waited between landing and becoming queryable. If that passes 30
    seconds, it opens an incident and sends one email. When freshness is back
    under 30 seconds for three checks in a row, it closes the incident and
    sends one "recovered" email. Every incident is recorded in the
    freshness_incidents table.

How to run (a second process next to the job; needs the alerts profile):
    docker compose --profile alerts up -d
    docker compose exec spark python3 /opt/kloudkart/jobs/freshness_alert.py
    The emails appear in Mailpit: http://localhost:8025

Why it is a separate process:
    The commonest reason for stale numbers is the job itself stopping. A check
    inside the job would stop with it, so it couldn't report that.

How staleness is measured, each check:
    - files in the landing folder that are NOT yet queryable: now - landed time
    - files that became queryable since the last check: queryable - landed time
    The larger of the two is the "lag". Comparing the folder with ingest_files
    catches a stopped job, a stuck job and a slow job alike.

Settings (environment variables):
    STREAM_NAME         default events_v1   which stream's ingest_files to compare with
    ALERT_THRESHOLD_S   default 30          Nana's freshness bar
    ALERT_CHECK_S       default 10          seconds between checks
    ALERT_CLEAR_CHECKS  default 3           healthy checks in a row before "recovered"
    ALERT_REMIND_MIN    default 15          reminder email while an incident stays open
    ALERT_QUIET_MIN     default 10          a new breach this soon after a clear reopens the
                                            same incident, without a new email
    ALERT_TO            default oncall@kloudkart.local
    SMTP_HOST, SMTP_PORT default mailpit, 1025

Decisions and their reasons: decisions/DECISIONS-AND-ASSUMPTIONS.md, D-28 to D-31.
"""
import os
import smtplib
import time
from datetime import datetime, timezone
from email.message import EmailMessage

import psycopg

# ---------------------------------------------------------------- settings
LANDING = os.environ["LANDING_DIR"]
STREAM = os.environ.get("STREAM_NAME", "events_v1")
THRESHOLD = float(os.environ.get("ALERT_THRESHOLD_S", "30"))
CHECK_EVERY = float(os.environ.get("ALERT_CHECK_S", "10"))
CLEAR_AFTER = int(os.environ.get("ALERT_CLEAR_CHECKS", "3"))
REMIND_EVERY = 60 * float(os.environ.get("ALERT_REMIND_MIN", "15"))
QUIET_AFTER_CLEAR = 60 * float(os.environ.get("ALERT_QUIET_MIN", "10"))
ALERT_TO = os.environ.get("ALERT_TO", "oncall@kloudkart.local")
SMTP_HOST = os.environ.get("SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "1025"))

# Start of time: the first check fetches every load newer than this (the whole history).
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# What the on-call person does first; repeated in every alert email.
FIRST_RESPONSE = """First response (docs/runbook.md, section 5):
1. Is the streaming job running? Its terminal, or docker compose logs --tail 5 pipeline in
   automatic-restart mode. If it has stopped, restart it (runbook section 6).
2. Is the database up? docker compose ps - db must be "healthy".
3. If the job is running and printing, wait one minute and re-check (runbook 4.2).
4. Still behind: leave the job running, note the batch times, tell the owner. Delete nothing.
Nothing is lost while this is open: files wait in the landing folder."""


def finite(lag):
    """A lag that can be recorded: an unknown lag (database unreachable) counts as 0."""
    return 0.0 if lag == float("inf") else lag


def log(msg):
    print(f"{datetime.now(timezone.utc):%H:%M:%S} {msg}", flush=True)


def send_email(subject, body):
    """Send one email. A mail failure is logged, never fatal: the watcher keeps checking."""
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = "pipeline@kloudkart.local", ALERT_TO, subject
    msg.set_content(body)
    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as smtp:
            smtp.send_message(msg)
        log(f"EMAIL sent: {subject}")
        return True
    except OSError as e:
        log(f"EMAIL FAILED ({e}): {subject}")
        return False


def landed_files():
    """Every event file in the landing folder, with its landed (modification) time."""
    with os.scandir(LANDING) as entries:
        return {e.name: e.stat().st_mtime for e in entries
                if e.name.startswith("events_") and e.name.endswith(".csv")}


def measure(db, loaded, since):
    """One check. Returns (lag in seconds, files waiting, newest queryable_at seen)."""
    now = time.time()
    # Files that became queryable since the last check, and how long each took.
    new = db.execute(
        "SELECT source_file, queryable_at, extract(epoch FROM queryable_at - landed_at) "
        "FROM ingest_files WHERE stream_name = %s AND queryable_at > %s",
        (STREAM, since)).fetchall()
    loaded.update(r[0] for r in new)
    # On the very first check this returns the whole history: it only fills
    # `loaded`, so an old slow file can't raise an alert about the present.
    first_check = since == EPOCH
    since = max([since] + [r[1] for r in new])
    lag_loaded = 0.0 if first_check else max([float(r[2]) for r in new], default=0.0)
    # Files that have landed but are not yet queryable: their age so far.
    waiting = [now - t for name, t in landed_files().items() if name not in loaded]
    return max([lag_loaded] + waiting), len(waiting), since


def save(incident, closing=False):
    """Write the incident to freshness_incidents. If the database is down this
    fails quietly and is retried at the next check, so no record is lost."""
    try:
        with psycopg.connect() as db:
            if incident["id"] is None:
                incident["id"] = db.execute(
                    "INSERT INTO freshness_incidents (stream_name, opened_at, worst_lag_s, emails_sent) "
                    "VALUES (%s, to_timestamp(%s), %s, %s) RETURNING incident_id",
                    (STREAM, incident["opened"], round(incident["worst"], 1),
                     incident["emails"])).fetchone()[0]
            db.execute(
                "UPDATE freshness_incidents SET worst_lag_s = %s, emails_sent = %s, "
                "cleared_at = CASE WHEN %s THEN now() END WHERE incident_id = %s",
                (round(incident["worst"], 1), incident["emails"], closing, incident["id"]))
    except psycopg.Error as e:
        log(f"could not record incident yet ({e.__class__.__name__}); will retry")


def main():
    loaded = set()                  # files already queryable (grows as the job loads more)
    since = EPOCH                   # fetch loads newer than this
    incident = None                 # the open incident, if any
    last = None                     # the most recently closed incident
    healthy_streak = 0
    last_heartbeat = 0.0
    log(f"watching {LANDING} for stream {STREAM}: threshold {THRESHOLD:.0f} s, "
        f"check every {CHECK_EVERY:.0f} s, email to {ALERT_TO}")

    while True:
        now = time.time()
        # ---- measure ----
        try:
            with psycopg.connect() as db:          # connection details from PG* variables
                lag, n_waiting, since = measure(db, loaded, since)
            cause = f"{n_waiting} files waiting to load"
        except psycopg.Error as e:
            # The database being down is itself a reason the numbers are stale.
            lag, cause = float("inf"), f"analytics database unreachable ({e.__class__.__name__})"
        lag_text = "unknown" if lag == float("inf") else f"{lag:.0f} s"

        # ---- decide ----
        if lag > THRESHOLD:
            healthy_streak = 0
            if incident is None and last and now - last["closed"] < QUIET_AFTER_CLEAR:
                # Stale again soon after clearing: the same problem, so reopen it
                # without a new email (avoids a stream of emails when it flaps).
                incident, last = last, None
                log(f"STALE again within {QUIET_AFTER_CLEAR/60:.0f} min: "
                    f"incident {incident['id']} reopened, no new email ({lag_text}, {cause})")
            elif incident is None:
                # worst holds measured lags only: "database unreachable" has no number,
                # and an infinite value can't be stored in worst_lag_s.
                incident = {"id": None, "opened": now, "worst": finite(lag), "last_email": now,
                            "emails": 0}
                incident["emails"] += send_email(
                    f"[Kloud Kart] Numbers are STALE: {lag_text} behind (limit {THRESHOLD:.0f} s)",
                    f"Shopper data is {lag_text} behind; the limit is {THRESHOLD:.0f} s.\n"
                    f"Cause seen: {cause}.\n\n{FIRST_RESPONSE}")
                log(f"STALE: incident opened ({lag_text}, {cause})")
            elif now - incident["last_email"] >= REMIND_EVERY:
                # One reminder per REMIND_EVERY while it stays stale, never every check.
                incident["emails"] += send_email(
                    f"[Kloud Kart] STILL STALE: {lag_text} behind, open "
                    f"{(now - incident['opened'])/60:.0f} min",
                    f"Cause seen: {cause}.\n\n{FIRST_RESPONSE}")
                incident["last_email"] = now
            incident["worst"] = max(incident["worst"], finite(lag))
            save(incident)
        else:
            healthy_streak += 1
            # Close only after several healthy checks in a row, so one good batch in
            # a bad patch doesn't send "recovered" and then "stale" again.
            if incident is not None and healthy_streak >= CLEAR_AFTER:
                incident["emails"] += send_email(
                    f"[Kloud Kart] RECOVERED: numbers fresh again ({lag_text})",
                    f"Stale for {(now - incident['opened'])/60:.1f} min; "
                    f"worst lag {incident['worst']:.0f} s.")
                save(incident, closing=True)
                log(f"RECOVERED: incident {incident['id']} closed ({lag_text})")
                incident["closed"] = now
                last, incident = incident, None

        # A heartbeat once a minute, so the log shows the watcher is alive. Timed by
        # the clock since the last one, so slow checks can never skip it.
        if now - last_heartbeat >= 60:
            log(f"check: lag {lag_text}, {cause}, {'INCIDENT OPEN' if incident else 'fresh'}")
            last_heartbeat = now
        time.sleep(CHECK_EVERY)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:          # Ctrl+C: stop cleanly, no traceback
        log("watcher stopped")
