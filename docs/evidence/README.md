# Evidence

Every number in the documents comes from a real run on the machine described
in `docs/resilience_tests.md`. Each folder holds the output of one test,
saved as UTF-8 straight from PowerShell (D-27). The documents name evidence
by file name; this table says which folder it is in.

| Folder | Test | Written up in |
|---|---|---|
| `01_diagnosis` | Profile of last month's feed (598 files, 47,437 rows) | `data_findings.md` |
| `02_run1` | First full run: per-batch and per-file records, job log, lateness | `latency_report.md`, ADR-003 |
| `03_alert` | Freshness alert demo: watcher log, Mailpit emails, incidents, check after | `freshness_alert.md` |
| `04_resilience` | Files out of order; a file read while still being written (F-16) | `resilience_tests.md` |
| `05_load_test` | Load test results, both power settings | ADR-004 |
| `06_improvement` | Automatic restart: job killed, restarted itself | `improvement.md` |
| `07_incident` | Damaged-checkpoint incident excerpt; one-job-per-stream lock test | `postmortem.md`, D-41 |
| `08_drill2` | Scoreboard change shipped mid-feed, with its checks | `postmortem.md`, D-42 |
| `09_kafka` | Stretch: the same job reading a Kafka topic, with a replay | ADR-005 |
| `10_drill1` | Drill 1: job killed mid-batch, restarted by hand from the runbook | runbook 6, `postmortem.md` |
| `11_new_checkpoint` | Forced new checkpoint (`events_v2`): history re-read, duplicate-safe | runbook 8.1, `postmortem.md` |
| `12_clean_clone` | Fresh clone, README steps only: same counts as run 1 | `clean_clone_test.md` |
