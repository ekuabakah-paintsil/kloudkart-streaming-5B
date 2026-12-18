# ADR-005: Keep the folder feed for now; the same job can switch to a queue with a small change (review by 2027-06-30)

- **Status:** Accepted (stretch, tested)
- **Date:** 2026-12-16
- **Decision owner:** Ekua Micah Abakah-Paintsil

Evidence: `docs/evidence/09_kafka/` (`kafka_steps.txt`, `kafka_check.txt`,
`kafka_topic_offsets.txt`, `kafka_check_db.txt`, `kafka_check_v2.txt`); proof
query `tools/kafka_check.sql`.

## Context

Nana doesn't need a queue today, but she has been burned by rework, so the
question is what moving from files in a folder to a Kafka topic would really
cost. The lab's Redpanda broker (Kafka API) was started, a topic
`shopper-events` was created with **3 partitions**, and the generator
published the feed with `--sink kafka`: one message per row, keyed by
`session_id`, with the would-be file name in a `batch_file` header.

### What changed in the code, and what didn't

| Part | Changed? |
|---|---|
| `jobs/stream_events.py`: where the rows come from | **Yes, about 35 lines.** A setting `SOURCE=kafka` picks a second reader. It turns each message into the same four columns the folder reader gives: the row text, a "file" name (from the `batch_file` header), no file size, and the broker's receive time as the landing time. |
| Naming of a "file" | **Yes, one line.** A file's rows are spread over partitions and micro-batches, so each piece is recorded as `<file>#b<batch>` to keep one `ingest_files` row per piece. |
| Cleaning and every check (F-01 to F-15) | No |
| `load_batch()`, the tables, both scoreboards, duplicate safety | No |
| Checks (`check_db.sql`, `check_scoreboard_v2.sql`) | No. One new proof file, `tools/kafka_check.sql`. |
| Freshness watcher | **Would need changing** (not done). It compares the folder with what was loaded. With a topic, "lag" is the topic's newest offset minus the job's. |
| F-16 check and repair (`check_files.py`) | **No longer needed.** A message arrives whole; there is no half-written file. |

The swap was cheap in code because the guarantees were never in the
source. They are in the database: an event is stored once by `event_id`,
in one transaction per batch (ADR-001, ADR-002).

### The test: same tables, same guarantees

| Test | Result |
|---|---|
| **Live feed through the topic** (cohort `kafka1`, 3 min) | 37 batches, 5,008 rows = 4,849 loaded + 130 quarantined + 29 duplicate |
| **The re-upload replayed onto the topic** (`--replay .\landing --sink kafka`) | 10 batches, **7,983 rows: 0 loaded, 0 quarantined, 7,983 duplicate**. Events first loaded from the folder were recognised when they came back through the queue. |
| **Every message read once** | The job read 12,991 messages = the topic's high watermarks 4,248 + 4,289 + 4,454 = **12,991** |
| **Everything still adds up** (both streams) | 360 files or pieces, 28,894 rows = 20,225 + 542 + 8,127, `adds_up` t; tables agree; staging empty; both scoreboards equal a recount (0 differences) |
| **Restart** (job stopped and started again) | No batch at all until new messages arrived. Then a 30-second feed (cohort `kafka2`) was read in small batches (206, 305, 122 rows), continuing from batch 46 to 47. Nothing was read twice. |

### Where the job's position is kept, and why it matters

**In Spark's checkpoint, not in the broker.** Spark's Kafka reader records
the offsets of each partition in the checkpoint's `offsets` folder, next to
the commit of each batch, exactly as it records file names in folder mode.
It doesn't use the broker's consumer-group offsets to decide where to start.
The restart test shows it: the job carried on from its own record.

- **On a restart:** the job resumes at the offsets of the last batch it
  started. If it died mid-batch, that batch is read again, and `load_batch()`
  either skips it (already committed) or loads it in full (ADR-001).
- **If the checkpoint is lost or damaged** (as happened in the post-mortem):
  a new checkpoint starts where `startingOffsets` says. We set **earliest**,
  so it re-reads everything the broker still holds. Every event already
  stored comes back as a duplicate (proved by the replay above), so this is
  safe; it just takes longer. Setting **latest** instead would silently skip
  whatever arrived while the job was down. It is never used here.
- **Why not consumer-group offsets:** the broker would only know what was
  *read*, not what was *committed to PostgreSQL*. Keeping the position next to
  the batch commit is what makes "read once, stored once" hold.

### Partitions: ordering and scaling

- **Ordering** is kept only **within** a partition. Messages are keyed by
  `session_id`, so one shopper's session stays in order; across the 3
  partitions there is no order. That is fine here: the scoreboard counts by
  the time an event happened, not the order it arrived (ADR-003), and
  duplicates are caught by `event_id` whatever the order.
- **Scaling:** Spark reads one partition per task, so 3 partitions allow up to
  3 readers in parallel. The container has 2 CPUs, so 3 is already enough.
  Partitions can be added later but not removed, and adding them moves keys to
  new partitions. Choose the count once, for the expected peak.

### How long the broker keeps messages

How long a topic keeps messages is its **retention**, a setting of the
topic, not of the job. It wasn't changed here (check it with
`docker compose exec redpanda rpk topic describe shopper-events -c`). What it
means for recovery:

- The job can be down, or rebuild a lost checkpoint, only as far back as
  retention reaches. Anything older is gone from the broker.
- The folder kept every file; the topic does not. So **retention must cover
  the longest outage plus the 48 h late limit** (ADR-003). We'd set at least
  **7 days**, so a long weekend outage still recovers in full.
- `raw_events` stays the permanent record. The topic is a delivery channel,
  not the archive.

## Decision

**On 16 December 2026 I recommend keeping the folder feed, and reviewing the
swap to a queue by 30 June 2027**, or sooner if one of the triggers below
happens. The job already reads a topic with `SOURCE=kafka`, so the swap, when
it comes, is a configuration and operations change, not a rewrite.

## Alternatives considered

### Alternative A: Swap to the queue now

- **How it would work:** Run the broker in production, have the website
  publish rows to `shopper-events`, and start the job with `SOURCE=kafka`.
- **Why it is attractive:** Removes half-written files (F-16) at the source,
  lets a second system read the same feed, and scales by partitions.
- **Why rejected:** Volume is far below what the folder handles (ADR-004:
  fresh to 1,000 events/s against a 160/s peak). A broker is another service
  to run, watch and back up, the freshness alert would need rewriting to use
  topic lag, and the website team would have to change how they publish,
  weeks before the fashion sale.

### Alternative B: Keep the job's position in the broker's consumer-group offsets

- **How it would work:** Commit offsets to the broker under a consumer group
  and start each run from the group's committed position.
- **Why it is attractive:** The position would survive losing the
  checkpoint, and broker tools could show lag directly.
- **Why rejected:** The broker would only know what was *read*, not what was
  *committed to PostgreSQL*. Keeping the position in the checkpoint, next to
  each batch commit, is what keeps "read once, stored once" true. A lost
  checkpoint is already safe: a new one reads from the earliest kept message
  and every event already stored comes back as a duplicate.

### Alternative C: Never plan for a queue

- **How it would work:** Leave the job folder-only.
- **Why it is attractive:** Less code and less to explain.
- **Why rejected:** Nana has been burned by rework. Testing the swap now cost
  about 35 lines in one file and proved the guarantees carry over, so a
  later move won't start from scratch.

## Consequences

- **What this buys:** A proven, cheap path to a queue. The guarantees live
  in the database (ADR-001, ADR-002), so the source can change without
  touching them.
- **What this costs:** Nothing extra today. The Kafka reader stays in the
  code, off by default, and is tested.
- **What it costs the client if I am wrong:** If volume or a second consumer
  arrives sooner than expected, the swap still needs about a day: running the
  broker, setting retention to at least 7 days, and rewriting the freshness
  check to use topic lag.
- **What would make me revisit this:** any one of these, which would make the
  swap worth its cost before 30 June 2027:
  1. Volume nears the ADR-004 review point (~500 events/s), where listing a
     growing folder becomes the bottleneck.
  2. A second system needs the same feed (a broker serves many readers; a
     folder doesn't).
  3. The web team can publish to a topic directly. That also removes F-16
     (half-written files) at the source.

## What this survives

| Event | Result | Evidence |
|---|---|---|
| A live feed through the topic | 5,008 rows = 4,849 loaded + 130 quarantined + 29 duplicate | `kafka_check.txt` |
| The re-upload replayed onto the topic | 7,983 rows: **0 loaded**, all duplicate | `kafka_check.txt`, `kafka_steps.txt` |
| Every message read exactly once | 12,991 read = topic high watermarks 4,248 + 4,289 + 4,454 | `kafka_topic_offsets.txt` |
| A job restart | Resumed from its checkpoint (batch 46 → 47); only new messages read | `kafka_steps.txt` |
| A lost checkpoint | New checkpoint reads from the earliest kept message; already-stored events come back as duplicates | ADR-002, `11_new_checkpoint/` |
| Both scoreboards after the swap | Equal to a recount, 0 differences | `kafka_check_v2.txt`, `kafka_check_db.txt` |
