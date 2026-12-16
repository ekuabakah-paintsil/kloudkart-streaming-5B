# ADR-005: Swapping the Folder for a Queue (Stretch)

**Author:** Ekua Micah Abakah-Paintsil
**Status:** Tested 16 Dec 2026. **Recommendation (16 Dec 2026): don't swap yet; review by 30 June 2027** (see the end).
**Evidence:** `docs/evidence/09_kafka/` (`kafka_steps.txt`, `kafka_check.txt`,
`kafka_topic_offsets.txt`, `kafka_check_db.txt`, `kafka_check_v2.txt`)

## Context

Nana doesn't need a queue today, but she has been burned by rework, so the
question is what moving from files in a folder to a Kafka topic would really
cost. The lab's Redpanda broker (Kafka API) was started, a topic
`shopper-events` was created with **3 partitions**, and the generator
published the feed with `--sink kafka`: one message per row, keyed by
`session_id`, with the would-be file name in a `batch_file` header.

## What changed in the code, and what didn't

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

## Result: same tables, same guarantees

| Test | Result |
|---|---|
| **Live feed through the topic** (cohort `kafka1`, 3 min) | 37 batches, 5,008 rows = 4,849 loaded + 130 quarantined + 29 duplicate |
| **The re-upload replayed onto the topic** (`--replay .\landing --sink kafka`) | 10 batches, **7,983 rows: 0 loaded, 0 quarantined, 7,983 duplicate**. Events first loaded from the folder were recognised when they came back through the queue. |
| **Every message read once** | The job read 12,991 messages = the topic's high watermarks 4,248 + 4,289 + 4,454 = **12,991** |
| **Everything still adds up** (both streams) | 360 files or pieces, 28,894 rows = 20,225 + 542 + 8,127, `adds_up` t; tables agree; staging empty; both scoreboards equal a recount (0 differences) |
| **Restart** (job stopped and started again) | No batch at all until new messages arrived. Then a 30-second feed (cohort `kafka2`) was read in small batches (206, 305, 122 rows), continuing from batch 46 to 47. Nothing was read twice. |

## Where the job's position is kept, and why it matters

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

## Partitions: ordering and scaling

- **Ordering** is kept only **within** a partition. Messages are keyed by
  `session_id`, so one shopper's session stays in order; across the 3
  partitions there is no order. That is fine here: the scoreboard counts by
  the time an event happened, not the order it arrived (ADR-003), and
  duplicates are caught by `event_id` whatever the order.
- **Scaling:** Spark reads one partition per task, so 3 partitions allow up to
  3 readers in parallel. The container has 2 CPUs, so 3 is already enough.
  Partitions can be added later but not removed, and adding them moves keys to
  new partitions. Choose the count once, for the expected peak.

## How long the broker keeps messages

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

## Should Kloud Kart make the swap, and when?

**Not now.** The folder works, is proven, and the load is far below what it
handles (ADR-004: fresh to 1,000 events/s vs a 160/s peak). A broker is
another service to run, watch and back up, and the freshness alert would
need rewriting.

**Swap when one of these happens:**
1. Volume nears the ADR-004 review point (~500 events/s), where listing a
   growing folder becomes the bottleneck.
2. A second system needs the same feed (a broker serves many readers; a
   folder doesn't).
3. The web team can publish to a topic directly. That also removes F-16
   (half-written files) at the source.

**What the swap would cost then:** about a day. This test shows the job
change is small and safe; the real work is running the broker, setting
retention to 7 days, and rewriting the freshness check to use topic lag.

## Recommendation (dated)

**16 December 2026: keep the folder. Review the swap by 30 June 2027**, or
sooner if any trigger above happens first (volume near 500 events/s, a second
consumer, or the web team able to publish to a topic). At that review, check
the measured peak against ADR-004 and decide.
