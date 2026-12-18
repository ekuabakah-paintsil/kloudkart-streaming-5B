"""
stream_events.py - Kloud Kart's live shopper-event pipeline (Spark Structured Streaming).

What it does:
    Watches the landing folder and, as each events_*.csv file lands, reads it,
    checks and cleans every row, and loads the batch into PostgreSQL:
        valid rows    -> raw_events (once per event_id) and the live scoreboard
        rejected rows -> quarantine, with the finding number as the reason
    It keeps running until stopped. Progress is kept in the checkpoint, so a
    restart carries on from the last finished micro-batch.

How to run (from the project folder on the host):
    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py

Settings (environment variables; the compose file and .env provide the first two groups):
    LANDING_DIR, CHECKPOINT_DIR                      folders inside the container
    PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD   database connection
    STREAM_NAME      default events_v1   name of this stream and its checkpoint folder
    TRIGGER_SECONDS  default 5           how often Spark looks for new files
    LATE_LIMIT_HOURS default 48          events older than this on arrival are quarantined
    SOURCE           default folder      folder, or kafka to read the topic instead (stretch, ADR-005)
    KAFKA_BOOTSTRAP, KAFKA_TOPIC         broker (set by the compose file) and topic (default shopper-events)

How a batch is written (decisions log D-13 to D-17):
    1. Spark parses and checks the batch and gives each rejected row a reason.
    2. The whole batch is appended to stage_events over JDBC.
    3. One call to load_batch() moves it into place in a single transaction.
    If the job dies anywhere in between, the batch is simply run again, and
    load_batch() guarantees that nothing is stored or counted twice.

One job per stream (post-mortem action A-1, decisions log D-41):
    At start-up the job takes a PostgreSQL lock named after its stream and holds
    it until it stops. A second copy on the same stream can't get the lock, so it
    exits at once with a clear message, before it can touch the checkpoint.
    PostgreSQL releases the lock by itself when the job dies, so a restart
    (by hand or by Docker) always gets it back.

Assumptions:
    - The catalogue is product ids 9001-9026, as measured in data_findings.md (D-08).
    - No password is written anywhere: it is read from the environment at start-up.
"""
import os
import sys
import time

import psycopg
from pyspark.sql import SparkSession, functions as F

# ---------------------------------------------------------------- settings
LANDING = os.environ["LANDING_DIR"]
STREAM = os.environ.get("STREAM_NAME", "events_v1")
CHECKPOINT = os.path.join(os.environ["CHECKPOINT_DIR"], STREAM)
TRIGGER = f"{int(os.environ.get('TRIGGER_SECONDS', '5'))} seconds"
LATE_LIMIT_HOURS = int(os.environ.get("LATE_LIMIT_HOURS", "48"))
LOCK_DB = None      # the connection holding this stream's lock; set in main()
SOURCE = os.environ.get("SOURCE", "folder")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "shopper-events")
if SOURCE not in ("folder", "kafka"):       # a typo must not silently fall back to the folder
    sys.exit(f"SOURCE must be folder or kafka, not {SOURCE!r}")

# JDBC needs the password passed in; it comes from the environment, never from code.
JDBC_URL = (f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/"
            f"{os.environ['PGDATABASE']}?reWriteBatchedInserts=true")  # sends inserts in bulk
JDBC_PROPS = {"user": os.environ["PGUSER"], "password": os.environ["PGPASSWORD"],
              "driver": "org.postgresql.Driver"}

# The 13 columns a row can have (the 13th, ab_variant, is read and then ignored, F-15).
COLUMNS = ["event_id", "event_time", "session_id", "customer_id", "product_id",
           "category", "event_type", "quantity", "unit_price", "currency",
           "device", "city", "ab_variant"]
CSV_SCHEMA = ", ".join(f"{c} STRING" for c in COLUMNS)

# Splits a line on commas that are NOT inside quotes, so "Tema, Greater Accra"
# stays one field. Used only to count fields (F-09).
FIELD_SPLIT = r',(?=(?:[^"]*"[^"]*")*[^"]*$)'

# Every spelling seen in the feed, mapped to one standard name (F-03, F-12).
EVENT_TYPES = {"view": "view", "page_view": "view", "product_view": "view",
               "add_to_cart": "add_to_cart", "cart_add": "add_to_cart",
               "addtocart": "add_to_cart",
               "purchase": "purchase", "checkout": "purchase"}          # D-11
CATEGORIES = {"phones and accessories": "Phones and Accessories",
              "appliances": "Appliances", "fashion": "Fashion", "groceries": "Groceries"}


def lookup(mapping, key):
    """A Spark expression that translates `key` through `mapping`; unknown keys give NULL."""
    # create_map wants its keys and values in one flat list: k1, v1, k2, v2, ...
    flat = [F.lit(x) for pair in mapping.items() for x in pair]
    return F.create_map(*flat)[key]


# ---------------------------------------------------------------- cleaning
def clean(lines):
    """Turn raw lines into staged rows: cleaned fields plus a reason for any reject.
    Built-in Spark functions only, so everything runs inside Spark's engine."""
    rows = (lines
            # header lines are not data: works for files with or without a header (F-05)
            .where(~F.col("raw_line").startswith("event_id,") & (F.trim("raw_line") != ""))
            # how many fields the line really has; -1 keeps empty trailing fields
            .withColumn("n_fields", F.size(F.split("raw_line", FIELD_SPLIT, -1)))
            # split the line into named fields, respecting quotes ("Tema, Greater Accra")
            .withColumn("f", F.from_csv("raw_line", CSV_SCHEMA))
            # one trimmed column per field as it arrived: r_event_id, r_event_time, ...
            .select("*", *[F.trim(F.col(f"f.{c}")).alias(f"r_{c}") for c in COLUMNS[:12]]))

    # Time: try each of the four formats in the feed (F-13); try_ gives NULL, not an error.
    t = F.col("r_event_time")
    event_time = F.coalesce(
        F.try_to_timestamp(t, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(t, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        F.when(t.rlike("^[0-9]{13}$"), F.timestamp_millis(t.cast("long"))),   # epoch ms
        F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm")))                     # day first

    # Price: a plain number only; text like "GHS 240.00" or "1,240.00" gives NULL (F-08, D-12).
    price = F.expr("try_cast(r_unit_price AS DECIMAL(12,2))")
    currency = F.col("r_currency")

    rows = (rows
            .withColumn("event_time", event_time)
            .withColumn("quantity", F.expr("try_cast(r_quantity AS INT)"))
            .withColumn("product_id", F.expr("try_cast(r_product_id AS INT)"))
            .withColumn("event_type", lookup(EVENT_TYPES, F.lower("r_event_type")))
            # lower case, '&' -> 'and', single spaces: every variant maps to one category (F-12)
            .withColumn("category", lookup(CATEGORIES, F.regexp_replace(
                F.regexp_replace(F.lower("r_category"), "&", "and"), r"\s+", " ")))
            # pesewas -> cedis (F-01): the original stays in raw_line for checking
            .withColumn("unit_price", F.when(currency == "GHp", price / 100).otherwise(price)
                        .cast("decimal(12,2)"))
            .withColumn("currency", F.when(currency.isin("GHS", "GHp"), F.lit("GHS")))
            # "Tema, Greater Accra" -> "Tema": the suffix is wrong on non-Accra cities
            .withColumn("city", F.trim(F.split("r_city", ",")[0])))

    # How late the event is: seconds between it happening and its file landing.
    # (A timestamp cast to long is seconds since 1970, so the difference is in seconds.)
    late_seconds = F.col("landed_at").cast("long") - F.col("event_time").cast("long")

    # The first failing check gives the reason. Order: broken structure first, then
    # each field, then lateness, so a row with several problems gets the most basic one.
    reason = (F.when(F.col("n_fields") < 12, "F-09 truncated row")
              # defensive: never seen in the feed, so it has no finding number
              .when(F.col("r_event_id").isNull(), "missing event_id")
              .when(F.col("event_time").isNull(), "F-11 event_time blank or unreadable")
              .when(F.col("unit_price").isNull(), "F-08 unit_price blank or not a number")
              # an unreadable quantity counts as 0 here (none in the feed)
              .when(F.coalesce(F.col("quantity"), F.lit(0)) <= 0, "F-07 quantity zero or negative")
              .when(~F.coalesce(F.col("product_id").between(9001, 9026), F.lit(False)),
                    "F-10 product_id blank or not in catalogue")
              .when(F.col("event_type").isNull(), "F-03 unknown event_type")
              .when(F.col("category").isNull(), "F-12 unknown category")
              .when(F.col("currency").isNull(), "F-01 unknown currency")
              .when(late_seconds > LATE_LIMIT_HOURS * 3600,
                    f"F-04 more than {LATE_LIMIT_HOURS} h late")
              .when(late_seconds < -300, "F-04 event_time more than 5 min in the future"))

    # Fingerprint of the cleaned content: tells an exact copy from a reused id (F-06).
    content_hash = F.md5(F.concat_ws("|", F.col("event_time").cast("string"), "r_session_id",
                                     "r_customer_id", "product_id", "category", "event_type",
                                     "quantity", "unit_price", "r_device", "city"))

    # Exactly the columns of stage_events, in its order (cleaned names, not r_ ones).
    return rows.select(
        F.lit(STREAM).alias("stream_name"), "batch_id", "source_file",
        F.monotonically_increasing_id().alias("row_seq"),     # keeps file order within the batch
        "file_size", "landed_at", "raw_line", reason.alias("reason"),
        content_hash.alias("content_hash"),
        F.col("r_event_id").alias("event_id"), "event_time",
        F.col("r_session_id").alias("session_id"), F.col("r_customer_id").alias("customer_id"),
        "product_id", "category", "event_type", "quantity", "unit_price", "currency",
        F.col("r_device").alias("device"), "city")


# ---------------------------------------------------------------- writing
def hold_stream_lock():
    """Take this stream's lock and keep its connection open for the job's whole life.
    Exits if another job already holds it (two jobs on one checkpoint damage it)."""
    lock_db = psycopg.connect(autocommit=True)       # stays open: closing it frees the lock
    # try_ returns false at once instead of waiting; the key is a number made from the name
    got_it = lock_db.execute("SELECT pg_try_advisory_lock(hashtext(%s))",
                             (f"kloudkart-stream:{STREAM}",)).fetchone()[0]
    if not got_it:
        print(f"another job is already running stream {STREAM}: not starting a second copy. "
              "Stop the other one first (runbook section 9).", flush=True)
        sys.exit(1)
    return lock_db


def write_batch(batch, batch_id):
    """Called by Spark once per micro-batch, with that batch as a normal DataFrame."""
    started = time.time()
    # Cheap check that the lock's connection is still alive. If the database
    # restarted, the lock is gone: this fails, the job stops, and the restart
    # takes the lock again rather than running unguarded.
    LOCK_DB.execute("SELECT 1")
    # Tag every row with its batch number, then clean and check it.
    batch = batch.withColumn("batch_id", F.lit(batch_id))
    if SOURCE == "kafka":
        # one ingest_files row per file piece: "events_000012_....csv#b7"
        batch = batch.withColumn("source_file",
                                 F.concat_ws("#b", "source_file", F.lit(str(batch_id))))
    staged = clean(batch)

    with psycopg.connect(autocommit=True) as db:    # connection details from PG* variables
        # Clear anything a crashed earlier attempt of this batch left in staging.
        db.execute("DELETE FROM stage_events WHERE stream_name = %s AND batch_id = %s",
                   (STREAM, batch_id))
        staged.write.jdbc(JDBC_URL, "stage_events", mode="append", properties=JDBC_PROPS)
        # One transaction moves the batch into raw_events, quarantine and the scoreboard.
        result = db.execute("SELECT load_batch(%s, %s)", (STREAM, batch_id)).fetchone()[0]

    print(f"{time.strftime('%H:%M:%S')} {result} ({time.time() - started:.1f} s)", flush=True)


# ---------------------------------------------------------------- the sources
# Both give the same four columns, so everything after this point is identical.
def read_folder(spark):
    """Each new events_*.csv file, read once, line by line, as text.
    Files whose names start with "." (the writer's .partial files) are ignored by Spark."""
    return (spark.readStream.format("text")
            .option("pathGlobFilter", "events_*.csv")
            .load(LANDING)
            .select(F.col("value").alias("raw_line"),
                    F.col("_metadata.file_name").alias("source_file"),
                    F.col("_metadata.file_size").alias("file_size"),
                    F.col("_metadata.file_modification_time").alias("landed_at")))


def read_kafka(spark):
    """The same feed from the topic: one message = one CSV row (the generator's header
    describes the layout). Its position is kept in this stream's checkpoint, as for files."""
    msgs = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")      # a new checkpoint starts at the oldest kept message
            .option("includeHeaders", "true")           # batch_file travels as a message header
            .load())
    # the batch_file header: the file name this row would have had in folder mode
    batch_file = F.expr("cast(filter(headers, h -> h.key = 'batch_file')[0].value as string)")
    return msgs.select(
        F.col("value").cast("string").alias("raw_line"),
        # A file's rows can be split across partitions and micro-batches, and
        # ingest_files keeps one row per name, so each piece is named per batch
        # in write_batch(). The batch is not known yet here.
        batch_file.alias("source_file"),
        F.lit(None).cast("long").alias("file_size"),    # no file, so no size (the F-16 check is folder-only)
        F.col("timestamp").alias("landed_at"))          # when the broker received the message


# ---------------------------------------------------------------- the stream
def main():
    global LOCK_DB
    # Before Spark starts (and before the checkpoint is opened), claim the stream.
    LOCK_DB = hold_stream_lock()

    spark = (SparkSession.builder.appName(f"kloudkart-{STREAM}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")     # = the container's 2 CPUs
             .config("spark.ui.showConsoleProgress", "false")  # one clean log line per batch
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    lines = read_kafka(spark) if SOURCE == "kafka" else read_folder(spark)

    # For every micro-batch, call write_batch(). The checkpoint records which
    # files each batch covered and which batches finished, so a restart resumes.
    query = (lines.writeStream
             .foreachBatch(write_batch)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .queryName(STREAM)
             .start())
    origin = f"topic {KAFKA_TOPIC}" if SOURCE == "kafka" else LANDING
    print(f"streaming {origin} -> PostgreSQL as {STREAM}, every {TRIGGER}", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
