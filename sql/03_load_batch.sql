-- 03_load_batch.sql - moves one staged micro-batch into place, in one transaction.
--
-- Called by the Spark job once per micro-batch:   SELECT load_batch(stream, batch_id);
--
-- Everything below happens inside that single call, so it is all-or-nothing.
-- If the job dies before the call finishes, nothing is kept and Spark simply
-- re-runs the batch. If it dies after the call but before Spark records the
-- batch as done, the re-run finds the batch in batch_log and does nothing.
-- Either way, no event is lost and none is counted twice.
--
-- Safe to run again (CREATE OR REPLACE).
-- Needs the scoreboard_v2 table (sql/05_scoreboard_v2.sql). On a fresh setup,
-- run every file in number order before starting the job.

CREATE OR REPLACE FUNCTION load_batch(p_stream text, p_batch bigint)
RETURNS text
LANGUAGE plpgsql
SET timezone = 'UTC'          -- minutes and days are cut in UTC (= Ghana time)
AS $$
DECLARE
    n_total int;
    n_loaded int;
    n_quarantined int;
BEGIN
    -- 1. Already committed? Then this is a re-run after a crash: do nothing.
    IF EXISTS (SELECT 1 FROM batch_log WHERE stream_name = p_stream AND batch_id = p_batch) THEN
        DELETE FROM stage_events WHERE stream_name = p_stream AND batch_id = p_batch;
        RETURN format('batch %s already loaded, skipped', p_batch);
    END IF;

    SELECT count(*) INTO n_total
    FROM stage_events WHERE stream_name = p_stream AND batch_id = p_batch;

    -- 2. Store new valid events. DISTINCT ON keeps the first copy of each
    --    event_id within the batch (earliest file, then earliest row);
    --    ON CONFLICT skips any event_id already stored by an earlier batch.
    --    RETURNING hands back only the rows actually inserted: the new events.
    CREATE TEMP TABLE new_events ON COMMIT DROP AS
    WITH inserted AS (
        INSERT INTO raw_events (event_id, event_time, session_id, customer_id, product_id,
                                category, event_type, quantity, unit_price, currency,
                                device, city, raw_line, content_hash, source_file, row_seq,
                                landed_at, loaded_at, stream_name, batch_id)
        SELECT DISTINCT ON (event_id)
               event_id, event_time, session_id, customer_id, product_id,
               category, event_type, quantity, unit_price, currency,
               device, city, raw_line, content_hash, source_file, row_seq,
               landed_at, clock_timestamp(), stream_name, batch_id
        FROM stage_events
        WHERE stream_name = p_stream AND batch_id = p_batch AND reason IS NULL
        ORDER BY event_id, source_file, row_seq
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_time, category, event_type, city    -- city: for scoreboard_v2
    )
    SELECT * FROM inserted;
    SELECT count(*) INTO n_loaded FROM new_events;

    -- 3. Quarantine: rows Spark rejected, plus valid-looking rows whose
    --    event_id is already stored with DIFFERENT content (F-06).
    --    An exact copy (same content) is a plain duplicate and is not quarantined.
    --    ON CONFLICT: a bad row already quarantined (e.g. re-uploaded) is not stored again.
    INSERT INTO quarantine (quarantine_key, reason, raw_line, source_file, landed_at,
                            quarantined_at, stream_name, batch_id)
    SELECT md5(s.raw_line),
           coalesce(s.reason, 'F-06 event_id reused with different content'),
           s.raw_line, s.source_file, s.landed_at, clock_timestamp(), s.stream_name, s.batch_id
    FROM stage_events s
    LEFT JOIN raw_events r ON r.event_id = s.event_id
    WHERE s.stream_name = p_stream AND s.batch_id = p_batch
      AND (s.reason IS NOT NULL OR r.content_hash <> s.content_hash)
    ON CONFLICT (quarantine_key) DO NOTHING;
    GET DIAGNOSTICS n_quarantined = ROW_COUNT;     -- rows newly quarantined by this batch

    -- 4. Scoreboard: add only the NEW events, per minute and category.
    --    If the row for that minute already exists, its counts go up;
    --    otherwise it is created.
    INSERT INTO scoreboard AS sb (minute, category, views, cart_adds, purchases, updated_at)
    SELECT date_trunc('minute', event_time), category,
           count(*) FILTER (WHERE event_type = 'view'),
           count(*) FILTER (WHERE event_type = 'add_to_cart'),
           count(*) FILTER (WHERE event_type = 'purchase'),
           clock_timestamp()
    FROM new_events
    GROUP BY 1, 2
    ON CONFLICT (minute, category) DO UPDATE
       SET views      = sb.views     + EXCLUDED.views,
           cart_adds  = sb.cart_adds + EXCLUDED.cart_adds,
           purchases  = sb.purchases + EXCLUDED.purchases,
           updated_at = EXCLUDED.updated_at;

    -- 4b. Scoreboard v2 (Drill 2, D-42): the same NEW events, per 5-minute
    --     window, category and city. Same rule as step 4, so it can never
    --     count a duplicate either. Table and history: sql/05_scoreboard_v2.sql.
    INSERT INTO scoreboard_v2 AS sb (window_start, category, city, views, cart_adds,
                                     purchases, updated_at)
    SELECT date_bin('5 minutes', event_time, timestamptz '2000-01-01 00:00+00'),  -- 5-min window
           category,
           coalesce(nullif(city, ''), 'Unknown'),                -- blank city -> 'Unknown'
           count(*) FILTER (WHERE event_type = 'view'),
           count(*) FILTER (WHERE event_type = 'add_to_cart'),
           count(*) FILTER (WHERE event_type = 'purchase'),
           clock_timestamp()
    FROM new_events
    GROUP BY 1, 2, 3
    ON CONFLICT (window_start, category, city) DO UPDATE
       SET views      = sb.views     + EXCLUDED.views,
           cart_adds  = sb.cart_adds + EXCLUDED.cart_adds,
           purchases  = sb.purchases + EXCLUDED.purchases,
           updated_at = EXCLUDED.updated_at;

    -- 5. Per-file record: where every row of every file went.
    --    duplicate = total - loaded - quarantined, so each file always adds up.
    INSERT INTO ingest_files (stream_name, source_file, file_size, landed_at, batch_id,
                              rows_total, rows_loaded, rows_quarantined, rows_duplicate,
                              queryable_at)
    SELECT f.stream_name, f.source_file, f.file_size, f.landed_at, p_batch,
           f.n, coalesce(l.n, 0), coalesce(q.n, 0),
           f.n - coalesce(l.n, 0) - coalesce(q.n, 0),
           clock_timestamp()
    FROM (SELECT stream_name, source_file, max(file_size) AS file_size,
                 max(landed_at) AS landed_at, count(*) AS n
          FROM stage_events WHERE stream_name = p_stream AND batch_id = p_batch
          GROUP BY 1, 2) f
    LEFT JOIN (SELECT source_file, count(*) AS n FROM raw_events
               WHERE stream_name = p_stream AND batch_id = p_batch GROUP BY 1) l
           USING (source_file)
    LEFT JOIN (SELECT source_file, count(*) AS n FROM quarantine
               WHERE stream_name = p_stream AND batch_id = p_batch GROUP BY 1) q
           USING (source_file)
    ON CONFLICT (stream_name, source_file) DO NOTHING;

    -- 6. Mark the batch as committed, then clear its staging rows.
    INSERT INTO batch_log (stream_name, batch_id, files, rows_total, rows_loaded,
                           rows_quarantined, rows_duplicate, committed_at)
    SELECT p_stream, p_batch, count(DISTINCT source_file), n_total, n_loaded,
           n_quarantined, n_total - n_loaded - n_quarantined, clock_timestamp()
    FROM stage_events WHERE stream_name = p_stream AND batch_id = p_batch;

    DELETE FROM stage_events WHERE stream_name = p_stream AND batch_id = p_batch;

    RETURN format('batch %s: %s rows -> %s loaded, %s quarantined, %s duplicate',
                  p_batch, n_total, n_loaded, n_quarantined, n_total - n_loaded - n_quarantined);
END;
$$;
