-- 06_switch_readers.sql - Drill 2, last step: what Nana reads now comes from scoreboard_v2.
--
-- Run only AFTER tools/check_scoreboard_v2.sql shows 0 differences (runbook 7.2 step 9):
--   Get-Content sql\06_switch_readers.sql -Raw | docker compose exec -T db psql -U kloudkart -d kloudkart -1 -v ON_ERROR_STOP=1 -f -
--
-- The view keeps its name, so anything already reading scoreboard_last_hour
-- carries on without a change on their side. Its columns change (5-minute
-- window, city), so it is dropped and created again, in one transaction:
-- a reader sees either the old view or the new one, never neither.
--
-- To undo: run the scoreboard_last_hour part of 02_scoreboard.sql again.
-- The old per-minute scoreboard is still kept up to date by load_batch().

DROP VIEW IF EXISTS scoreboard_last_hour;

-- The last hour, newest window first, with the cart-to-purchase rate per city.
CREATE VIEW scoreboard_last_hour AS
SELECT window_start,
       category,
       city,
       views,
       cart_adds,
       purchases,
       -- purchases per cart add; NULLIF avoids dividing by zero when there are no cart adds
       round(purchases::numeric / NULLIF(cart_adds, 0), 2) AS purchases_per_cart_add,
       updated_at
FROM scoreboard_v2
WHERE window_start >= now() - interval '1 hour'
ORDER BY window_start DESC, category, city;
