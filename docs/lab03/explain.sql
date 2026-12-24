\set ON_ERROR_STOP on
-- Run in psql after the lab 03 migrations. Only the session's temporary copy is populated.
BEGIN;
CREATE TEMP TABLE trips (LIKE public.trips INCLUDING ALL) ON COMMIT DROP;
INSERT INTO pg_temp.trips (id, user_id, driver_id, start_latitude, start_longitude,
    end_latitude, end_longitude, price, status, started_at, finished_at, last_position_at)
SELECT gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 59, 30, 60, 31, 1450,
       CASE WHEN i <= 5000 THEN 'active' ELSE 'completed' END,
       now() - interval '1 day',
       CASE WHEN i > 5000 THEN now() END,
       CASE WHEN i % 10 <> 0 THEN now() - (i % 300) * interval '1 second' END
FROM generate_series(1, 20000) AS g(i);
ANALYZE pg_temp.trips;
\echo First batch
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_seen_at
FROM pg_temp.trips
WHERE status = 'active' AND COALESCE(last_position_at, started_at) < now() - interval '60 seconds'
ORDER BY COALESCE(last_position_at, started_at), id LIMIT 100;

-- Take the cursor from the first batch. All 500 trips without a position tie on time.
SELECT id AS cursor_id, last_seen_at AS cursor_time FROM (
    SELECT id, COALESCE(last_position_at, started_at) AS last_seen_at
    FROM pg_temp.trips
    WHERE status = 'active' AND COALESCE(last_position_at, started_at) < now() - interval '60 seconds'
    ORDER BY COALESCE(last_position_at, started_at), id LIMIT 100
) AS batch ORDER BY last_seen_at DESC, id DESC LIMIT 1 \gset
\echo Second batch
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_seen_at
FROM pg_temp.trips
WHERE status = 'active' AND COALESCE(last_position_at, started_at) < now() - interval '60 seconds'
  AND (COALESCE(last_position_at, started_at), id) > (:'cursor_time'::timestamptz, :'cursor_id'::uuid)
ORDER BY COALESCE(last_position_at, started_at), id LIMIT 100;
ROLLBACK;
