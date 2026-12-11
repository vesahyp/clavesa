-- The When chip of a segment, counted directly on a decoded event extract
-- (scripts/segment-extract-csv.py), for make segment-within-reference.
-- Variables: csv, start_day, end_day (yyyy-mm-dd, the range the server
-- answered for), zone (the zone days are counted in), pages, event.
-- Meaning as ADR-038: a page read is a pageview, or a session_start in a
-- session with no pageview; a visitor's window starts at its first event
-- in the range.
SET TimeZone = getvariable('zone');
WITH raw AS (
  SELECT v, s, t, e FROM read_csv(getvariable('csv'), all_varchar = true)
),
pv_sess AS (SELECT DISTINCT s FROM raw WHERE e = 'pageview'),
ev AS (
  SELECT r.v, r.s, CAST(r.t AS BIGINT) AS t,
    (r.e = 'pageview' OR (r.e = 'session_start' AND p.s IS NULL)) AS is_page,
    r.e = getvariable('event') AS is_event
  FROM raw r LEFT JOIN pv_sess p ON p.s = r.s
  WHERE strftime(to_timestamp(CAST(r.t AS BIGINT)), '%Y-%m-%d') BETWEEN getvariable('start_day') AND getvariable('end_day')
),
first AS (SELECT v, min(t) AS t0 FROM ev GROUP BY v),
any_time AS (
  SELECT v FROM ev GROUP BY v
  HAVING count_if(is_page) >= getvariable('pages') AND count_if(is_event) >= 1
),
same_session AS (
  SELECT DISTINCT v FROM (
    SELECT v, s FROM ev GROUP BY v, s
    HAVING count_if(is_page) >= getvariable('pages') AND count_if(is_event) >= 1
  )
),
within_7d AS (
  SELECT ev.v FROM ev JOIN first f USING (v)
  WHERE ev.t < f.t0 + 7 * 86400
  GROUP BY ev.v
  HAVING count_if(is_page) >= getvariable('pages') AND count_if(is_event) >= 1
)
SELECT
  (SELECT count(DISTINCT v) FROM ev) AS all_visitors,
  (SELECT count(*) FROM any_time) AS any_time,
  (SELECT count(*) FROM same_session) AS same_session,
  (SELECT count(*) FROM within_7d) AS within_7d;
