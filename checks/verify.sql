-- Select the target catalog and schema. Bind the string parameter stage to base, replay, or late.
-- All checks must return PASS. Queries assume the included fixtures and a UTC SQL session.
WITH expected_counts AS (
  SELECT 'base' AS stage, 18 AS bronze, 13 AS silver, 8 AS presence
  UNION ALL SELECT 'replay', 21, 13, 8
  UNION ALL SELECT 'late', 22, 14, 9
),
expected_arrivals AS (
  SELECT 'truck-a' AS vehicle_id, 'central-yard' AS site_id,
         'a02' AS event_id, '2026-09-01 07:02:00' AS event_time
  UNION ALL SELECT 'truck-a', 'central-yard', 'a05', '2026-09-01 07:05:00'
  UNION ALL SELECT 'truck-a', 'east-works', 'a06', '2026-09-01 07:06:00'
  UNION ALL SELECT 'truck-b', 'east-works', 'b04', '2026-09-01 07:04:00'
  UNION ALL SELECT 'truck-c', 'central-yard',
    CASE WHEN :stage = 'late' THEN 'c02' ELSE 'c03' END,
    CASE WHEN :stage = 'late' THEN '2026-09-01 07:02:00' ELSE '2026-09-01 07:03:00' END
),
actual_arrivals AS (
  SELECT vehicle_id, site_id, first_inside_event_id AS event_id,
         date_format(first_inside_time, 'yyyy-MM-dd HH:mm:ss') AS event_time
  FROM fleet_site_arrivals
),
unexpected AS (SELECT * FROM actual_arrivals EXCEPT SELECT * FROM expected_arrivals),
missing AS (SELECT * FROM expected_arrivals EXCEPT SELECT * FROM actual_arrivals),
metrics AS (
  SELECT 'known stage' AS metric, COUNT(*) AS actual, 1 AS expected
  FROM expected_counts WHERE stage = :stage
  UNION ALL SELECT 'bronze', (SELECT COUNT(*) FROM fleet_gps_bronze), bronze FROM expected_counts WHERE stage = :stage
  UNION ALL SELECT 'silver', (SELECT COUNT(*) FROM fleet_gps_silver), silver FROM expected_counts WHERE stage = :stage
  UNION ALL SELECT 'site presence', (SELECT COUNT(*) FROM fleet_site_presence), presence FROM expected_counts WHERE stage = :stage
  UNION ALL SELECT 'sites', COUNT(*), 2 FROM fleet_sites
  UNION ALL SELECT 'quarantine', COUNT(*), 4 FROM fleet_gps_quarantine
  UNION ALL SELECT 'invalid time', COUNT(*), 1 FROM fleet_gps_quarantine WHERE reason = 'invalid_time'
  UNION ALL SELECT 'invalid coordinate', COUNT(*), 1 FROM fleet_gps_quarantine WHERE reason = 'invalid_coordinate'
  UNION ALL SELECT 'conflicting event', COUNT(*), 2 FROM fleet_gps_quarantine WHERE reason = 'conflicting_event'
  UNION ALL SELECT 'arrivals', COUNT(*), 5 FROM actual_arrivals
  UNION ALL SELECT 'unexpected arrivals', COUNT(*), 0 FROM unexpected
  UNION ALL SELECT 'missing arrivals', COUNT(*), 0 FROM missing
)
SELECT metric, actual, expected, CASE WHEN actual = expected THEN 'PASS' ELSE 'FAIL' END AS result
FROM metrics ORDER BY metric;
