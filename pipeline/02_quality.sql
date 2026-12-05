CREATE OR REFRESH STREAMING TABLE fleet_gps_checked AS
WITH parsed AS (
  SELECT *, try_to_timestamp(observed_at) AS event_time
  FROM STREAM(fleet_gps_bronze)
)
SELECT *, CASE
  WHEN rescued_data IS NOT NULL THEN 'schema_mismatch'
  WHEN event_id IS NULL OR trim(event_id) = '' THEN 'missing_event'
  WHEN vehicle_id IS NULL OR trim(vehicle_id) = '' THEN 'missing_vehicle'
  WHEN event_time IS NULL THEN 'invalid_time'
  WHEN longitude IS NULL OR latitude IS NULL
    OR longitude NOT BETWEEN -180 AND 180 OR latitude NOT BETWEEN -90 AND 90
    THEN 'invalid_coordinate'
END AS reason
FROM parsed;

CREATE OR REFRESH MATERIALIZED VIEW fleet_event_variants AS
SELECT DISTINCT event_id, vehicle_id, event_time, longitude, latitude
FROM fleet_gps_checked WHERE reason IS NULL;

CREATE OR REFRESH MATERIALIZED VIEW fleet_conflicts AS
SELECT event_id FROM fleet_event_variants GROUP BY event_id HAVING COUNT(*) > 1;

CREATE OR REFRESH MATERIALIZED VIEW fleet_gps_quarantine AS
SELECT p.event_id, p.vehicle_id, p.observed_at, p.longitude, p.latitude,
       p.rescued_data, p.source_file, coalesce(p.reason, 'conflicting_event') AS reason
FROM fleet_gps_checked p LEFT JOIN fleet_conflicts c ON p.event_id = c.event_id
WHERE p.reason IS NOT NULL OR c.event_id IS NOT NULL;

CREATE OR REFRESH MATERIALIZED VIEW fleet_gps_silver AS
SELECT v.event_id, v.vehicle_id, v.event_time, ST_Point(v.longitude, v.latitude, 4326) AS point_geom
FROM fleet_event_variants v LEFT JOIN fleet_conflicts c ON v.event_id = c.event_id
WHERE c.event_id IS NULL;
