CREATE OR REFRESH MATERIALIZED VIEW fleet_site_presence AS
WITH ordered_pings AS (
  SELECT *, row_number() OVER (
    PARTITION BY vehicle_id ORDER BY event_time, event_id
  ) AS ping_seq
  FROM fleet_gps_silver
)
SELECT p.vehicle_id, s.site_id, p.event_time, p.event_id, p.ping_seq
FROM ordered_pings p JOIN fleet_sites s ON ST_Contains(s.boundary_geom, p.point_geom);

CREATE OR REFRESH MATERIALIZED VIEW fleet_site_arrivals AS
WITH inside_history AS (
  SELECT *, lag(ping_seq) OVER (
    PARTITION BY vehicle_id, site_id ORDER BY ping_seq
  ) AS previous_inside_seq
  FROM fleet_site_presence
)
SELECT vehicle_id, site_id, event_time AS first_inside_time, event_id AS first_inside_event_id
FROM inside_history
WHERE ping_seq > 1 AND (previous_inside_seq IS NULL OR previous_inside_seq < ping_seq - 1);
