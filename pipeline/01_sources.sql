CREATE OR REFRESH STREAMING TABLE fleet_gps_bronze AS
SELECT event_id, vehicle_id, observed_at, longitude, latitude,
       _rescued_data AS rescued_data, _metadata.file_path AS source_file
FROM STREAM read_files(
  '${fleet_landing}/gps', format => 'json',
  schema => 'event_id STRING, vehicle_id STRING, observed_at STRING, longitude DOUBLE, latitude DOUBLE, _rescued_data STRING',
  rescuedDataColumn => '_rescued_data', schemaEvolutionMode => 'rescue'
);

CREATE OR REFRESH MATERIALIZED VIEW fleet_sites AS
SELECT site_id, ST_GeomFromText(boundary_wkt, 4326) AS boundary_geom
FROM read_files(
  '${fleet_landing}/sites', format => 'json',
  schema => 'site_id STRING, boundary_wkt STRING'
);
