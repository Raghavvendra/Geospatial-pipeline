# Geospatial pipeline for municipal fleet arrivals

A civil works dispatcher wants to know when a vehicle reached a depot. A truck parked for ten minutes can transmit ten GPS pings. Counting each ping as a visit would overstate deliveries. This Databricks Lakeflow pipeline records the first observed inside ping after an outside observation, using two fictional works depots and synthetic vehicle routes near Bengaluru.

## What the data shows

| Fixture stage | Raw pings | Valid distinct pings | Quarantined raw rows | Inside-site observations | Observed arrivals |
| --- | ---: | ---: | ---: | ---: | ---: |
| Initial delivery | 18 | 13 | 4 | 8 | 5 |
| Three valid pings delivered again in a new file | 21 | 13 | 4 | 8 | 5 |
| One earlier observation delivered late | 22 | 14 | 4 | 9 | 5 |

The local tests executed the pipeline's relational queries on SQLite with SpatiaLite. The last update moves truck C's first observed arrival at Central Yard from 07:03 to 07:02 UTC. The arrival count stays at five. Tests compare vehicle, site, event ID and timestamp to detect this change. [Measured output](evidence/local.json)

## How the pipeline works

| Dataset | Grain and purpose |
| --- | --- |
| `fleet_gps_bronze` | One delivered row. Auto Loader ingests JSON from a Unity Catalog volume and retains the source path and rescued data. |
| `fleet_gps_checked`, `fleet_gps_quarantine` | Parse event time, validate identifiers and coordinates, and retain rejected deliveries with their reasons. |
| `fleet_event_variants`, `fleet_conflicts`, `fleet_gps_silver` | Collapse identical valid payloads for each event ID. Exclude IDs with competing valid payloads and build longitude/latitude points with SRID 4326. |
| `fleet_sites`, `fleet_site_presence` | Read the two fixed WKT polygons. Number all valid pings for each vehicle in event-time order, then find strictly interior points using `ST_Contains`. |
| `fleet_site_arrivals` | One observed entry per vehicle, site and first inside event. A gap in that site's sequence of inside pings means an intervening valid ping was outside. |

**Interpretation.** A vehicle first seen inside a site has an unknown entry time and contributes presence only. A point on the boundary counts as outside. Equal timestamps use event ID as a deterministic tie-breaker. An invalid observation supplies no location evidence. An entry timestamp is the time the receiver first observed the vehicle inside. A physical crossing could have occurred at any point since the preceding ping.

**Scope.** Event IDs are globally unique source keys. A new valid conflicting payload retracts that ID from the analytical history. The reference polygons are fixed, valid and uniquely keyed. Editing a polygon reclassifies history. Materialized views allow late pings to revise earlier results. Measure refresh behavior and cost before using this history-wide design on a larger fleet. The fixtures contain no real vehicle movements.

## Run the local checks

On Ubuntu or Debian install the SQLite loadable SpatiaLite extension (`sudo apt-get install libsqlite3-mod-spatialite`). Use Python 3.11+ with SQLite extension loading enabled. Set `SPATIALITE_EXTENSION` to the module path if needed.

```bash
python3 -m unittest discover -s tests -v
python3 tests/run_evidence.py
```

The local runner uses in-memory source tables for the delivered files, SQLite views for Lakeflow datasets, a UTC timestamp adapter and SpatiaLite's point constructor. It exercises spatial containment, quality routing, duplicate delivery, conflicts and event ordering. Cloud file discovery, pipeline checkpoints and Delta materialization require a workspace run.

## Run on Databricks

Use a Unity Catalog development catalog, an unused project schema, serverless Lakeflow compute with native spatial SQL, and permission to create the pipeline, tables, materialized views and input volume. Use a current Databricks CLI and a SQL editor with compatible compute. Set the SQL session time zone to UTC for the checks. The bundle defines an on-demand pipeline.

1. In the SQL editor, replace `my_dev_catalog` with the intended writable catalog. Create the development schema and volume.

   ```sql
   CREATE SCHEMA IF NOT EXISTS my_dev_catalog.fleet_spatial_dev;
   CREATE VOLUME IF NOT EXISTS my_dev_catalog.fleet_spatial_dev.fleet_inputs;
   ```

2. Authenticate the CLI to the intended workspace. From the repository root, set the same catalog and schema for the bundle and input paths. The commands below use Bash.

   ```bash
   export DATABRICKS_CONFIG_PROFILE=fleet-dev
   databricks auth login --host 'https://YOUR-WORKSPACE-HOST' --profile "$DATABRICKS_CONFIG_PROFILE"
   export BUNDLE_VAR_catalog=my_dev_catalog
   export BUNDLE_VAR_schema=fleet_spatial_dev
   landing="dbfs:/Volumes/$BUNDLE_VAR_catalog/$BUNDLE_VAR_schema/fleet_inputs"

   databricks bundle validate
   databricks bundle deploy
   databricks fs mkdir "$landing/sites"
   databricks fs mkdir "$landing/gps"
   databricks fs cp fixtures/sites.json "$landing/sites/sites.json"
   databricks fs cp fixtures/gps-base.json "$landing/gps/gps-base.json"
   databricks bundle run --validate-only geospatial
   databricks bundle run geospatial
   ```

3. Select the target catalog and schema in the SQL editor, run `SET TIME ZONE 'UTC'`, and execute [checks/verify.sql](checks/verify.sql) with the string parameter `stage` set to `base`. All twelve checks should return `PASS`. Run the pipeline again without adding files. The same baseline checks should still pass. This extra update exercises the file checkpoint.

4. Deliver the replay file. Run the same checks with `stage` set to `replay` before proceeding.

   ```bash
   databricks fs cp fixtures/gps-replay.json "$landing/gps/gps-replay.json"
   databricks bundle run geospatial
   ```

5. Deliver the late file. Run the checks with `stage` set to `late`. Inspect truck C's arrival and retain the update IDs and SQL results along with the commit SHA as workspace evidence.

   ```bash
   databricks fs cp fixtures/gps-late.json "$landing/gps/gps-late.json"
   databricks bundle run geospatial
   ```

   ```sql
   SELECT site_id, first_inside_time, first_inside_event_id
   FROM fleet_site_arrivals WHERE vehicle_id = 'truck-c';
   ```

For a second experiment from scratch, choose a fresh dedicated schema and bundle deployment identity. The initial, replay and late checks must run in order. Published validation currently covers the local fixtures. A workspace update ID and cloud execution metrics are pending.

## Source

Adapted from the Databricks geospatial tutorial. The original supplies the Auto Loader, geometry and polygon-join pattern. This project adds observed-entry logic, conflict quarantine, deterministic trajectories, late revisions and exact-result checks. [Databricks tutorial](https://docs.databricks.com/gcp/en/ldp/tutorial-spatial-pipelines) · [Azure Databricks version](https://learn.microsoft.com/en-us/azure/databricks/ldp/tutorial-spatial-pipelines)
