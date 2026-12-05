"""Run the pipeline's relational queries on SQLite with SpatiaLite geometry."""
import json
import os
import re
import sqlite3
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GPS_FIELDS = ("event_id", "vehicle_id", "observed_at", "longitude", "latitude")


def fixture(name):
    return [json.loads(line) for line in (ROOT / "fixtures" / name).read_text().splitlines()]


def utc_timestamp(value):
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def database():
    db = sqlite3.connect(":memory:")
    db.enable_load_extension(True)
    db.load_extension(os.environ.get("SPATIALITE_EXTENSION", "mod_spatialite"))
    db.enable_load_extension(False)
    db.create_function("try_to_timestamp", 1, utc_timestamp)
    db.create_function("date_format", 2, lambda value, pattern: value)
    db.execute("""CREATE TABLE fleet_gps_bronze (
        event_id TEXT, vehicle_id TEXT, observed_at TEXT, longitude REAL,
        latitude REAL, rescued_data TEXT, source_file TEXT)""")
    db.execute("CREATE TABLE fixture_sites(site_id TEXT PRIMARY KEY, boundary_wkt TEXT)")
    db.executemany("INSERT INTO fixture_sites VALUES (:site_id, :boundary_wkt)", fixture("sites.json"))
    db.execute("""CREATE VIEW fleet_sites AS SELECT site_id,
        ST_GeomFromText(boundary_wkt, 4326) AS boundary_geom FROM fixture_sites""")
    for path in ("02_quality.sql", "03_visits.sql"):
        sql = (ROOT / "pipeline" / path).read_text()
        sql = re.sub(r"CREATE OR REFRESH (?:MATERIALIZED VIEW|STREAMING TABLE)", "CREATE VIEW", sql)
        sql = sql.replace("STREAM(fleet_gps_bronze)", "fleet_gps_bronze")
        # SpatiaLite calls its three-argument point constructor MakePoint.
        db.executescript(sql.replace("ST_Point(", "MakePoint("))
    return db


def ingest(db, rows, source_file):
    values = [tuple(row.get(key) for key in GPS_FIELDS) + (row.get("rescued_data"), source_file)
              for row in rows]
    db.executemany("INSERT INTO fleet_gps_bronze VALUES (?,?,?,?,?,?,?)", values)


def verify(db, stage):
    return db.execute((ROOT / "checks/verify.sql").read_text(), {"stage": stage}).fetchall()


def arrivals(db):
    return db.execute("""SELECT vehicle_id, site_id, first_inside_event_id, first_inside_time
                         FROM fleet_site_arrivals ORDER BY vehicle_id, first_inside_time, site_id""").fetchall()


class FleetPipeline(unittest.TestCase):
    def setUp(self):
        self.db = database()
        self.addCleanup(self.db.close)
        ingest(self.db, fixture("gps-base.json"), "base")

    def assert_stage(self, stage):
        checks = verify(self.db, stage)
        self.assertEqual(len(checks), 12)
        self.assertEqual([row for row in checks if row[-1] != "PASS"], [])

    def test_baseline_arrivals_timestamps_and_quarantine(self):
        self.assert_stage("base")

    def test_business_replay_in_new_file(self):
        before = arrivals(self.db)
        ingest(self.db, fixture("gps-replay.json"), "replay")
        self.assert_stage("replay")
        self.assertEqual(arrivals(self.db), before)

    def test_late_ping_revises_one_previous_arrival(self):
        ingest(self.db, fixture("gps-replay.json"), "replay")
        ingest(self.db, fixture("gps-late.json"), "late")
        self.assert_stage("late")

    def test_reversed_delivery_order(self):
        before = arrivals(self.db)
        self.db.execute("DELETE FROM fleet_gps_bronze")
        ingest(self.db, reversed(fixture("gps-base.json")), "reordered")
        self.assertEqual(arrivals(self.db), before)

    def test_first_seen_inside_boundary_and_reentry(self):
        presence = dict(self.db.execute("SELECT event_id, site_id FROM fleet_site_presence"))
        entries = {row[2] for row in arrivals(self.db)}
        self.assertIn("b01", presence)
        self.assertNotIn("b01", entries)
        self.assertNotIn("a04", presence)
        self.assertIn("a05", entries)

    def test_later_conflict_retracts_previously_valid_ping(self):
        row = dict(fixture("gps-base.json")[1], longitude=77.585)
        ingest(self.db, [row], "conflict")
        ids = {r[0] for r in self.db.execute("SELECT event_id FROM fleet_gps_silver")}
        self.assertNotIn("a02", ids)
        self.assertIn("a03", {row[2] for row in arrivals(self.db)})

    def test_bad_identifiers_null_coordinates_and_rescued_input(self):
        seed = fixture("gps-base.json")[0]
        rows = [dict(seed, event_id=" "), dict(seed, vehicle_id=None),
                dict(seed, longitude=None), dict(seed, rescued_data='{"extra":1}')]
        ingest(self.db, rows, "quality")
        reasons = self.db.execute("SELECT reason FROM fleet_gps_quarantine WHERE source_file='quality'")
        self.assertEqual(sorted(r[0] for r in reasons),
                         ["invalid_coordinate", "missing_event", "missing_vehicle", "schema_mismatch"])

    def test_equal_timestamps_use_event_id_for_deterministic_order(self):
        seed = dict(fixture("gps-base.json")[1], vehicle_id="tie")
        ingest(self.db, [dict(seed, event_id="t02"), dict(seed, event_id="t01", longitude=77.58)], "tie")
        self.assertEqual([r[2] for r in arrivals(self.db) if r[0] == "tie"], ["t02"])


if __name__ == "__main__":
    unittest.main()
