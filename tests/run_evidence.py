"""Print the observed results for the three successive fixture deliveries."""
import json
import sqlite3
from contextlib import closing

from test_pipeline import arrivals, database, fixture, ingest, verify


def main():
    with closing(database()) as db:
        report = {
            "engine": "SQLite / SpatiaLite, local relational and spatial checks",
            "sqlite_version": sqlite3.sqlite_version,
            "spatialite_version": db.execute("SELECT spatialite_version()").fetchone()[0],
            "phases": {},
        }
        for stage in ("base", "replay", "late"):
            filename = f"gps-{stage}.json"
            ingest(db, fixture(filename), filename)
            checks = verify(db, stage)
            if len(checks) != 12 or any(row[3] != "PASS" for row in checks):
                raise AssertionError((stage, checks))
            report["phases"][stage] = {
                "checks_passed": len(checks),
                "metrics": {name: actual for name, actual, _, _ in checks},
                "arrivals": [
                    dict(vehicle=vehicle, site=site, event_id=event, first_inside_utc=timestamp)
                    for vehicle, site, event, timestamp in arrivals(db)
                ],
            }
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
