"""Build the local analytics DuckDB from exports/.

Idempotent: tracks loaded files in `loaded_files`, dedups rows on natural keys
via ON CONFLICT DO NOTHING, and rebuilds the `labeled_snapshots` derived table
on every run.

Usage:
    python db/build.py              # incremental: load new files, rebuild derived
    python db/build.py --full       # drop + reload everything
"""

from __future__ import annotations

import argparse
import glob
import os
import sys
import time
from pathlib import Path

import duckdb
import httpx
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
DB_DIR = REPO_ROOT / "db"
# Look for MBTA_API_KEY first in db/.env, then fall back to data-collection/.env.
load_dotenv(DB_DIR / ".env")
load_dotenv(REPO_ROOT / "data-collection" / ".env")
DB_PATH = Path(os.environ.get("MBTA_DB_PATH", DB_DIR / "data" / "mbta.duckdb"))
SCHEMA_PATH = DB_DIR / "schema.sql"
EXPORTS_DIR = REPO_ROOT / "exports"

# Only top-level results_*.csv.gz files. Skip exports/old/ and sync.log.
GLOB_PATTERN = str(EXPORTS_DIR / "results_*.csv.gz")

# Per-table config: (table, filename_token, columns_to_select_from_csv)
# `columns_to_select_from_csv` is a SQL expression list; we drop `id` from
# snapshots and cast timestamps to America/New_York local time.
TZ_CAST = "timezone('America/New_York', CAST({col} AS TIMESTAMPTZ))"

# Explicit CSV column types. trip_id in particular must be VARCHAR — ADDED-*
# values break the auto-detected BIGINT when a sample happens to be all-numeric.
TABLES = {
    "trips": {
        "token": "trips",
        "pk": "trip_id",
        "csv_types": {
            "trip_id": "VARCHAR", "route_id": "VARCHAR", "headsign": "VARCHAR",
            "direction_id": "INTEGER", "fetched_at": "VARCHAR",
        },
        "select": (
            "trip_id, route_id, headsign, direction_id, "
            + TZ_CAST.format(col="fetched_at") + " AS fetched_at"
        ),
    },
    "prediction_trips": {
        "token": "prediction_trips",
        "pk": "prediction_id",
        "csv_types": {"prediction_id": "VARCHAR", "trip_id": "VARCHAR"},
        "select": "prediction_id, trip_id",
    },
    "arrivals": {
        "token": "arrivals",
        "pk": "prediction_id",
        "csv_types": {
            "prediction_id": "VARCHAR", "trip_id": "VARCHAR", "stop_id": "VARCHAR",
            "resolved_at": "VARCHAR", "resolution_type": "VARCHAR",
        },
        "select": (
            "prediction_id, trip_id, stop_id, "
            + TZ_CAST.format(col="resolved_at") + " AS resolved_at, "
            "resolution_type"
        ),
    },
    "prediction_snapshots": {
        "token": "prediction_snapshots",
        "pk": "(prediction_id, recorded_at)",
        "csv_types": {
            "prediction_id": "VARCHAR", "stop_id": "VARCHAR", "stop_sequence": "INTEGER",
            "predicted_time": "VARCHAR", "schedule_relationship": "VARCHAR",
            "recorded_at": "VARCHAR", "active_alert_count": "INTEGER",
            "max_alert_severity": "INTEGER",
        },
        "select": (
            "prediction_id, stop_id, stop_sequence, "
            + TZ_CAST.format(col="predicted_time") + " AS predicted_time, "
            "schedule_relationship, "
            + TZ_CAST.format(col="recorded_at") + " AS recorded_at, "
            "active_alert_count, max_alert_severity"
        ),
    },
}

RAW_TABLE_COLS = {
    "trips": "trip_id, route_id, headsign, direction_id, fetched_at",
    "prediction_trips": "prediction_id, trip_id",
    "arrivals": "prediction_id, trip_id, stop_id, resolved_at, resolution_type",
    "prediction_snapshots": (
        "prediction_id, stop_id, stop_sequence, predicted_time, "
        "schedule_relationship, recorded_at, active_alert_count, max_alert_severity"
    ),
}


def log(msg: str) -> None:
    print(f"[build] {msg}", flush=True)


ALL_TOKENS = ("prediction_snapshots", "prediction_trips", "arrivals", "trips")


def classify_file(path: Path) -> str | None:
    """Return the table token for an export filename, or None if it doesn't match.

    We pick the LONGEST matching token suffix so that e.g.
    `results_backfill_prediction_trips.csv.gz` is classified as
    `prediction_trips`, not `trips`.
    """
    name = path.name
    best = None
    for t in ALL_TOKENS:
        suffix = f"_{t}.csv.gz"
        if name.endswith(suffix) and (best is None or len(t) > len(best)):
            best = t
    return best


def find_files(token: str) -> list[Path]:
    """Find all export files for a given table token, excluding exports/old/."""
    all_paths = [Path(p) for p in glob.glob(str(EXPORTS_DIR / "results_*.csv.gz"))]
    paths = [
        p for p in all_paths
        if "old" not in p.parts and classify_file(p) == token
    ]
    return sorted(paths)


def already_loaded(con, path: Path) -> bool:
    row = con.execute(
        "SELECT size_bytes, mtime FROM loaded_files WHERE path = ?",
        [str(path)],
    ).fetchone()
    if row is None:
        return False
    stat = path.stat()
    # If file was replaced (size or mtime changed), re-load it.
    return row[0] == stat.st_size and abs(row[1] - stat.st_mtime) < 1e-6


def load_file(con, table: str, path: Path) -> int:
    """Load one CSV.gz into raw_<table> with ON CONFLICT DO NOTHING. Returns rows inserted."""
    cfg = TABLES[table]
    raw_table = f"raw_{table}"
    cols = RAW_TABLE_COLS[table]

    before = con.execute(f"SELECT COUNT(*) FROM {raw_table}").fetchone()[0]

    # DuckDB's read_csv_auto handles gzip transparently.
    # ON CONFLICT DO NOTHING relies on the PRIMARY KEY declared in schema.sql.
    types_struct = "{" + ", ".join(f"'{c}': '{t}'" for c, t in cfg["csv_types"].items()) + "}"
    con.execute(
        f"""
        INSERT INTO {raw_table} ({cols})
        SELECT {cfg['select']}
        FROM read_csv(?, header=TRUE, types={types_struct})
        ON CONFLICT DO NOTHING
        """,
        [str(path)],
    )

    after = con.execute(f"SELECT COUNT(*) FROM {raw_table}").fetchone()[0]
    inserted = after - before

    stat = path.stat()
    con.execute(
        """
        INSERT INTO loaded_files (path, size_bytes, mtime, table_name, rows_ingested, loaded_at)
        VALUES (?, ?, ?, ?, ?, now())
        ON CONFLICT (path) DO UPDATE SET
            size_bytes = excluded.size_bytes,
            mtime      = excluded.mtime,
            rows_ingested = excluded.rows_ingested,
            loaded_at  = excluded.loaded_at
        """,
        [str(path), stat.st_size, stat.st_mtime, table, inserted],
    )
    return inserted


MBTA_TRIPS_URL = "https://api-v3.mbta.com/trips/{trip_id}"
# MBTA V3 API limits: 20 req/s unauth, 1000 req/min (~16 req/s) with a key.
# We go conservatively at ~5 req/s to be polite.
BACKFILL_RATE_HZ = 10.0  # MBTA allows ~16/s with a key; stay under.
BACKFILL_TIMEOUT_S = 10.0


def backfill_missing_trips(con) -> int:
    """Fetch trip metadata from the MBTA API for trips referenced by resolved
    arrivals but missing from raw_trips. Returns count of rows inserted.
    """
    missing_rows = con.execute(
        """
        SELECT DISTINCT pt.trip_id
        FROM raw_prediction_trips pt
        JOIN raw_arrivals a ON a.prediction_id = pt.prediction_id
        LEFT JOIN raw_trips t ON t.trip_id = pt.trip_id
        WHERE a.resolution_type = 'arrived' AND t.trip_id IS NULL
        """
    ).fetchall()
    missing = [r[0] for r in missing_rows]
    if not missing:
        log("backfill_missing_trips: none missing")
        return 0

    api_key = os.environ.get("MBTA_API_KEY")
    if not api_key:
        log(f"backfill_missing_trips: {len(missing)} trips missing but MBTA_API_KEY not set; skipping")
        return 0

    log(f"backfill_missing_trips: fetching {len(missing)} trips from MBTA API (~{BACKFILL_RATE_HZ:.0f} req/s)")

    headers = {"x-api-key": api_key}
    min_interval = 1.0 / BACKFILL_RATE_HZ
    inserted = 0
    failures = 0
    fetched_at_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z")

    with httpx.Client(headers=headers, timeout=BACKFILL_TIMEOUT_S) as client:
        for i, trip_id in enumerate(missing, 1):
            t0 = time.time()
            try:
                resp = client.get(MBTA_TRIPS_URL.format(trip_id=trip_id))
                if resp.status_code == 404:
                    failures += 1
                else:
                    resp.raise_for_status()
                    d = resp.json()["data"]
                    route_id = d["relationships"]["route"]["data"]["id"]
                    headsign = d["attributes"]["headsign"]
                    direction_id = d["attributes"]["direction_id"]
                    con.execute(
                        """
                        INSERT INTO raw_trips (trip_id, route_id, headsign, direction_id, fetched_at)
                        VALUES (?, ?, ?, ?, CAST(? AS TIMESTAMPTZ))
                        ON CONFLICT DO NOTHING
                        """,
                        [trip_id, route_id, headsign, direction_id, fetched_at_iso],
                    )
                    inserted += 1
            except Exception as e:
                failures += 1
                if failures <= 5:
                    log(f"  backfill error for {trip_id}: {e}")

            if i % 500 == 0:
                log(f"  backfill progress: {i}/{len(missing)} ({inserted} ok, {failures} failed)")

            elapsed = time.time() - t0
            if elapsed < min_interval:
                time.sleep(min_interval - elapsed)

    log(f"backfill_missing_trips: inserted {inserted}, failed {failures} (404 or network)")
    return inserted


def rebuild_labeled(con) -> int:
    """Drop + rebuild labeled_snapshots. Returns row count."""
    log("rebuilding labeled_snapshots ...")
    con.execute("DROP TABLE IF EXISTS labeled_snapshots")
    con.execute(
        """
        CREATE TABLE labeled_snapshots AS
        SELECT
            s.prediction_id,
            pt.trip_id,
            t.route_id,
            t.direction_id,
            t.headsign,
            s.stop_id,
            s.stop_sequence,
            s.recorded_at,
            s.predicted_time,
            a.resolved_at                           AS actual_arrival_time,
            CAST(date_diff('second', s.recorded_at, s.predicted_time) AS INTEGER)
                                                    AS time_until_predicted_s,
            CAST(date_diff('second', s.predicted_time, a.resolved_at) AS INTEGER)
                                                    AS error_seconds,
            s.active_alert_count,
            s.max_alert_severity,
            s.schedule_relationship
        FROM raw_prediction_snapshots s
        JOIN raw_arrivals        a  ON a.prediction_id = s.prediction_id
        JOIN raw_prediction_trips pt ON pt.prediction_id = s.prediction_id
        JOIN raw_trips           t  ON t.trip_id = pt.trip_id
        WHERE a.resolution_type = 'arrived'
        ORDER BY s.recorded_at
        """
    )

    # Indices on labeled_snapshots.
    for idx_sql in [
        "CREATE INDEX IF NOT EXISTS idx_labeled_route ON labeled_snapshots(route_id)",
        "CREATE INDEX IF NOT EXISTS idx_labeled_stop ON labeled_snapshots(stop_id)",
        "CREATE INDEX IF NOT EXISTS idx_labeled_horizon ON labeled_snapshots(time_until_predicted_s)",
    ]:
        con.execute(idx_sql)

    return con.execute("SELECT COUNT(*) FROM labeled_snapshots").fetchone()[0]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--full", action="store_true", help="Drop all raw tables and reload.")
    parser.add_argument("--skip-backfill", action="store_true", help="Skip MBTA API trip-metadata backfill.")
    args = parser.parse_args()

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DB_PATH))
    con.execute("PRAGMA disable_progress_bar")

    schema_sql = SCHEMA_PATH.read_text()
    con.execute(schema_sql)

    if args.full:
        log("--full: dropping raw tables and load history")
        for t in ("raw_prediction_snapshots", "raw_arrivals", "raw_prediction_trips", "raw_trips"):
            con.execute(f"DELETE FROM {t}")
        con.execute("DELETE FROM loaded_files")

    started = time.time()
    con.execute(
        "INSERT INTO build_runs (started_at) VALUES (now()) RETURNING id"
    )
    run_id = con.execute("SELECT max(id) FROM build_runs").fetchone()[0]

    files_loaded = 0
    per_table_inserted: dict[str, int] = {}

    # Load in dependency order: trips, prediction_trips, arrivals, then snapshots.
    # Order matters for humans reading logs; FK-like joins happen at derived time.
    for table in ("trips", "prediction_trips", "arrivals", "prediction_snapshots"):
        paths = find_files(TABLES[table]["token"])
        total_inserted = 0
        for p in paths:
            if already_loaded(con, p):
                continue
            t0 = time.time()
            inserted = load_file(con, table, p)
            log(f"  {table}: {p.name} -> {inserted:,} rows ({time.time() - t0:.1f}s)")
            total_inserted += inserted
            files_loaded += 1
        per_table_inserted[table] = total_inserted
        row_count = con.execute(f"SELECT COUNT(*) FROM raw_{table}").fetchone()[0]
        log(f"{table}: +{total_inserted:,} new rows; total raw = {row_count:,}")

    if not args.skip_backfill:
        backfill_missing_trips(con)

    rows_labeled = rebuild_labeled(con)
    log(f"labeled_snapshots: {rows_labeled:,} rows")

    finished = time.time()
    con.execute(
        """
        UPDATE build_runs
           SET finished_at  = now(),
               duration_s   = ?,
               files_loaded = ?,
               rows_snapshots = (SELECT COUNT(*) FROM raw_prediction_snapshots),
               rows_arrivals  = (SELECT COUNT(*) FROM raw_arrivals),
               rows_trips     = (SELECT COUNT(*) FROM raw_trips),
               rows_prediction_trips = (SELECT COUNT(*) FROM raw_prediction_trips),
               rows_labeled   = ?
         WHERE id = ?
        """,
        [finished - started, files_loaded, rows_labeled, run_id],
    )
    con.close()
    log(f"done in {finished - started:.1f}s ({files_loaded} files loaded)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
