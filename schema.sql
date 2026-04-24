-- Local analytics DB for MBTA prediction-error work.
-- Built from daily exports/*.csv.gz by build.py. See ../README or the
-- project design doc for column semantics. All timestamp columns are
-- stored in America/New_York local time.

CREATE TABLE IF NOT EXISTS raw_trips (
    trip_id       TEXT PRIMARY KEY,
    route_id      TEXT NOT NULL,
    headsign      TEXT NOT NULL,
    direction_id  INTEGER NOT NULL,
    fetched_at    TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_prediction_trips (
    prediction_id TEXT PRIMARY KEY,
    trip_id       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_arrivals (
    prediction_id   TEXT PRIMARY KEY,
    trip_id         TEXT NOT NULL,
    stop_id         TEXT NOT NULL,
    resolved_at     TIMESTAMP NOT NULL,
    resolution_type TEXT NOT NULL
);

-- Note: source `id` column is dropped on load; it's a per-source autoincrement
-- that's not meaningful across DBs. The natural unique key is
-- (prediction_id, recorded_at).
CREATE TABLE IF NOT EXISTS raw_prediction_snapshots (
    prediction_id         TEXT NOT NULL,
    stop_id               TEXT NOT NULL,
    stop_sequence         INTEGER NOT NULL,
    predicted_time        TIMESTAMP NOT NULL,
    schedule_relationship TEXT,
    recorded_at           TIMESTAMP NOT NULL,
    active_alert_count    INTEGER,
    max_alert_severity    INTEGER,
    PRIMARY KEY (prediction_id, recorded_at)
);

CREATE TABLE IF NOT EXISTS loaded_files (
    path       TEXT PRIMARY KEY,
    size_bytes BIGINT NOT NULL,
    mtime      DOUBLE NOT NULL,
    table_name TEXT NOT NULL,
    rows_ingested BIGINT NOT NULL,
    loaded_at  TIMESTAMP NOT NULL
);

CREATE SEQUENCE IF NOT EXISTS build_runs_seq;
CREATE TABLE IF NOT EXISTS build_runs (
    id             BIGINT PRIMARY KEY DEFAULT nextval('build_runs_seq'),
    started_at     TIMESTAMP NOT NULL,
    finished_at    TIMESTAMP,
    duration_s     DOUBLE,
    files_loaded   INTEGER,
    rows_snapshots BIGINT,
    rows_arrivals  BIGINT,
    rows_trips     BIGINT,
    rows_prediction_trips BIGINT,
    rows_labeled   BIGINT,
    notes          TEXT
);
