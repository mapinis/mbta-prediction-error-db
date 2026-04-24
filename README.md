# Local analytics DB

DuckDB store built from `exports/*.csv.gz`. Shared by the dashboard
(`../dashboard/`) and future model-training code. See the project design doc
for column semantics.

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Build

```bash
# Incremental — loads only new export files, rebuilds labeled_snapshots.
python build.py

# Full rebuild — drops raw tables and re-ingests every CSV.
python build.py --full
```

Output: `db/data/mbta.duckdb` (gitignored). Path can be overridden with
`MBTA_DB_PATH`.

## Schema

- `raw_trips`, `raw_prediction_trips`, `raw_arrivals`, `raw_prediction_snapshots` — 1:1 with exports, timestamps cast to `America/New_York`.
- `labeled_snapshots` — derived: snapshots ⨝ arrivals ⨝ prediction_trips ⨝ trips, filtered to `resolution_type = 'arrived'`, with derived `time_until_predicted_s` and `error_seconds` (the ML target).
- `loaded_files` — bookkeeping so `build.py` is idempotent.
- `build_runs` — per-run metadata (row counts, duration) surfaced on the dashboard Diagnostics page.

## Querying directly

```bash
duckdb data/mbta.duckdb
```

```sql
SELECT route_id, COUNT(*), MEDIAN(error_seconds)
FROM labeled_snapshots
GROUP BY 1 ORDER BY 2 DESC;
```
