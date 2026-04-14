# weatherPipe — Claude context

## What this project is

A local data pipeline that ingests weather (Open-Meteo) and electricity consumption (RTE France) data, stores it in a Delta Lake lakehouse on MinIO, transforms it through bronze → silver → gold layers, and orchestrates everything with Apache Airflow.

## Stack

| Concern | Tool |
| --- | --- |
| Language | Python 3.14 + uv |
| HTTP | httpx |
| DataFrames | Polars |
| Lakehouse | delta-rs (`deltalake`) + MinIO (S3-compatible) |
| Orchestration | Apache Airflow 3 (TaskFlow API, LocalExecutor, SQLite) |
| Visualization | Metabase |
| Lint | ruff |
| Tests | pytest |

## Module responsibilities

- `ingestion/openmeteo_client.py` — fetches historical and forecast hourly weather for Nancy (lat 48.69, lon 6.18) from Open-Meteo. No auth required.
- `ingestion/rte_client.py` — OAuth2 client-credentials flow against RTE France; fetches short-term national consumption forecasts.
- `storage/delta_writer.py` — writes raw API responses into bronze Delta tables (`s3://bronze/weather`, `s3://bronze/consumption`), partitioned by `ingested_at` date. Append mode.
- `transform/silver_weather.py` — parses `timestamp` strings to `Datetime`, casts numerics to `Float64`, derives `hour_of_day` + `weekday`. Overwrites `s3://silver/weather`.
- `transform/silver_consumption.py` — parses ISO 8601 datetimes with tz offset to Europe/Paris, computes `duration_min`. Overwrites `s3://silver/consumption`.
- `transform/gold_joined.py` — joins silver weather + silver consumption on UTC-truncated hour. Overwrites `s3://gold/weather_consumption`.
- `quality/checks.py` — assertion-based checks (null, range, freshness, join match rate ≥ 95%). Each function raises `AssertionError` with a descriptive message on failure.
- `dags/weatherpipe_dag.py` — Airflow TaskFlow DAG, scheduled 06:00 Europe/Paris daily. Two parallel ingestion branches converge at `gold_joined`, then `quality_checks`.

## Key conventions

- **Run from project root** with `uv run python -m <module>` — never `cd` into a subdirectory first.
- **Bronze uses `mode="append"`**, silver and gold use `mode="overwrite"` (they are fully rebuilt each run).
- **Timezone handling**: weather timestamps are naive Europe/Paris wall-clock strings; consumption timestamps carry `+01:00` offset. The gold join converts both to UTC and truncates to the hour.
- **MinIO credentials** are hardcoded in `MINIO_STORAGE_OPTIONS` dicts for local dev. In production these would come from env vars.
- **`MINIO_STORAGE_OPTIONS`** is duplicated across transform/storage modules intentionally — no shared config module yet.

## Infrastructure

`infra/docker-compose.yml` starts MinIO, Airflow, and Metabase. The `minio-setup` service auto-creates the `bronze`, `silver`, and `gold` buckets on first run.

Airflow mounts `dags/`, `ingestion/`, `transform/`, `quality/`, and `storage/` directly into the container so the pipeline modules are importable without packaging.

## Environment variables required

```
MINIO_ROOT_USER
MINIO_ROOT_PASSWORD
RTE_CLIENT_ID
RTE_CLIENT_SECRET
```
