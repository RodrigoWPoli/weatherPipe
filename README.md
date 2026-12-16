# weatherPipe

A local data pipeline that ingests weather and electricity consumption data, stores it in a Delta Lake lakehouse on MinIO, and orchestrates everything with Apache Airflow.

## Architecture

```text
Open-Meteo API  ──┐                    ┌──▶  silver_weather ──┐
                  ├──▶  bronze layer ──┤                      ├──▶  gold_joined  ──▶  quality checks
RTE France API  ──┘                    └──▶  silver_consumption
```

| Layer | Technology |
| --- | --- |
| Ingestion | `httpx` clients for Open-Meteo and RTE France APIs |
| Storage | Delta Lake tables on MinIO (S3-compatible), bronze/silver/gold buckets |
| Transform | Polars — silver (typed/clean) and gold (joined/enriched) |
| Quality | Assertion-based checks: nulls, ranges, freshness, join match rate |
| Orchestration | Apache Airflow (LocalExecutor, SQLite) |
| Visualization | Grafana (dashboard provisioned from `infra/grafana/`) |

## Data Sources

- **Open-Meteo** — hourly weather for Nancy, France (temperature, wind speed, precipitation, cloud cover). No API key required.
- **RTE France** — realised national electricity consumption (`REALISED` series, 15-minute intervals, available back to 2015) via OAuth2 client credentials.

## Project Structure

```text
weatherPipe/
├── ingestion/
│   ├── openmeteo_client.py     # Open-Meteo historical + forecast fetch
│   └── rte_client.py          # RTE France OAuth2 client
├── storage/
│   └── delta_writer.py        # Bronze layer writers (weather + consumption)
├── transform/
│   ├── silver_weather.py      # Bronze → silver: parse timestamps, type-cast, derive hour/weekday
│   ├── silver_consumption.py  # Bronze → silver: parse ISO datetimes, compute duration_min
│   └── gold_joined.py         # Silver × silver → gold: join on UTC hour
├── quality/
│   └── checks.py              # Null, range, freshness, and join-match-rate checks
├── dags/
│   └── weatherpipe_dag.py     # Airflow DAG (runs daily at 06:00 Europe/Paris)
├── infra/
│   └── docker-compose.yml     # MinIO, Airflow, Postgres, Grafana
└── pyproject.toml
```

## Delta Lake table layout

| Path | Layer | Content |
| --- | --- | --- |
| `s3://bronze/weather` | bronze | Raw hourly weather JSON fields, partitioned by `ingested_at` |
| `s3://bronze/consumption` | bronze | Raw RTE consumption intervals, partitioned by `ingested_at` |
| `s3://silver/weather` | silver | Parsed timestamps, `Float64` numerics, `hour_of_day` + `weekday` |
| `s3://silver/consumption` | silver | Parsed datetimes (Europe/Paris tz), `duration_min` |
| `s3://gold/weather_consumption` | gold | Consumption intervals joined with co-located weather data |

## DAG dependency graph

```text
ingest_weather  ──▶  store_bronze_weather  ──▶  silver_weather  ──┐
                                                                   ├──▶  gold_joined  ──▶  quality_checks
ingest_consumption ──▶  store_bronze_consumption ──▶  silver_consumption ──┘
```

The two ingestion branches run in parallel. Gold waits for both silvers. Quality runs last and raises on any failed check.

## Getting Started

### Prerequisites

- Python 3.14+
- [uv](https://docs.astral.sh/uv/)
- Docker + Docker Compose

### 1. Install dependencies

```bash
uv sync
```

### 2. Configure environment

Create a `.env` file at the project root:

```env
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin
RTE_CLIENT_ID=your_client_id
RTE_CLIENT_SECRET=your_client_secret
```

### 3. Start infrastructure

```bash
docker compose -f infra/docker-compose.yml up -d
```

This starts:

- **MinIO** at `http://localhost:9000` (console at `http://localhost:9001`)
- **Airflow** at `http://localhost:8080`
- **Postgres** at `localhost:5432`: Airflow metadata plus the `analytics` database Grafana reads from
- **Grafana** at `http://localhost:3000` (default login `admin` / `admin`), with the weatherPipe dashboard already loaded

MinIO buckets (`bronze`, `silver`, `gold`) are created automatically on first run.

The `analytics` database is created automatically on a fresh Postgres volume. If your volume predates it, run `make analytics-db` once.

### 4. Load history (optional)

The daily DAG only fetches the last few days. To analyse weather sensitivity you need seasons of data, so backfill the bronze layer once:

```bash
make backfill                                   # last 2 years
make backfill start=2024-01-01 end=2025-12-31   # explicit range
```

Re-running over the same dates is safe: silver keeps the latest copy of each timestamp. Then run `make silver gold quality export` to rebuild the downstream tables.

### 5. Run modules manually

Always run from the project root using `uv run -m`:

```bash
# Ingestion
uv run python -m ingestion.openmeteo_client
uv run python -m ingestion.rte_client

# Storage (writes bronze)
uv run python -m storage.delta_writer

# Transform (bronze → silver → gold)
uv run python -m transform.silver_weather
uv run python -m transform.silver_consumption
uv run python -m transform.gold_joined

# Quality checks
uv run python -m quality.checks
```

## Makefile shortcuts

The `Makefile` wraps the commands above. Run `make` to list every target.

| Target | What it does |
| --- | --- |
| `make install` | Install Python dependencies (`uv sync`) |
| `make up` / `make down` | Build and start the stack / stop it (volumes are kept) |
| `make ps`, `make logs s=<service>` | Service status / follow logs |
| `make analytics-db` | Create the analytics DB and roles on an existing Postgres volume (run once) |
| `make pipeline` | Run bronze → silver → gold → quality → export locally |
| `make backfill start=… end=…` | Load historical weather + realised consumption into bronze (default: last 2 years) |
| `make bronze`, `silver`, `gold`, `quality`, `export` | Run a single pipeline step |
| `make lint`, `make test` | Ruff and pytest |

## Development

```bash
# Lint
uv run ruff check .

# Tests
uv run pytest
```
