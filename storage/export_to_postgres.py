"""
Gold → PostgreSQL export

Reads the gold Delta Lake table from MinIO and writes it to the Postgres
instance so Grafana can query it without a Delta Lake connector.
"""

import io
import os

import polars as pl
import psycopg2

MINIO_STORAGE_OPTIONS = {
    "endpoint_url": os.environ.get("MINIO_ENDPOINT_URL", "http://localhost:9000"),
    "aws_access_key_id": "minioadmin",
    "aws_secret_access_key": "minioadmin",
    "allow_http": "true",
}

PG_DSN = os.environ.get(
    "PG_DSN",
    "host=localhost port=5432 dbname=analytics user=analytics password=analytics",
)

# Postgres type mapping from Polars dtype
_PG_TYPES: dict[str, str] = {
    "Int8": "SMALLINT", "Int16": "SMALLINT", "Int32": "INTEGER", "Int64": "BIGINT",
    "UInt8": "SMALLINT", "UInt16": "INTEGER", "UInt32": "BIGINT", "UInt64": "BIGINT",
    "Float32": "REAL", "Float64": "DOUBLE PRECISION",
    "Boolean": "BOOLEAN",
    "Utf8": "TEXT", "String": "TEXT",
    "Date": "DATE",
    "Datetime": "TIMESTAMPTZ",
    "Duration": "BIGINT",
}


def _pg_type(dtype: pl.DataType) -> str:
    base = type(dtype).__name__
    # Datetime with timezone → TIMESTAMPTZ, without → TIMESTAMP
    if base == "Datetime":
        return "TIMESTAMPTZ" if getattr(dtype, "time_zone", None) else "TIMESTAMP"
    return _PG_TYPES.get(base, "TEXT")


def export_gold_to_postgres() -> None:
    df = pl.read_delta("s3://gold/weather_consumption", storage_options=MINIO_STORAGE_OPTIONS)

    col_defs = ", ".join(f'"{c}" {_pg_type(t)}' for c, t in zip(df.columns, df.dtypes))

    with psycopg2.connect(PG_DSN) as conn, conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS weather_consumption")
        cur.execute(f"CREATE TABLE weather_consumption ({col_defs})")

        buf = io.StringIO(df.write_csv())
        cur.copy_expert(
            "COPY weather_consumption FROM STDIN WITH (FORMAT csv, HEADER true)",
            buf,
        )

    print(f"Exported {len(df)} rows to postgres:weather_consumption")


if __name__ == "__main__":
    export_gold_to_postgres()
