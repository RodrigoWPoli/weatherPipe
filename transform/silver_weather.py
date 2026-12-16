"""
Bronze → Silver: weather

Parses the raw timestamp string into a Europe/Paris-aware datetime, casts
all numeric columns to their canonical types, and adds two derived columns
(hour_of_day, weekday, both in Paris local time) that are useful for
downstream joins and aggregations.

Bronze holds two timestamp formats:
  - "2025-10-26T01:00+00:00": UTC, written since the switch to UTC requests
  - "2025-10-26T02:00": legacy Paris wall-clock time; the repeated autumn
    hour is read as its first occurrence and the skipped spring hour is dropped
"""

import os
import polars as pl
from deltalake import write_deltalake

MINIO_STORAGE_OPTIONS = {
    "endpoint_url": os.environ.get("MINIO_ENDPOINT_URL", "http://localhost:9000"),
    "aws_access_key_id": "minioadmin",
    "aws_secret_access_key": "minioadmin",
    "allow_http": "true",
}


def transform_silver_weather() -> pl.DataFrame:
    df = pl.read_delta("s3://bronze/weather", storage_options=MINIO_STORAGE_OPTIONS)

    df = (
        df.with_columns(
            pl.when(pl.col("timestamp").str.contains("+", literal=True))
            .then(
                pl.col("timestamp")
                .str.to_datetime("%Y-%m-%dT%H:%M%z", time_zone="UTC", strict=False)
            )
            .otherwise(
                pl.col("timestamp")
                .str.to_datetime("%Y-%m-%dT%H:%M", strict=False)
                .dt.replace_time_zone("Europe/Paris", ambiguous="earliest", non_existent="null")
                .dt.convert_time_zone("UTC")
            )
            .dt.convert_time_zone("Europe/Paris")
            .alias("timestamp"),
            pl.col("temp_c").cast(pl.Float64),
            pl.col("wind_ms").cast(pl.Float64),
            pl.col("precip_mm").cast(pl.Float64),
            pl.col("cloud_pct").cast(pl.Float64),
            pl.col("lat").cast(pl.Float64),
            pl.col("lon").cast(pl.Float64),
        )
        .filter(pl.col("timestamp").is_not_null())
        .with_columns(
            pl.col("timestamp").dt.hour().alias("hour_of_day"),
            pl.col("timestamp").dt.weekday().alias("weekday"),  # Mon=1 … Sun=7
        )
        # Overlapping loads (daily runs, backfills) keep the most recently ingested row.
        .sort("ingested_at")
        .unique(subset=["timestamp"], keep="last")
        .sort("timestamp")
    )

    write_deltalake(
        "s3://silver/weather",
        df.to_arrow(),
        storage_options=MINIO_STORAGE_OPTIONS,
        mode="overwrite",
        schema_mode="overwrite",
    )
    return df


if __name__ == "__main__":
    df = transform_silver_weather()
    print(f"Silver weather: {df.shape}")
    print(df.head())
