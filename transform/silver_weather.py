"""
Bronze → Silver: weather

Parses the raw timestamp string, casts all numeric columns to their
canonical types, and adds two derived columns (hour_of_day, weekday)
that are useful for downstream joins and aggregations.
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
            pl.col("timestamp").str.to_datetime("%Y-%m-%dT%H:%M").alias("timestamp"),
            pl.col("temp_c").cast(pl.Float64),
            pl.col("wind_ms").cast(pl.Float64),
            pl.col("precip_mm").cast(pl.Float64),
            pl.col("cloud_pct").cast(pl.Float64),
            pl.col("lat").cast(pl.Float64),
            pl.col("lon").cast(pl.Float64),
        )
        .with_columns(
            pl.col("timestamp").dt.hour().alias("hour_of_day"),
            pl.col("timestamp").dt.weekday().alias("weekday"),  # Mon=1 … Sun=7
        )
        .unique(subset=["timestamp"])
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
