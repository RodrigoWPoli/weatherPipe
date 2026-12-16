"""
Bronze → Silver: consumption

Parses start/end ISO timestamps (with timezone offset), computes the
interval duration in minutes, and deduplicates on start_date so that
repeated ingestion runs don't produce duplicate rows.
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


def transform_silver_consumption() -> pl.DataFrame:
    df = pl.read_delta("s3://bronze/consumption", storage_options=MINIO_STORAGE_OPTIONS)

    df = (
        df.with_columns(
            pl.col("start_date")
            .str.to_datetime("%Y-%m-%dT%H:%M:%S%z")
            .dt.convert_time_zone("Europe/Paris")
            .alias("start_date"),
            pl.col("end_date")
            .str.to_datetime("%Y-%m-%dT%H:%M:%S%z")
            .dt.convert_time_zone("Europe/Paris")
            .alias("end_date"),
            pl.col("value_mw").cast(pl.Float64),
        )
        .with_columns(
            (
                (pl.col("end_date") - pl.col("start_date")).dt.total_minutes()
            ).alias("duration_min"),
        )
        # Overlapping loads (daily runs, backfills) keep the most recently ingested row.
        .sort("ingested_at")
        .unique(subset=["start_date"], keep="last")
        .sort("start_date")
    )

    write_deltalake(
        "s3://silver/consumption",
        df.to_arrow(),
        storage_options=MINIO_STORAGE_OPTIONS,
        mode="overwrite",
        schema_mode="overwrite",
    )
    return df


if __name__ == "__main__":
    df = transform_silver_consumption()
    print(f"Silver consumption: {df.shape}")
    print(df.head())
