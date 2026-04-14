"""
Silver → Gold: weather × consumption

Joins the two silver tables on the UTC hour so each consumption interval
is paired with the weather reading that covers that hour.  The result is
one row per consumption interval enriched with co-located weather data.

Join key: the truncated hour of silver_consumption.start_date (UTC)
          is matched to silver_weather.timestamp (already hourly, Europe/Paris →
          cast to UTC for alignment).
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


def transform_gold_joined() -> pl.DataFrame:
    weather = pl.read_delta("s3://silver/weather", storage_options=MINIO_STORAGE_OPTIONS)
    consumption = pl.read_delta("s3://silver/consumption", storage_options=MINIO_STORAGE_OPTIONS)

    # Align timezones: weather timestamp has no tz (Europe/Paris wall clock),
    # consumption start_date carries Europe/Paris tz.  Convert both to UTC-naive
    # truncated to the hour for the join key.
    weather = weather.with_columns(
        pl.col("timestamp")
        .dt.replace_time_zone("Europe/Paris")
        .dt.convert_time_zone("UTC")
        .dt.truncate("1h")
        .alias("join_hour"),
    )

    consumption = consumption.with_columns(
        pl.col("start_date")
        .dt.convert_time_zone("UTC")
        .dt.truncate("1h")
        .alias("join_hour"),
    )

    gold = consumption.join(weather, on="join_hour", how="left").drop("join_hour")

    write_deltalake(
        "s3://gold/weather_consumption",
        gold.to_arrow(),
        storage_options=MINIO_STORAGE_OPTIONS,
        mode="overwrite",
        schema_mode="overwrite",
    )
    return gold


if __name__ == "__main__":
    df = transform_gold_joined()
    print(f"Gold joined: {df.shape}")
    print(df.head())
