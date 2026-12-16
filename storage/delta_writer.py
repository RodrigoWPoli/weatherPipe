import os
import polars as pl
from deltalake import write_deltalake
from datetime import date

MINIO_STORAGE_OPTIONS = {
    "endpoint_url": os.environ.get("MINIO_ENDPOINT_URL", "http://localhost:9000"),
    "aws_access_key_id": "minioadmin",
    "aws_secret_access_key": "minioadmin",
    "allow_http": "true",
}

def write_bronze_weather(raw: dict, fetch_date: date) -> None:
    # UTC responses are stored with an explicit offset; rows without one are
    # legacy Europe/Paris wall-clock times (see transform/silver_weather.py).
    suffix = "+00:00" if raw.get("utc_offset_seconds") == 0 else ""
    df = pl.DataFrame({
        "timestamp": [t + suffix for t in raw["hourly"]["time"]],
        "temp_c":    raw["hourly"]["temperature_2m"],
        "wind_ms":   raw["hourly"]["windspeed_10m"],
        "precip_mm": raw["hourly"]["precipitation"],
        "cloud_pct": raw["hourly"]["cloudcover"],
        "lat":       raw["latitude"],
        "lon":       raw["longitude"],
        "ingested_at": str(fetch_date),
    })
    write_deltalake(
        "s3://bronze/weather",
        df.to_arrow(),
        storage_options=MINIO_STORAGE_OPTIONS,
        mode="append",
        partition_by=["ingested_at"],
    )

def write_bronze_consumption(raw: dict, fetch_date: date) -> None:
    from ingestion.rte_client import series_values

    records = series_values(raw, "REALISED")
    df = pl.DataFrame({
        "start_date":       [r["start_date"] for r in records],
        "end_date":         [r["end_date"]   for r in records],
        "value_mw":         [r["value"]      for r in records],
        "ingested_at":      str(fetch_date),
    })
    write_deltalake(
        "s3://bronze/consumption",
        df.to_arrow(),
        storage_options=MINIO_STORAGE_OPTIONS,
        mode="append",
        partition_by=["ingested_at"],
    )
    
if __name__ == "__main__":
    import os
    from dotenv import load_dotenv
    from ingestion.openmeteo_client import fetch_historical
    from ingestion.rte_client import RTEClient
    from datetime import date, datetime, timedelta

    load_dotenv()

    yesterday = date.today() - timedelta(days=1)

    raw_weather = fetch_historical(yesterday, yesterday)
    write_bronze_weather(raw_weather, yesterday)
    print("Bronze weather written.")

    client = RTEClient(os.getenv("RTE_CLIENT_ID"), os.getenv("RTE_CLIENT_SECRET"))
    today     = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    start     = today - timedelta(days=7)
    end       = today
    raw_consumption = client.fetch_consumption(start, end)
    write_bronze_consumption(raw_consumption, yesterday)
    print("Bronze consumption written.")
    
    df = pl.read_delta("s3://bronze/weather", storage_options=MINIO_STORAGE_OPTIONS)
    print(df.shape)
    print(df.head())
    
    df = pl.read_delta("s3://bronze/consumption", storage_options=MINIO_STORAGE_OPTIONS)
    print(df.shape)
    print(df.head())
