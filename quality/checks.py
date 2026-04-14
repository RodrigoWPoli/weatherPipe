"""
Data quality checks for silver and gold tables.

Each check function raises AssertionError with a descriptive message if
the check fails, so Airflow task failures surface a clear root cause.
"""

from __future__ import annotations

import os
from datetime import date, timedelta

import polars as pl
from deltalake import DeltaTable

MINIO_STORAGE_OPTIONS = {
    "endpoint_url": os.environ.get("MINIO_ENDPOINT_URL", "http://localhost:9000"),
    "aws_access_key_id": "minioadmin",
    "aws_secret_access_key": "minioadmin",
    "allow_http": "true",
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load(path: str) -> pl.DataFrame:
    return pl.read_delta(path, storage_options=MINIO_STORAGE_OPTIONS)


def _assert_no_nulls(df: pl.DataFrame, cols: list[str], table: str) -> None:
    for col in cols:
        n = df[col].null_count()
        assert n == 0, f"[{table}] column '{col}' has {n} null(s)"


def _assert_range(df: pl.DataFrame, col: str, lo: float, hi: float, table: str) -> None:
    out = df.filter((pl.col(col) < lo) | (pl.col(col) > hi))
    assert out.is_empty(), (
        f"[{table}] column '{col}' has {len(out)} value(s) outside [{lo}, {hi}]: "
        f"{out[col].to_list()[:5]}"
    )


def _assert_freshness(df: pl.DataFrame, ts_col: str, max_lag_days: int, table: str) -> None:
    latest = df[ts_col].cast(pl.Datetime).max()
    threshold = (date.today() - timedelta(days=max_lag_days))
    assert latest is not None, f"[{table}] '{ts_col}' is entirely null"
    assert latest.date() >= threshold, (
        f"[{table}] latest '{ts_col}' is {latest.date()}, "
        f"older than {max_lag_days}-day threshold ({threshold})"
    )


# ---------------------------------------------------------------------------
# Silver: weather
# ---------------------------------------------------------------------------

def check_silver_weather() -> None:
    df = _load("s3://silver/weather")

    _assert_no_nulls(df, ["timestamp", "temp_c", "wind_ms", "precip_mm", "cloud_pct"], "silver/weather")
    _assert_range(df, "temp_c",    -50.0, 60.0,  "silver/weather")
    _assert_range(df, "wind_ms",     0.0, 120.0, "silver/weather")
    _assert_range(df, "precip_mm",   0.0, 500.0, "silver/weather")
    _assert_range(df, "cloud_pct",   0.0, 100.0, "silver/weather")
    _assert_freshness(df, "timestamp", max_lag_days=2, table="silver/weather")

    print(f"[OK] silver/weather  rows={len(df)}")


# ---------------------------------------------------------------------------
# Silver: consumption
# ---------------------------------------------------------------------------

def check_silver_consumption() -> None:
    df = _load("s3://silver/consumption")

    _assert_no_nulls(df, ["start_date", "end_date", "value_mw"], "silver/consumption")
    _assert_range(df, "value_mw", 0.0, 150_000.0, "silver/consumption")  # MW — France peak ~100 GW

    bad_order = df.filter(pl.col("end_date") <= pl.col("start_date"))
    assert bad_order.is_empty(), (
        f"[silver/consumption] {len(bad_order)} row(s) where end_date <= start_date"
    )

    _assert_freshness(df, "start_date", max_lag_days=2, table="silver/consumption")

    print(f"[OK] silver/consumption  rows={len(df)}")


# ---------------------------------------------------------------------------
# Gold: joined
# ---------------------------------------------------------------------------

def check_gold_joined() -> None:
    df = _load("s3://gold/weather_consumption")

    _assert_no_nulls(df, ["start_date", "value_mw"], "gold/weather_consumption")

    unmatched = df.filter(pl.col("temp_c").is_null())
    pct = len(unmatched) / max(len(df), 1) * 100
    assert pct < 5.0, (
        f"[gold/weather_consumption] {pct:.1f}% of rows have no weather match (threshold 5%)"
    )

    print(f"[OK] gold/weather_consumption  rows={len(df)}  unmatched={len(unmatched)} ({pct:.1f}%)")


# ---------------------------------------------------------------------------
# Run all checks
# ---------------------------------------------------------------------------

def run_all() -> None:
    check_silver_weather()
    check_silver_consumption()
    check_gold_joined()


if __name__ == "__main__":
    run_all()
