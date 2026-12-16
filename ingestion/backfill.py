"""
Historical backfill into the bronze layer.

Loads Open-Meteo archive weather and RTE realised consumption for a date
range, in chunks the APIs accept, and appends them to the bronze tables.
Re-running over the same dates is safe: silver keeps the latest copy of
each timestamp.

Usage (from the project root):
    uv run python -m ingestion.backfill                      # last 2 years
    uv run python -m ingestion.backfill --start 2024-01-01 --end 2025-12-31
"""

import argparse
import os
from collections.abc import Iterator
from datetime import date, datetime, timedelta

from dotenv import load_dotenv

from ingestion.openmeteo_client import fetch_historical
from ingestion.rte_client import MAX_DAYS_PER_CALL, PARIS, RTEClient, series_values
from storage.delta_writer import write_bronze_consumption, write_bronze_weather

WEATHER_DAYS_PER_CALL = 366


def _chunks(start: date, end: date, days: int) -> Iterator[tuple[date, date]]:
    """Yield inclusive [chunk_start, chunk_end] date ranges covering start..end."""
    current = start
    while current <= end:
        chunk_end = min(current + timedelta(days=days - 1), end)
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


def backfill_weather(start: date, end: date, ingested_at: date) -> int:
    rows = 0
    for chunk_start, chunk_end in _chunks(start, end, WEATHER_DAYS_PER_CALL):
        raw = fetch_historical(chunk_start, chunk_end)
        write_bronze_weather(raw, ingested_at)
        n = len(raw["hourly"]["time"])
        rows += n
        print(f"weather      {chunk_start} → {chunk_end}: {n} rows")
    return rows


def backfill_consumption(start: date, end: date, ingested_at: date) -> int:
    client = RTEClient(os.environ["RTE_CLIENT_ID"], os.environ["RTE_CLIENT_SECRET"])
    rows = 0
    for chunk_start, chunk_end in _chunks(start, end, MAX_DAYS_PER_CALL):
        # The API end bound is exclusive: ask up to midnight after chunk_end.
        start_dt = datetime(chunk_start.year, chunk_start.month, chunk_start.day, tzinfo=PARIS)
        end_day = chunk_end + timedelta(days=1)
        end_dt = datetime(end_day.year, end_day.month, end_day.day, tzinfo=PARIS)
        raw = client.fetch_consumption(start_dt, end_dt)
        n = len(series_values(raw))
        if n:
            write_bronze_consumption(raw, ingested_at)
        rows += n
        print(f"consumption  {chunk_start} → {chunk_end}: {n} rows")
    return rows


def main() -> None:
    load_dotenv()
    yesterday = date.today() - timedelta(days=1)

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, default=yesterday - timedelta(days=730),
                        help="first day to load (default: 2 years before yesterday)")
    parser.add_argument("--end", type=date.fromisoformat, default=yesterday,
                        help="last day to load, inclusive (default: yesterday)")
    parser.add_argument("--only", choices=["weather", "consumption"],
                        help="load only one source")
    args = parser.parse_args()
    if args.start > args.end:
        parser.error("--start must be on or before --end")

    ingested_at = date.today()
    print(f"Backfilling {args.start} → {args.end}")
    if args.only in (None, "weather"):
        print(f"weather total: {backfill_weather(args.start, args.end, ingested_at)} rows")
    if args.only in (None, "consumption"):
        print(f"consumption total: {backfill_consumption(args.start, args.end, ingested_at)} rows")


if __name__ == "__main__":
    main()
