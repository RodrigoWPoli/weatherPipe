"""
weatherPipe daily DAG

Schedule: 06:00 Europe/Paris every day
  ingest_weather  ──┐
                    ├──▶  silver_weather  ──┐
  ingest_consumption ──▶  silver_consumption ──▶  gold_joined  ──▶  quality_checks
"""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="weatherpipe_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="Europe/Paris"),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["weatherpipe"],
)
def weatherpipe_daily():

    # ------------------------------------------------------------------
    # Ingestion
    # ------------------------------------------------------------------

    @task()
    def ingest_weather() -> dict:
        from ingestion.openmeteo_client import fetch_historical

        yesterday = date.today() - timedelta(days=1)
        two_weeks_ago = date.today() - timedelta(days=14)
        raw = fetch_historical(two_weeks_ago, yesterday)
        return raw

    @task()
    def ingest_consumption() -> dict:
        from ingestion.rte_client import PARIS, RTEClient

        client = RTEClient(
            os.environ["RTE_CLIENT_ID"],
            os.environ["RTE_CLIENT_SECRET"],
        )
        # Midnight in Paris, not in the container's timezone (UTC).
        today = datetime.now(PARIS).replace(hour=0, minute=0, second=0, microsecond=0)
        start = today - timedelta(days=7)
        raw = client.fetch_consumption(start, today)
        return raw

    # ------------------------------------------------------------------
    # Bronze storage
    # ------------------------------------------------------------------

    @task()
    def store_bronze_weather(raw: dict) -> None:
        from storage.delta_writer import write_bronze_weather

        yesterday = date.today() - timedelta(days=1)
        write_bronze_weather(raw, yesterday)

    @task()
    def store_bronze_consumption(raw: dict) -> None:
        from storage.delta_writer import write_bronze_consumption

        yesterday = date.today() - timedelta(days=1)
        write_bronze_consumption(raw, yesterday)

    # ------------------------------------------------------------------
    # Silver transforms
    # ------------------------------------------------------------------

    @task()
    def silver_weather() -> None:
        from transform.silver_weather import transform_silver_weather

        transform_silver_weather()

    @task()
    def silver_consumption() -> None:
        from transform.silver_consumption import transform_silver_consumption

        transform_silver_consumption()

    # ------------------------------------------------------------------
    # Gold
    # ------------------------------------------------------------------

    @task()
    def gold_joined() -> None:
        from transform.gold_joined import transform_gold_joined

        transform_gold_joined()

    # ------------------------------------------------------------------
    # Quality
    # ------------------------------------------------------------------

    @task()
    def quality_checks() -> None:
        from quality.checks import run_all

        run_all()

    # ------------------------------------------------------------------
    # Export to Postgres (for Grafana)
    # ------------------------------------------------------------------

    @task()
    def export_to_postgres() -> None:
        from storage.export_to_postgres import export_gold_to_postgres

        export_gold_to_postgres()

    # ------------------------------------------------------------------
    # Wire up the DAG
    # ------------------------------------------------------------------

    raw_w = ingest_weather()
    raw_c = ingest_consumption()

    bronze_w = store_bronze_weather(raw_w)
    bronze_c = store_bronze_consumption(raw_c)

    silver_w = silver_weather()
    silver_c = silver_consumption()

    bronze_w >> silver_w
    bronze_c >> silver_c

    gold = gold_joined()
    [silver_w, silver_c] >> gold

    gold >> quality_checks() >> export_to_postgres()


weatherpipe_daily()
