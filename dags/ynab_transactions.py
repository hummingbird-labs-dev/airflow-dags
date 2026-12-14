"""Daily YNAB transactions -> warehouse ``ynab`` schema. Logic lives in pipelines/ynab."""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Variable, dag, task
from airflow.sdk.bases.hook import BaseHook

from common.db import warehouse_connection
from pipelines.ynab import pipeline


@dag(
    dag_id="ynab_transactions",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5), "retry_exponential_backoff": True},
    tags=["ynab", "etl"],
)
def ynab_transactions():
    @task
    def migrate() -> list[str]:
        with warehouse_connection() as conn:
            return pipeline.migrate(conn)

    @task
    def sync() -> dict:
        token = BaseHook.get_connection("ynab_api").password
        budget_id = Variable.get("YNAB_BUDGET_ID", default="last-used")
        with warehouse_connection() as conn:
            return pipeline.sync_transactions(conn, token, budget_id)

    migrate() >> sync()


ynab_transactions()
