"""Emails all Medical-category YNAB transactions after each successful sync, only when the content changed."""
from __future__ import annotations

import pendulum
from airflow.sdk import Asset, dag

from common.k8s import DEFAULT_ARGS, image, pipeline_pod

# Same image as ynab_transactions (the `report` command); bump both together.
IMAGE = image("etl-ynab", "1.0.2")

# Updated by ynab_transactions; the report runs whenever a sync finishes successfully.
YNAB_TRANSACTIONS = Asset("postgres://warehouse/ynab/transactions")


@dag(
    dag_id="ynab_medical_report",
    schedule=[YNAB_TRANSACTIONS],
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ynab", "report"],
)
def ynab_medical_report():
    # Needs SMTP_* and REPORT_TO in the `etl-ynab` Secret on top of the DB settings.
    pipeline_pod("report", IMAGE, secret_name="etl-ynab", arguments=["report"])


ynab_medical_report()
