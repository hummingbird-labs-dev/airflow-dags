"""Emails all Medical-category YNAB transactions after each successful sync, only when the content changed."""
from __future__ import annotations

import pendulum
from airflow.sdk import Asset, dag

from common.k8s import DEFAULT_ARGS, image, pipeline_pod

# Pinned tag from etl-hsa-reports CI (1.0.<run> or sha-<commit>); bump it with a commit here.
IMAGE = image("etl-hsa-reports", "1.0.2")

# Updated by ynab_transactions; the report runs whenever a sync finishes successfully.
YNAB_TRANSACTIONS = Asset("postgres://postgresql.platform-services:5432/warehouse/ynab/transactions")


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
    # Env (DB role hsa_reports, SMTP_*, REPORT_TO) comes from the `etl-hsa-reports` Secret in `jobs`.
    pipeline_pod("medical", IMAGE, secret_name="etl-hsa-reports", arguments=["medical"])


ynab_medical_report()
