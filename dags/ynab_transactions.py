"""Daily YNAB transactions -> warehouse. Runs the etl-ynab image; all logic lives in that repo."""
from __future__ import annotations

import pendulum
from airflow.sdk import Asset, dag

from common.k8s import DEFAULT_ARGS, image, pipeline_pod

# Pinned tag from etl-ynab CI (1.0.<run> or sha-<commit>); bump it with a commit here.
IMAGE = image("etl-ynab", "1.0.2")

YNAB_TRANSACTIONS = Asset("postgres://postgresql.platform-services:5432/warehouse/ynab/transactions")


@dag(
    dag_id="ynab_transactions",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ynab", "etl"],
)
def ynab_transactions():
    # TEMPORARY: Infisical runtime auth (config_map_name="etl-ynab", service_account_name="etl-ynab") returned
    # HTTP 401 at login; env comes from the `etl-ynab` Secret in `jobs` until the identity is fixed.
    pipeline_pod("sync", IMAGE, secret_name="etl-ynab", arguments=["sync"], outlets=[YNAB_TRANSACTIONS])


ynab_transactions()
