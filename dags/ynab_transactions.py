"""Daily YNAB transactions -> warehouse. Runs the etl-ynab image; all logic lives in that repo."""
from __future__ import annotations

import pendulum
from airflow.sdk import dag

from common.k8s import DEFAULT_ARGS, image, pipeline_pod

# Pin a published tag from etl-ynab CI (1.0.<run> or sha-<commit>) and bump it with a commit here.
# "latest" is only a bootstrap value until a pinned tag exists, hence pull policy Always.
IMAGE = image("etl-ynab", "latest")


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
    # Env (WAREHOUSE_DB_URL, YNAB_API_TOKEN, YNAB_BUDGET_ID) comes from the `etl-ynab` Secret in `jobs`.
    pipeline_pod("sync", IMAGE, secret_name="etl-ynab", arguments=["sync"], image_pull_policy="Always")


ynab_transactions()
