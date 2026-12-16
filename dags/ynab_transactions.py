"""Daily YNAB transactions -> warehouse. Runs the etl-ynab image; all logic lives in that repo."""
from __future__ import annotations

import pendulum
from airflow.sdk import dag

from common.k8s import DEFAULT_ARGS, image, pipeline_pod

# Pinned tag from etl-ynab CI (1.0.<run> or sha-<commit>); bump it with a commit here.
IMAGE = image("etl-ynab", "1.0.2")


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
    # Non-secret settings come from the `etl-ynab` ConfigMap in `jobs`; the pod fetches its secrets from
    # Infisical at runtime, authenticating with the `etl-ynab` ServiceAccount token.
    pipeline_pod(
        "sync", IMAGE, config_map_name="etl-ynab", service_account_name="etl-ynab", arguments=["sync"]
    )


ynab_transactions()
