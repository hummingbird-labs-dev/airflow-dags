# airflow-dags

DAGs and ETL pipelines for the Hummingbird Labs Airflow (Airflow 3, `backing-services` namespace). Airflow syncs this repo with git-sync (`main`, DAG folder `dags/`); `platform` sets `PYTHONPATH` so `common` and `pipelines` import from the repo root. System design lives in the [`architecture`](https://github.com/hummingbird-labs-dev/architecture) repo.

## Layout

```text
dags/                 thin DAG files only: schedule, retries, task wiring
common/               shared helpers (warehouse connection, migrations, state, HTTP session)
pipelines/<name>/     client (extract), transform (pure), load (upserts), pipeline (orchestration), sql/ migrations
sql/                  one-time warehouse bootstrap (database + role)
tests/                pytest unit tests + DAG import/convention test
```

Adding a pipeline: create `pipelines/<name>/` with its own `sql/NNN_*.sql` migrations and its own schema, add a thin `dags/<name>.py`, add tests. Reuse `common.db` for connections, migrations (`etl.schema_migrations`) and incremental state (`etl.sync_state`).

## Dependencies

Only what the stock `apache/airflow:3.2.2` image ships (requests, Postgres/HTTP providers, psycopg2), so no custom image is needed. A pipeline that needs heavy or conflicting dependencies should move to a `KubernetesPodOperator` task with its own per-pipeline image; the `pipelines/<name>` logic stays the same.

## Warehouse

Pipelines write to the `warehouse` database (never Airflow's metadata DB) as role `etl`, which owns the database. One-time bootstrap: see `sql/bootstrap_warehouse.sql`. Schemas are created by migrations; `etl` holds bookkeeping tables.

## Credentials

Airflow gets them from Infisical via the `airflow-connections` secret in `platform`, exposed as env vars:

| Airflow object | Env var | Infisical keys |
| --- | --- | --- |
| Connection `warehouse_db` | `AIRFLOW_CONN_WAREHOUSE_DB` | `WAREHOUSE_DB_PASSWORD` |
| Connection `ynab_api` | `AIRFLOW_CONN_YNAB_API` | `YNAB_API_TOKEN` |
| Variable `YNAB_BUDGET_ID` | `AIRFLOW_VAR_YNAB_BUDGET_ID` | `YNAB_BUDGET_ID` (optional, default `last-used`) |

## YNAB transactions (`ynab_transactions`, daily 06:00 UTC)

1. `migrate` applies pending SQL migrations.
2. `sync` calls YNAB with `last_knowledge_of_server` (delta), upserts `ynab.transactions` / `ynab.subtransactions` (amounts in milliunits, deletions kept as `deleted = true`), and stores the new `server_knowledge` in `etl.sync_state` **in the same transaction**. The first run is a full load; re-runs are idempotent.

Full reload: `DELETE FROM etl.sync_state WHERE pipeline = 'ynab';` then trigger the DAG.

## Development

```bash
pip install "apache-airflow==3.2.2" apache-airflow-providers-postgres apache-airflow-providers-http pytest ruff \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt
ruff check . && pytest
```

CI runs the same on pull requests and `main`.
