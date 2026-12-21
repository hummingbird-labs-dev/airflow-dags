# airflow-dags

Thin DAG definitions for the Hummingbird Labs Airflow (Airflow 3, `platform-services` namespace). Airflow syncs this repo with git-sync (`main`, DAG folder `dags/`; `PYTHONPATH` is the repo root so `common` imports). System design lives in the [`architecture`](https://github.com/hummingbird-labs-dev/architecture) repo.

## Pattern: one repo and one image per pipeline

Pipeline code does **not** live here. Each pipeline is its own public repo (`etl-<name>`, e.g. [etl-ynab](https://github.com/hummingbird-labs-dev/etl-ynab)) with a CLI, tests, migrations and a Dockerfile; its CI pushes `registry.lan.hummingbirdlabs.dev/etl-<name>` (tags `1.0.<run>`, `sha-<commit>`, `latest`). A DAG here only schedules a `KubernetesPodOperator` pod running that image in the `jobs` namespace. Dependencies therefore never conflict with Airflow's own image, and Airflow holds no pipeline credentials.

```text
dags/             one thin file per pipeline: schedule, retries, pod wiring
common/k8s.py     shared conventions: pod helper (restricted pod security, env from Secret/ConfigMap, optional ServiceAccount), registry, default_args
sql/              one-time warehouse bootstrap (database + role)
tests/            helper tests + DAG import/convention test
```

DAG conventions (enforced by `tests/test_dags.py`): `catchup=False`, at least one retry, tags.

## Adding a new pipeline

1. Create `hummingbird-labs-dev/etl-<name>` (copy [etl-ynab](https://github.com/hummingbird-labs-dev/etl-ynab): `python -m etl_<name> {migrate,sync}`, own schema + `sql/NNN_*.sql` migrations, tests, Dockerfile with a non-root user, CI).
2. Secrets: the shared warehouse connection is Secret `warehouse-db` (and ConfigMap/ServiceAccount `warehouse` for runtime Infisical login), owned by `platform`. Pipeline-specific secrets are owned by the pipeline repo: its CI applies an `InfisicalStaticSecret` producing Secret `etl-<name>` into `jobs` (see etl-ynab `deploy/`). Preferred long-term is runtime lookup (the pipeline reads its own secrets from Infisical with Kubernetes Auth, see etl-ynab `config.py`).
3. Add `dags/<name>.py`:

```python
IMAGE = image("etl-<name>", "1.0.7")  # pinned published tag; bump with a commit
...
pipeline_pod("sync", IMAGE, config_map_name="etl-<name>", service_account_name="etl-<name>", arguments=["sync"])
```

4. `ruff check . && pytest`, merge to `main`; git-sync picks it up within a minute.

## Image tag pinning

Pin a specific `1.0.<run>` or `sha-<commit>` tag in the DAG file so a DAG change is a reviewable commit and rollbacks are a revert. `latest` is only a bootstrap value before the first pinned tag exists (use pull policy `Always` with it, as `ynab_transactions` does).

## Warehouse

Pipelines write to the `warehouse` database (never Airflow's metadata DB) as role `etl`, which owns it. One-time bootstrap: `sql/bootstrap_warehouse.sql`. Each pipeline owns its schema via its own migrations; bookkeeping lives in schema `etl`.

## Development

```bash
pip install "apache-airflow==3.2.2" apache-airflow-providers-cncf-kubernetes pytest ruff \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt
ruff check . && pytest
```
