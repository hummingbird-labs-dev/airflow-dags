"""Shared warehouse database helpers (psycopg2 via the Airflow Postgres provider)."""
from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

WAREHOUSE_CONN_ID = "warehouse_db"

MIGRATIONS_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS etl;
CREATE TABLE IF NOT EXISTS etl.schema_migrations (
  pipeline   TEXT NOT NULL,
  filename   TEXT NOT NULL,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (pipeline, filename)
);
"""

STATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS etl.sync_state (
  pipeline         TEXT NOT NULL,
  state_key        TEXT NOT NULL,
  state_value      TEXT NOT NULL,
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (pipeline, state_key)
);
"""


@contextmanager
def warehouse_connection(conn_id: str = WAREHOUSE_CONN_ID) -> Iterator:
    """Yield a psycopg2 connection; commit on success, roll back on error."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conn = PostgresHook(postgres_conn_id=conn_id).get_conn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def apply_migrations(conn, pipeline: str, migrations_dir: Path) -> list[str]:
    """Apply not-yet-applied ``*.sql`` files in lexical order; return the ones applied.

    Each file runs in the caller's transaction together with its bookkeeping row,
    so a failed migration leaves nothing half-applied. Files must be idempotent-safe
    to re-read but are only ever executed once per (pipeline, filename).
    """
    applied: list[str] = []
    with conn.cursor() as cur:
        cur.execute(MIGRATIONS_TABLE_SQL)
        cur.execute(STATE_TABLE_SQL)
        cur.execute("SELECT filename FROM etl.schema_migrations WHERE pipeline = %s", (pipeline,))
        done = {row[0] for row in cur.fetchall()}
        for path in sorted(migrations_dir.glob("*.sql")):
            if path.name in done:
                continue
            cur.execute(path.read_text())
            cur.execute(
                "INSERT INTO etl.schema_migrations (pipeline, filename) VALUES (%s, %s)",
                (pipeline, path.name),
            )
            applied.append(path.name)
    return applied


def get_state(cur, pipeline: str, key: str) -> str | None:
    cur.execute(
        "SELECT state_value FROM etl.sync_state WHERE pipeline = %s AND state_key = %s",
        (pipeline, key),
    )
    row = cur.fetchone()
    return row[0] if row else None


def set_state(cur, pipeline: str, key: str, value: str) -> None:
    cur.execute(
        """
        INSERT INTO etl.sync_state (pipeline, state_key, state_value)
        VALUES (%s, %s, %s)
        ON CONFLICT (pipeline, state_key)
        DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = now()
        """,
        (pipeline, key, value),
    )
