"""Unit tests for transform, upsert SQL, delta/state logic and migrations (no DB needed)."""
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from common import db
from pipelines.ynab import load, pipeline
from pipelines.ynab.transform import SUBTRANSACTION_COLUMNS, TRANSACTION_COLUMNS, transform

TX = {
    "id": "t1", "account_id": "a1", "account_name": "Checking", "date": "2026-01-02",
    "amount": -12340, "memo": "lunch", "cleared": "cleared", "approved": True,
    "payee_id": "p1", "payee_name": "Cafe", "category_id": "c1", "category_name": "Food",
    "deleted": False,
    "subtransactions": [{"id": "s1", "amount": -5000, "memo": None, "deleted": False}],
}


def test_transform_maps_columns_and_flattens_subtransactions():
    tx_rows, sub_rows = transform("b1", [TX])
    assert len(tx_rows[0]) == len(TRANSACTION_COLUMNS)
    row = dict(zip(TRANSACTION_COLUMNS, tx_rows[0], strict=True))
    assert row["budget_id"] == "b1" and row["amount"] == -12340 and row["deleted"] is False
    assert '"id": "t1"' in row["raw"]
    assert len(sub_rows[0]) == len(SUBTRANSACTION_COLUMNS)
    assert dict(zip(SUBTRANSACTION_COLUMNS, sub_rows[0], strict=True))["transaction_id"] == "t1"


def test_transform_defaults_for_sparse_and_deleted():
    tx_rows, sub_rows = transform("b1", [{"id": "t2", "deleted": True}])
    row = dict(zip(TRANSACTION_COLUMNS, tx_rows[0], strict=True))
    assert row["deleted"] is True and row["approved"] is False and row["amount"] is None
    assert sub_rows == []


def test_upsert_sql_is_conflict_safe():
    assert "ON CONFLICT (id) DO UPDATE" in load.TRANSACTIONS_UPSERT_SQL
    assert "synced_at = now()" in load.TRANSACTIONS_UPSERT_SQL
    assert "id = EXCLUDED.id" not in load.TRANSACTIONS_UPSERT_SQL


def _conn(stored):
    cur = MagicMock()
    cur.fetchone.return_value = (stored,) if stored is not None else None
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    return conn, cur


def test_first_run_is_full_fetch_then_stores_knowledge():
    conn, cur = _conn(None)
    fetch = MagicMock(return_value=([TX], 42))
    with patch.object(pipeline, "upsert_transactions") as up:
        result = pipeline.sync_transactions(conn, "tok", "b1", fetch=fetch)
    fetch.assert_called_once_with("tok", "b1", None)
    up.assert_called_once()
    assert result["server_knowledge"] == 42 and result["transactions"] == 1
    last_sql, last_args = cur.execute.call_args[0]
    assert "etl.sync_state" in last_sql and last_args == ("ynab", "transactions_server_knowledge:b1", "42")


def test_later_run_passes_stored_knowledge():
    conn, _ = _conn("42")
    fetch = MagicMock(return_value=([], 50))
    with patch.object(pipeline, "upsert_transactions"):
        result = pipeline.sync_transactions(conn, "tok", "b1", fetch=fetch)
    fetch.assert_called_once_with("tok", "b1", 42)
    assert result["previous_server_knowledge"] == 42


def test_failed_load_does_not_advance_state():
    conn, cur = _conn("42")
    fetch = MagicMock(return_value=([TX], 50))
    with patch.object(pipeline, "upsert_transactions", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError):
            pipeline.sync_transactions(conn, "tok", "b1", fetch=fetch)
    assert not any("INSERT INTO etl.sync_state" in c[0][0] for c in cur.execute.call_args_list)


def test_apply_migrations_skips_applied(tmp_path: Path):
    (tmp_path / "001_a.sql").write_text("SELECT 1;")
    (tmp_path / "002_b.sql").write_text("SELECT 2;")
    conn, cur = _conn(None)
    cur.fetchall.return_value = [("001_a.sql",)]
    assert db.apply_migrations(conn, "ynab", tmp_path) == ["002_b.sql"]


def test_client_sends_delta_param():
    from pipelines.ynab.client import fetch_transactions

    session = MagicMock()
    session.get.return_value.json.return_value = {"data": {"transactions": [TX], "server_knowledge": 7}}
    txs, sk = fetch_transactions("tok", "b1", last_knowledge=3, session=session)
    assert sk == 7 and txs == [TX]
    kwargs = session.get.call_args.kwargs
    assert kwargs["params"] == {"last_knowledge_of_server": 3}
    assert kwargs["headers"]["Authorization"] == "Bearer tok"
