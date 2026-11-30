"""Regression tests for the first high-priority database boundary refactor."""

from __future__ import annotations

import ast
import re
import sqlite3
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from database import daedalus_reference_store, iic_store
from database.update_inventory import inventory_rows
from ikaros_app.update import Instrument, build_plan, fetch_inventory
from ingestion.iic import BatchKey, SnowflakeIIC, Status
from run.import_verified_market_reference import store_contracts, store_weights

ROOT = Path(__file__).resolve().parents[1]


def test_refactored_non_database_modules_are_sql_free() -> None:
    for module_path in (
        "ikaros_app/update.py",
        "ingestion/iic.py",
        "run/import_verified_market_reference.py",
    ):
        syntax = ast.parse((ROOT / module_path).read_text(encoding="utf-8"))
        for node in ast.walk(syntax):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                assert node.func.attr not in {
                    "cursor",
                    "execute",
                    "executemany",
                    "fetchall",
                    "fetchone",
                }, (module_path, node.lineno)
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert not re.search(
                    r"\b(SELECT\s+.+?\s+FROM|INSERT\s+INTO|MERGE\s+INTO|UPDATE\s+\w+\s+SET|CREATE\s+TABLE|ALTER\s+TABLE)\b",
                    node.value,
                    re.I | re.S,
                ), (module_path, node.lineno)


def test_database_starter_no_longer_imports_run_module() -> None:
    tree = ast.parse((ROOT / "database/daedalus_starter.py").read_text(encoding="utf-8"))
    assert all(
        not x.module.startswith("run.")
        for x in ast.walk(tree)
        if isinstance(x, ast.ImportFrom) and x.module
    )


class Cursor:
    def __init__(self, connection: "Connection") -> None:
        self.connection = connection
        self.records: list[tuple] = []
        self.sql = ""

    def execute(self, sql: str, params: tuple = ()) -> None:
        self.connection.calls.append((sql, params))
        self.sql = sql
        if sql.startswith("SELECT"):
            self.records = self.connection.records

    def fetchall(self) -> list[tuple]:
        return self.records

    def close(self) -> None:
        pass


class Connection:
    def __init__(self, records: list[tuple] | None = None):
        self.records = records or []
        self.calls: list[tuple[str, tuple]] = []

    def cursor(self) -> Cursor:
        return Cursor(self)


def test_inventory_keeps_all_datasets_and_return_shape() -> None:
    for dataset in (
        "GPW",
        "US",
        "PSE",
        "XETRA",
        "PARIS",
        "LSE",
        "BSE",
        "FX",
        "WIG20",
        "RATES",
        "FW20",
        "DERIVATIVES",
    ):
        expiry = date(2026, 12, 18)
        rows = (
            [("PZU.WA", datetime(2026, 11, 27, 0), expiry)]
            if dataset in {"FW20", "DERIVATIVES"}
            else [("PZU.WA", datetime(2026, 11, 27, 0))]
        )
        conn = Connection(rows)
        inventory = fetch_inventory(conn, dataset)
        assert inventory[0] == Instrument(
            "PZU.WA", date(2026, 11, 27), expiry if dataset in {"FW20", "DERIVATIVES"} else None
        )
        assert conn.calls[0][0].lstrip().upper().startswith("SELECT")
        assert (
            conn.calls[0][1] == (dataset,)
            if dataset in {"GPW", "US", "PSE", "XETRA", "PARIS", "LSE", "BSE"}
            else conn.calls[0][1] == ()
        )
    with pytest.raises(ValueError, match="Unsupported"):
        inventory_rows(connection=Connection(), dataset="INVALID")


def test_update_planner_unchanged_for_equity() -> None:
    plan = build_plan(
        {"GPW": [Instrument("PZU.WA", date(2026, 11, 26))]},
        target=date(2026, 11, 27),
        datasets=("GPW",),
    )
    assert len(plan.jobs) == 1
    assert plan.jobs[0].symbols == ("PZU.WA",)
    assert plan.jobs[0].start == date(2026, 11, 25)


def test_iic_new_retry_finish_and_no_duplicates() -> None:
    key = BatchKey("GPW", "PZU.WA", "YFINANCE", date(2026, 11, 26), date(2026, 11, 27))
    conn = Connection()
    iic = SnowflakeIIC(conn)
    iic.prepare()
    assert 'CREATE TABLE IF NOT EXISTS "IIC_BATCHES"' in conn.calls[0][0]
    assert iic.start(key) == (True, "NEW")
    writes = [sql for sql, _ in conn.calls if sql.startswith("INSERT")]
    assert len(writes) == 1
    assert writes[0].count("CURRENT_TIMESTAMP()") == 2
    # Mock a persisted RUNNING row, then exercise the public eligibility check.
    conn.records = [("id-1", "RUNNING", datetime.now(timezone.utc), 1)]
    assert iic.start(key) == (False, "IN_PROGRESS")
    assert iic.start(key, force=True) == (
        False,
        "IN_PROGRESS",
    )  # force does not override live lease
    conn.records = [("id-1", "RUNNING", datetime.now(timezone.utc) - timedelta(hours=2), 1)]
    assert iic.start(key) == (True, "RETRY")
    assert any("ATTEMPTS" in sql for sql, _ in conn.calls if sql.startswith("UPDATE"))
    iic.finish(key, Status.SUCCESS, fetched=10, candidate=8)
    assert any("FINISHED_AT" in sql for sql, _ in conn.calls if sql.startswith("UPDATE"))
    with pytest.raises(ValueError, match="Cannot finish"):
        iic.finish(key, Status.RUNNING)
    conn.records = [("first", "SUCCESS", None, 1), ("second", "SUCCESS", None, 1)]
    with pytest.raises(RuntimeError, match="Duplicate IIC"):
        iic.read(key)


def test_iic_store_error_is_truncated_to_four_thousand_chars() -> None:
    conn = Connection()
    iic_store.IICStore(conn).finish(
        batch_id="id", status="FAILED", fetched=0, candidate=0, error="x" * 5000
    )
    assert len(conn.calls[0][1][3]) == 4000


class SqliteConnection:
    def __init__(self) -> None:
        self.raw = sqlite3.connect(":memory:")
        self.raw.execute('CREATE TABLE "SECURITIES" ("SYMBOL" TEXT, "VENUE" TEXT)')
        self.raw.execute(
            'CREATE TABLE "INDEX_CONSTITUENTS" ("INDEX_SYMBOL" TEXT, "SECURITY_SYMBOL" TEXT, "WEIGHT" TEXT, "VALID_FROM" TEXT, "VALID_TO" TEXT, "SOURCE" TEXT)'
        )
        self.raw.execute("""CREATE TABLE "DERIVATIVE_CONTRACTS" ("CONTRACT_ID" TEXT, "SYMBOL" TEXT,
          "VENUE" TEXT, "INSTRUMENT_TYPE" TEXT, "UNDERLYING_SYMBOL" TEXT,
          "EXPIRY_DATE" TEXT, "CURRENCY" TEXT, "MULTIPLIER" TEXT,
          "STRIKE" TEXT, "OPTION_SIDE" TEXT, "SOURCE" TEXT)""")

    def execute(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        values = tuple(
            x.isoformat() if isinstance(x, date) else str(x) if isinstance(x, Decimal) else x
            for x in params
        )
        return self.raw.execute(sql, values)


def test_reference_store_preserves_idempotent_weights_and_contracts() -> None:
    c = SqliteConnection()
    d = date(2026, 9, 21)
    c.execute("INSERT INTO SECURITIES VALUES (?,?)", ("PZU.WA", "GPW"))
    weights = [{"symbol": "PZU.WA", "weight": Decimal("0.2"), "source": "GPW"}]
    assert store_weights(connection=c, as_of=d, items=weights) == 1
    assert store_weights(connection=c, as_of=d, items=weights) == 0
    spec = {
        "contract_id": "FW20Z2620",
        "symbol": "FW20Z2620",
        "venue": "GPW",
        "instrument_type": "FUTURE",
        "underlying_symbol": "WIG20",
        "expiry_date": date(2026, 12, 18),
        "currency": "PLN",
        "multiplier": Decimal(20),
        "strike": None,
        "option_side": None,
        "source": "https://example.test/contract",
    }
    assert store_contracts(connection=c, items=[spec]) == 1
    assert store_contracts(connection=c, items=[spec]) == 0
    assert c.execute('SELECT COUNT(*) FROM "DERIVATIVE_CONTRACTS"').fetchone()[0] == 1


def test_reference_import_rolls_back_if_store_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    c = SqliteConnection()
    monkeypatch.setattr(daedalus_reference_store, "ensure_reference_schema", lambda c: None)

    def fail(**_kwargs: object) -> None:
        raise ValueError("bad mapping")

    monkeypatch.setattr(daedalus_reference_store, "store_weights", fail)
    with pytest.raises(ValueError, match="bad mapping"):
        daedalus_reference_store.apply_reference_inputs(
            connection=c, as_of=date(2026, 11, 27), weights=[{"symbol": "PZU.WA"}], contracts=None
        )
    assert not c.raw.in_transaction
