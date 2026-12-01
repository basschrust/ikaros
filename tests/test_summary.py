"""Read-only summary regression tests. No network, Snowflake account or DuckDB file needed."""

from __future__ import annotations

import sqlite3
import sys
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from types import ModuleType, SimpleNamespace

from database.market_summary import (
    collect,
    format_summary,
    open_selected_backend,
    resolve_duckdb_path,
)
from run.summary import main

TARGET = date(2026, 11, 27)


class BackendDB:
    def __init__(self, *, backend: str) -> None:
        self.backend = backend
        self.db = sqlite3.connect(":memory:")
        self.executed: list[tuple[str, tuple[object, ...]]] = []
        self.db.executescript("""
            CREATE TABLE "PRICES" ("SYMBOL" TEXT, "DATE" TEXT, "CLOSE" DECIMAL);
            CREATE TABLE "INDEX_PRICES" ("INDEX_SYMBOL" TEXT, "DATE" TEXT, "CLOSE" DECIMAL);
            CREATE TABLE "INDEX_CONSTITUENTS" (
                "INDEX_SYMBOL" TEXT, "SECURITY_SYMBOL" TEXT,
                "VALID_FROM" TEXT, "VALID_TO" TEXT);
            CREATE TABLE "FX_RATES" ("SYMBOL" TEXT, "DATE" TEXT, "CLOSE" DECIMAL);
            CREATE TABLE "DERIVATIVE_CONTRACTS" (
                "CONTRACT_ID" TEXT,"INSTRUMENT_TYPE" TEXT,"UNDERLYING_SYMBOL" TEXT,
                "EXPIRY_DATE" TEXT,"MULTIPLIER" INTEGER,"STRIKE" DECIMAL,"OPTION_SIDE" TEXT);
            CREATE TABLE "DERIVATIVE_PRICES" ("CONTRACT_ID" TEXT, "DATE" TEXT, "CLOSE" DECIMAL);
            CREATE TABLE "RATE_OBSERVATIONS" ("SERIES_ID" TEXT,"DATE" TEXT);
            INSERT INTO "INDEX_CONSTITUENTS" VALUES
                ('WIG20','PZU.WA','2026-09-21',NULL),
                ('WIG20','PKO.WA','2026-09-21',NULL);
            INSERT INTO "PRICES" VALUES ('PZU.WA','2026-11-27',70),('PKO.WA','2026-11-26',54);
            INSERT INTO "INDEX_PRICES" VALUES ('WIG20','2026-11-27',4050);
            INSERT INTO "FX_RATES" VALUES ('EURPLN=X','2026-11-27',4.2);
            INSERT INTO "DERIVATIVE_CONTRACTS" VALUES
                ('FW20Z2620','FUTURE','WIG20','2026-12-18',20,NULL,NULL),
                ('FW20H2720','FUTURE','WIG20','2027-03-19',20,NULL,NULL),
                ('FW20M2720','FUTURE','WIG20','2027-06-18',20,NULL,NULL),
                ('OW20Z264000','OPTION','WIG20','2026-12-18',10,4000,'CALL');
            INSERT INTO "DERIVATIVE_PRICES" VALUES
                ('FW20Z2620','2026-11-27',4101),
                ('FW20H2720','2026-11-26',4140),
                ('FW20M2720','2026-11-26',4100),
                ('OW20Z264000','2026-11-20',100),
                ('OW20Z264000','2026-11-23',101),
                ('OW20Z264000','2026-11-24',102),
                ('OW20Z264000','2026-11-27',103);
            INSERT INTO "RATE_OBSERVATIONS" VALUES ('PLNBPOL','2026-11-27');
        """)
        self.db.execute("PRAGMA query_only=ON")

    def _run(self, sql: str, values: tuple[object, ...] = ()):
        self.executed.append((sql, values))
        if "INFORMATION_SCHEMA.TABLES" in sql.upper():
            return self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        assert sql.lstrip().upper().startswith("SELECT"), sql
        if self.backend == "snowflake":
            assert "?" not in sql, sql
            sql = sql.replace("%s", "?")
        else:
            assert "%s" not in sql, sql
        return self.db.execute(sql, values)

    def execute(self, sql: str, values: tuple[object, ...] = ()):
        return self._run(sql, values)

    def cursor(self):
        parent = self

        class Cursor:
            def execute(self, sql, values=()):
                self._result = parent._run(sql, values)
                return self

            def fetchall(self):
                return self._result.fetchall()

            def close(self):
                return None

        return Cursor()


def test_duckdb_and_snowflake_report_same_accepted_data() -> None:
    snapshots = []
    for backend in ("duckdb", "snowflake"):
        conn = BackendDB(backend=backend)
        snapshot = collect(connection=conn, backend=backend, target=TARGET)
        snapshots.append(snapshot)
        assert all(sql.lstrip().upper().startswith("SELECT") for sql, _ in conn.executed)
        assert [x.rows for x in snapshot.domains] == [2, 1, 1, 3, 4, 1]
        assert [x.last for x in snapshot.futures] == [
            TARGET,
            date(2026, 11, 26),
            date(2026, 11, 26),
        ]
        assert snapshot.member_count == 2
        assert snapshot.member_prices_on_target == 1
        assert snapshot.options_with_four_closes == 1
        assert snapshot.live_options == 1
        assert snapshot.fx_latest == (("EURPLN=X", TARGET), ("USDPLN=X", None))
    assert snapshots[0] == snapshots[1]
    printed = format_summary(snapshots[0], source="Snowflake — DAEDALUS.MARKET_DATA")
    assert "FW20H2720: last=2026-11-26" in printed
    assert "MISSING/INVALID" in printed
    assert "Snowflake — DAEDALUS.MARKET_DATA" in printed


def test_as_of_excludes_later_prices() -> None:
    conn = BackendDB(backend="duckdb")
    conn.db.execute("PRAGMA query_only=OFF")
    conn.db.execute("INSERT INTO INDEX_PRICES VALUES (?,?,?)", ("WIG20", "2026-12-01", 4400))
    conn.db.execute(
        "INSERT INTO DERIVATIVE_PRICES VALUES (?,?,?)", ("FW20H2720", "2026-12-01", 4400)
    )
    snapshot = collect(connection=conn, backend="duckdb", target=TARGET)
    assert snapshot.wig20_index_last == TARGET
    assert snapshot.futures[1].last == date(2026, 11, 26)


def test_missing_table_is_explicit_not_silent_zero() -> None:
    conn = BackendDB(backend="duckdb")
    conn.db.execute("PRAGMA query_only=OFF")
    conn.db.execute("DROP TABLE RATE_OBSERVATIONS")
    snapshot = collect(connection=conn, backend="duckdb", target=TARGET)
    assert snapshot.domains[-1].available is False
    assert "Rates" in format_summary(snapshot, source="DuckDB — test")
    assert "TABLE MISSING" in format_summary(snapshot, source="DuckDB — test")


def test_duckdb_path_uses_existing_factory_precedence(tmp_path: Path) -> None:
    assert (
        resolve_duckdb_path(project_root=tmp_path, configured_dir="one", yaml_dir="two")
        == tmp_path / "two" / "ikaros.duckdb"
    )
    assert (
        resolve_duckdb_path(project_root=tmp_path, configured_dir="one", yaml_dir=None)
        == tmp_path / "one" / "ikaros.duckdb"
    )


def test_connection_stays_read_only_and_respects_duckdb_selection(
    monkeypatch, tmp_path: Path
) -> None:
    market_dir = tmp_path / "market_data"
    market_dir.mkdir()
    db_path = market_dir / "ikaros.duckdb"
    db_path.write_bytes(b"not a real database; this is a connector stub")
    calls = []

    @contextmanager
    def connect(filename, *, read_only=False):
        calls.append((filename, read_only))
        yield object()

    monkeypatch.setitem(sys.modules, "duckdb", SimpleNamespace(connect=connect))
    monkeypatch.setenv("IKAROS_MARKET_DATA_DIR", str(market_dir))
    with open_selected_backend(
        config={"database": {"driver": "duckdb", "duckdb": {}}}, project_root=tmp_path
    ) as (conn, kind, label):
        assert kind == "duckdb"
        assert "DuckDB" in label
    assert calls == [(str(db_path), True)]


def test_snowflake_connect_uses_selected_schema_without_ddl(monkeypatch, tmp_path: Path) -> None:
    captured = {}

    @contextmanager
    def connect(**kwargs):
        captured.update(kwargs)
        yield object()

    connector = ModuleType("snowflake.connector")
    connector.connect = connect
    snowflake = ModuleType("snowflake")
    snowflake.__path__ = []
    snowflake.connector = connector
    auth = ModuleType("database.authenticated_snowflake")
    auth.connection_arguments = lambda **cfg: {
        "database": cfg["database"],
        "account": "fake",
        "user": "fake",
        "warehouse": "WH",
    }
    monkeypatch.setitem(sys.modules, "snowflake", snowflake)
    monkeypatch.setitem(sys.modules, "snowflake.connector", connector)
    monkeypatch.setitem(sys.modules, "database.authenticated_snowflake", auth)
    config = {
        "database": {
            "driver": "snowflake",
            "snowflake": {"database": "DAEDALUS", "schema": "MARKET_DATA", "warehouse": "WH"},
        }
    }
    with open_selected_backend(config=config, project_root=tmp_path) as (conn, backend, source):
        assert backend == "snowflake"
        assert source == "Snowflake — DAEDALUS.MARKET_DATA"
    assert captured["schema"] == "MARKET_DATA"
    assert captured["database"] == "DAEDALUS"


def test_cli_uses_only_configured_backend(monkeypatch, capsys) -> None:
    cfg = ModuleType("config.config")
    cfg.load_config = lambda _file: {"database": {"driver": "snowflake", "snowflake": {}}}
    parent = ModuleType("config")
    parent.__path__ = []
    parent.config = cfg
    update = ModuleType("ikaros_app.update")
    update.yesterday_warsaw = lambda: TARGET
    ingest = ModuleType("run.ingest_gpw_prices")
    ingest.last_gpw_sessions = lambda through, n: (TARGET,)
    monkeypatch.setitem(sys.modules, "config", parent)
    monkeypatch.setitem(sys.modules, "config.config", cfg)
    monkeypatch.setitem(sys.modules, "ikaros_app.update", update)
    monkeypatch.setitem(sys.modules, "run.ingest_gpw_prices", ingest)
    import database.market_summary as mod

    recorded = []

    @contextmanager
    def dummy_open(*, config, project_root):
        recorded.append(config["database"]["driver"])
        yield object(), "snowflake", "Snowflake — test"

    monkeypatch.setattr(mod, "open_selected_backend", dummy_open)
    monkeypatch.setattr(mod, "collect", lambda **kw: SimpleNamespace(target=TARGET))
    monkeypatch.setattr(mod, "format_summary", lambda summary, *, source: f"SUMMARY {source}")
    assert main(argv=["--through", TARGET.isoformat()]) == 0
    assert recorded == ["snowflake"]
    assert "SUMMARY Snowflake — test" in capsys.readouterr().out
