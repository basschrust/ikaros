"""BOŚ registry and candidate staging tests with isolated in-memory SQLite."""

from __future__ import annotations

import sqlite3
from datetime import date
from decimal import Decimal

import pytest

from database.bossa_eod import register_futures


@pytest.fixture
def connection() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:", isolation_level=None)
    db.executescript("""
        CREATE TABLE "DERIVATIVE_CONTRACTS" ("CONTRACT_ID" TEXT,
            "INSTRUMENT_TYPE" TEXT, "VENUE" TEXT);
        CREATE TABLE "PROVIDERS" ("PROVIDER_ID" INTEGER PRIMARY KEY,
            "PROVIDER_CODE" TEXT, "NAME" TEXT, "PRIORITY" INTEGER, "IS_ACTIVE" BOOLEAN);
        CREATE TABLE "DERIVATIVE_PROVIDER_SYMBOLS" (
            "PROVIDER_SYMBOL_ID" INTEGER PRIMARY KEY, "CONTRACT_ID" TEXT,
            "PROVIDER_ID" INTEGER, "PROVIDER_SYMBOL" TEXT,
            "VALID_FROM" DATE, "VALID_TO" DATE, "IS_ACTIVE" BOOLEAN);
        CREATE TABLE "DERIVATIVE_PRICE_CANDIDATES" (
            "CANDIDATE_ID" INTEGER PRIMARY KEY, "CONTENT_HASH" TEXT UNIQUE,
            "CONTRACT_ID" TEXT, "PROVIDER_ID" INTEGER,
            "PROVIDER_SYMBOL_ID" INTEGER, "DATE" TEXT,
            "OPEN" DECIMAL, "HIGH" DECIMAL, "LOW" DECIMAL, "CLOSE" DECIMAL,
            "VOLUME" INTEGER, "SETTLEMENT" DECIMAL, "OPEN_INTEREST" INTEGER,
            "VALIDATION_STATUS" TEXT, "VALIDATION_REASON" TEXT);
        CREATE TABLE "DERIVATIVE_PRICES" (
            "CONTRACT_ID" TEXT, "DATE" DATE, "OPEN" DECIMAL,
            "HIGH" DECIMAL, "LOW" DECIMAL, "CLOSE" DECIMAL,
            "VOLUME" INTEGER, "SOURCE" TEXT);
        INSERT INTO "DERIVATIVE_CONTRACTS" VALUES
            ('FW20Z2620','FUTURE','GPW'), ('FW20H2720','FUTURE','GPW'),
            ('OW20X264000','OPTION','GPW'), ('FBADX27','FUTURE',NULL);
        INSERT INTO "PROVIDERS" VALUES (1,'BIZNESRADAR','BiznesRadar',30,1);
    """)
    counters = {"DERIVATIVE_PROVIDER_SYMBOLS_ID_SEQ": 10, "DERIVATIVE_PRICE_CANDIDATES_ID_SEQ": 50}

    def nextval(key: str) -> int:
        counters[key] += 1
        return counters[key]

    db.create_function("nextval", 1, nextval)
    try:
        yield db
    finally:
        db.close()


def test_registration_dry_run_and_idempotent(connection: sqlite3.Connection) -> None:
    symbols = ["FW20Z2620", "FW20H2720"]
    assert register_futures(connection, symbols=symbols, backend="duckdb", write=False) == (1, 2)
    assert connection.execute('SELECT COUNT(*) FROM "PROVIDERS"').fetchone()[0] == 1
    assert register_futures(connection, symbols=symbols, backend="duckdb", write=True) == (1, 2)
    assert register_futures(connection, symbols=symbols, backend="duckdb", write=True) == (0, 0)
    assert (
        connection.execute('SELECT COUNT(*) FROM "DERIVATIVE_PROVIDER_SYMBOLS"').fetchone()[0] == 2
    )
    assert connection.execute(
        'SELECT "IS_ACTIVE" FROM "PROVIDERS" WHERE "PROVIDER_CODE"=\'BOSSA\''
    ).fetchone()[0]


@pytest.mark.parametrize("symbol", ["OW20X264000", "FBADX27", "UNKNOWN"])
def test_never_register_unverified_or_nonfuture(
    connection: sqlite3.Connection, symbol: str
) -> None:
    with pytest.raises(ValueError, match="BOŚ"):
        register_futures(connection, symbols=[symbol], backend="duckdb", write=True)
    assert connection.execute('SELECT COUNT(*) FROM "PROVIDERS"').fetchone()[0] == 1


def test_mapping_rejects_conflict(connection: sqlite3.Connection) -> None:
    register_futures(connection, symbols=["FW20Z2620"], backend="duckdb", write=True)
    connection.execute('UPDATE "DERIVATIVE_PROVIDER_SYMBOLS" SET "PROVIDER_SYMBOL"=\'WRONG\'')
    with pytest.raises(ValueError, match="Conflicting BOŚ provider mapping"):
        register_futures(connection, symbols=["FW20Z2620"], backend="duckdb", write=True)


def test_bossa_quotes_are_candidates_not_authoritative(connection: sqlite3.Connection) -> None:
    pytest.importorskip("database.candidate_stage_queries")
    pytest.importorskip("ingestion.gpw_provider_feeds")
    from database.candidate_stage_queries import store_market_candidate
    from database.market_quote_pipeline import load_mappings, make_candidate
    from ingestion.market_quote_feeds import MarketCandle

    register_futures(connection, symbols=["FW20Z2620"], backend="duckdb", write=True)
    mappings = load_mappings(connection, "DERIVATIVE", symbols=["FW20Z2620"], backend="duckdb")
    bossa = [m for m in mappings["FW20Z2620"] if m.provider_code == "BOSSA"]
    assert len(bossa) == 1
    quote = MarketCandle(
        date(2026, 11, 27),
        Decimal("100"),
        Decimal("103"),
        Decimal("99"),
        Decimal("102"),
        50,
    )
    candidate = make_candidate("DERIVATIVE", bossa[0], quote)
    assert candidate.validation_status == "VALID"
    assert store_market_candidate(
        connection, kind="DERIVATIVE", candidate=candidate, backend="duckdb"
    )
    assert not store_market_candidate(
        connection, kind="DERIVATIVE", candidate=candidate, backend="duckdb"
    )
    assert (
        connection.execute('SELECT COUNT(*) FROM "DERIVATIVE_PRICE_CANDIDATES"').fetchone()[0] == 1
    )
    assert connection.execute('SELECT COUNT(*) FROM "DERIVATIVE_PRICES"').fetchone()[0] == 0
