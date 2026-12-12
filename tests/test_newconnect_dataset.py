"""Offline regression coverage for the NC venue and shared candidate pipeline."""

from __future__ import annotations

import csv
import sqlite3
from collections import Counter
from datetime import date
from pathlib import Path

import pytest

from database.local_backfill_catalog import (
    BACKFILL_DATASETS,
    EQUITY_VENUES,
    RegisteredInstrument,
    registered_instruments,
)
from database.local_bootstrap import SUFFIX, VENUE_CURRENCY, VENUE_FILES
from database.candidate_catalog import active_foreign_mappings

ROOT = Path(__file__).resolve().parents[1]


def test_official_market_snapshot_is_complete_and_separate() -> None:
    with (ROOT / "data/gpw_stocks.nc.csv").open(encoding="utf-8", newline="") as stream:
        stocks = list(csv.DictReader(stream))
    assert len(stocks) == 329
    assert Counter(row["segment"] for row in stocks) == {"FOCUS": 44, "BASE": 205, "ALERT": 80}
    assert len({row["ticker"] for row in stocks}) == len(stocks)
    assert all(row["ticker"] and row["name"] for row in stocks)
    assert {row["ticker"] for row in stocks} >= {"GMV", "AOL", "SFD", "DPG", "ZRX"}


def test_nc_uses_existing_security_reference_and_backfill_universe() -> None:
    assert "NC" in EQUITY_VENUES
    assert "NC" in BACKFILL_DATASETS
    assert VENUE_FILES["NC"] == "gpw_stocks.nc.csv"
    assert VENUE_CURRENCY["NC"] == "PLN"
    assert SUFFIX["NC"] == ".WA"


def demo_database() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE "SECURITIES" (
            "ASSET_ID" INTEGER, "SYMBOL" TEXT, "VENUE" TEXT,
            "INSTRUMENT_CLASS" TEXT, "IS_ACTIVE" BOOLEAN
        );
        CREATE TABLE "PROVIDERS" (
            "PROVIDER_ID" INTEGER, "PROVIDER_CODE" TEXT,
            "PRIORITY" INTEGER, "IS_ACTIVE" BOOLEAN
        );
        CREATE TABLE "PROVIDER_SYMBOLS" (
            "PROVIDER_SYMBOL_ID" INTEGER, "ASSET_ID" INTEGER,
            "PROVIDER_ID" INTEGER, "PROVIDER_SYMBOL" TEXT,
            "VALID_FROM" DATE, "VALID_TO" DATE,
            "IS_ACTIVE" BOOLEAN
        );
        INSERT INTO "SECURITIES" VALUES
            (1, 'GMV.WA', 'NC', 'stock', TRUE),
            (2, 'PZU.WA', 'GPW', 'stock', TRUE);
        INSERT INTO "PROVIDERS" VALUES
            (11,'YFINANCE',10,TRUE),
            (12,'STOOQ',20,TRUE),
            (13,'BIZNESRADAR',30,TRUE);
        INSERT INTO "PROVIDER_SYMBOLS" VALUES
            (101,1,11,'GMV.WA','1900-01-01',NULL,TRUE),
            (102,1,12,'gmv','2026-01-01',NULL,TRUE),
            (103,1,13,'GMV','2026-01-01',NULL,TRUE),
            (104,2,11,'PZU.WA','1900-01-01',NULL,TRUE);
    """)
    return db


def test_nc_resolves_existing_three_provider_adapters_by_venue() -> None:
    with demo_database() as db:
        mappings = active_foreign_mappings(db, venue="NC", symbols=["GMV.WA"])
        assert len(mappings) == 3
        assert {m.provider_code for m in mappings} == {"YFINANCE", "STOOQ", "BIZNESRADAR"}
        assert {m.asset_id for m in mappings} == {1}
        assert {m.canonical_symbol for m in mappings} == {"GMV.WA"}
        assert registered_instruments(connection=db, dataset="NC") == [
            RegisteredInstrument("GMV.WA", date(1900, 1, 1))
        ]
        assert len(registered_instruments(connection=db, dataset="GPW")) == 1


def test_nc_does_not_absorb_gpws_symbols() -> None:
    with demo_database() as db:
        assert active_foreign_mappings(db, venue="NC", symbols=["GMV.WA"])
        with pytest.raises(ValueError, match="Missing active provider mappings"):
            active_foreign_mappings(db, venue="NC", symbols=["PZU.WA"])
        assert {m.canonical_symbol for m in active_foreign_mappings(db, venue="US")} == set()


def test_nc_overlapping_single_provider_aliases_are_rejected() -> None:
    with demo_database() as db:
        db.execute("""INSERT INTO "PROVIDER_SYMBOLS" VALUES
                     (105,1,12,'g.m.v','2026-02-01',NULL,TRUE)""")
        with pytest.raises(ValueError, match="Overlapping NewConnect mappings"):
            active_foreign_mappings(db, venue="NC")


def test_existing_staging_and_promotion_cli_accept_nc() -> None:
    from run.stage_candidates import DATASETS
    from database.candidate_promotion import promote_dataset
    from unittest.mock import patch

    assert "NC" in DATASETS
    with patch("database.candidate_promotion.promote_equities") as delegate:
        promote_dataset(
            object(), dataset="NC", backend="duckdb", start=date(2026, 11, 1), end=date(2026, 11, 5)
        )
        delegate.assert_called_once()


def test_nc_uses_existing_candle_adapters_and_stages_only_candidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from decimal import Decimal
    from types import SimpleNamespace
    from ingestion import candidate_stage_job as job
    from ingestion.gpw_provider_feeds import RawCandle

    received: list[tuple[str, str]] = []

    def feed(code: str):
        def history(symbol: str, start: date, end: date):
            received.append((code, symbol))
            return [
                RawCandle(
                    date(2026, 11, 3), Decimal("10"), Decimal("11"), Decimal("9"), Decimal("10"), 42
                )
            ]

        return SimpleNamespace(history=history)

    monkeypatch.setattr(
        job,
        "equity_feeds",
        lambda: {code: feed(code) for code in ("YFINANCE", "STOOQ", "BIZNESRADAR")},
    )
    monkeypatch.setattr(
        job,
        "equity_candidate",
        lambda mapping, candle, positive_volume: (mapping.provider_code, candle.day),
    )
    stored: list[tuple[str, date]] = []

    def stage(_conn, candidates, *, backend: str):
        assert backend == "duckdb"
        stored.extend(candidates)
        return len(candidates)

    monkeypatch.setattr(job, "store_equity_candidates", stage)
    with demo_database() as db:
        report = job.run_stage(
            db,
            dataset="NC",
            symbols=["GMV.WA"],
            start=date(2026, 11, 2),
            end=date(2026, 11, 4),
            backend="duckdb",
            write=True,
        )
    assert report.instruments == 1
    assert report.observations == report.newly_stored == 3
    assert not report.errors
    assert len(stored) == 3
    assert set(received) == {("YFINANCE", "GMV.WA"), ("STOOQ", "gmv"), ("BIZNESRADAR", "GMV")}


def test_nc_backfill_uses_existing_batch_planner() -> None:
    from run.backfill_local import BackfillJob, build_jobs

    start, end = date(2026, 11, 2), date(2026, 11, 3)
    jobs = build_jobs(
        inventories={"NC": [RegisteredInstrument("GMV.WA", start)]},
        datasets=("NC",),
        start=start,
        end=end,
        batch_size=30,
        window_days=60,
    )
    assert jobs == [BackfillJob("NC", start, end, ("GMV.WA",))]


@pytest.fixture
def sqlite_bootstrap(monkeypatch: pytest.MonkeyPatch) -> None:
    # DuckDB cursors support context managers; sqlite3 cursors do not.
    # This fixture adapts only that cursor lifecycle for offline SQL testing.
    import database.local_bootstrap as bootstrap

    monkeypatch.setattr(
        bootstrap,
        "_rows",
        lambda conn, query, params=(): list(conn.execute(query, params).fetchall()),
    )
    monkeypatch.setattr(
        bootstrap, "_insert", lambda conn, query, params: conn.execute(query, params)
    )


def test_local_bootstrap_registers_all_nc_equities_idempotently(sqlite_bootstrap: None) -> None:
    from database.local_bootstrap import _add_securities

    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE "SECURITIES" (
                "ASSET_ID" INTEGER, "INSTRUMENT_CLASS" TEXT,
                "MARKET_TYPE" TEXT, "NAME" TEXT, "SYMBOL" TEXT,
                "CURRENCY" TEXT, "CALENDAR_ID" INTEGER, "VENUE" TEXT,
                "IS_ACTIVE" BOOLEAN, "ISIN" TEXT
            );
            INSERT INTO "SECURITIES" VALUES
                (1,'stock','continuous','Main market','PZU.WA','PLN',0,'GPW',TRUE,NULL);
        """)
        path = ROOT / "data/gpw_stocks.nc.csv"
        assert _add_securities(db, path=path, venue="NC") == 329
        assert _add_securities(db, path=path, venue="NC") == 0
        assert (
            db.execute("""SELECT COUNT(*) FROM "SECURITIES"
                             WHERE "VENUE"='NC' """).fetchone()[0]
            == 329
        )
        assert (
            db.execute("""SELECT "VENUE" FROM "SECURITIES"
                             WHERE "SYMBOL"='PZU.WA' """).fetchone()[0]
            == "GPW"
        )


def test_local_bootstrap_refuses_ticker_collision_between_venues(sqlite_bootstrap: None) -> None:
    from database.local_bootstrap import _add_securities

    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE "SECURITIES" (
                "ASSET_ID" INTEGER, "INSTRUMENT_CLASS" TEXT,
                "MARKET_TYPE" TEXT, "NAME" TEXT, "SYMBOL" TEXT,
                "CURRENCY" TEXT, "CALENDAR_ID" INTEGER, "VENUE" TEXT,
                "IS_ACTIVE" BOOLEAN, "ISIN" TEXT
            );
            INSERT INTO "SECURITIES" VALUES
                (1,'stock','continuous','Conflicting company','GMV.WA','PLN',0,'GPW',TRUE,NULL);
        """)
        with pytest.raises(ValueError, match="reference mismatch"):
            _add_securities(db, path=ROOT / "data/gpw_stocks.nc.csv", venue="NC")
