"""Offline GPW Main Market universe registration and one-year readiness checks."""

from __future__ import annotations

import csv
from datetime import date, timedelta
import sqlite3

import pytest

from ingestion.gpw_universe import (
    GPW_URL,
    parse_gpw_universe,
    resolved_universe,
    prepare_gpw_snapshot,
)
from database.local_bootstrap import _add_securities
from run.prepare_daedalus import market_checks


SAMPLES = (
    ("PL11BTS00015", "11 bit studios", "11B"),
    ("PLKGHM000017", "KGHM Polska Miedź", "KGHM"),
    ("PLPKO0000016", "PKO Bank Polski", "PKOBP"),
)


def html(*items):
    return "\n".join(
        f'<a href="spolka?isin={isin}"><strong class="name">{name}'
        f'<span class="grey">({ticker})</span></strong></a>'
        for isin, name, ticker in items
    )


def test_parse_official_listing():
    stocks = parse_gpw_universe(html(*SAMPLES))
    assert len(stocks) == 3
    assert {s["isin"] for s in stocks} == {x[0] for x in SAMPLES}
    assert next(s for s in stocks if s["ticker"] == "PKOBP")["name"] == "PKO Bank Polski"


def test_reject_ambiguous_exchange_identity():
    with pytest.raises(ValueError, match="conflicting ISINs"):
        parse_gpw_universe(html(SAMPLES[0], ("PLKGHM000017", "Wrong", "11B")))


def test_reject_invalid_isin():
    with pytest.raises(ValueError, match="Invalid ISIN"):
        parse_gpw_universe(html(("PL11BTS00016", "Invalid", "11B")))


def test_empty_or_changed_markup_fails():
    with pytest.raises(ValueError, match="no recognizable"):
        parse_gpw_universe("<p>Some unrelated page</p>")


def test_reviewed_wig20_symbols_not_guessed(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    (data / "wig20_gpw_official_sept2026.csv").write_text(
        "ticker,security_symbol\nPKOBP,PKO.WA\nKGHM,KGH.WA\n", encoding="utf-8"
    )
    result = resolved_universe(
        parse_gpw_universe(html(*SAMPLES)), project_root=tmp_path, as_of=date(2026, 12, 7)
    )
    assert {x["symbol"] for x in result} == {"11B.WA", "KGH.WA", "PKO.WA"}
    assert all(x["source_url"] == GPW_URL for x in result)


class Response:
    def __init__(self, content: str, bad: bool = False):
        self.content = content.encode("utf-8")
        self.bad = bad

    def raise_for_status(self):
        if self.bad:
            raise ValueError("bad status")


class Session:
    def __init__(self, content: str, exception: Exception | None = None):
        self.content = content
        self.exception = exception
        self.calls = 0

    def get(self, url, **kwargs):
        self.calls += 1
        if self.exception:
            raise self.exception
        assert url == GPW_URL
        return Response(self.content)


def test_snapshot_writes_isins_and_is_idempotent(tmp_path):
    session = Session(html(*SAMPLES))
    output, count, cached = prepare_gpw_snapshot(
        project_root=tmp_path, session=session, min_count=3
    )
    assert count == 3 and not cached and output.is_file()
    with output.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["isin"] in {x[0] for x in SAMPLES}
    assert len(rows) == 3


def test_snapshot_refuses_partial_page_without_cache(tmp_path):
    with pytest.raises(RuntimeError, match="Main Market universe was not modified"):
        prepare_gpw_snapshot(project_root=tmp_path, session=Session(html(*SAMPLES)), min_count=5)


def test_snapshot_reuses_recent_cache_on_source_failure(tmp_path):
    from requests import ConnectionError

    path, count, _ = prepare_gpw_snapshot(
        project_root=tmp_path, session=Session(html(*SAMPLES)), min_count=3
    )
    again, count2, cached = prepare_gpw_snapshot(
        project_root=tmp_path,
        session=Session("", exception=ConnectionError("offline")),
        min_count=3,
    )
    assert again == path and count2 == count and cached


def test_snapshot_rejects_stale_cache(tmp_path):
    from requests import ConnectionError

    path, _, _ = prepare_gpw_snapshot(
        project_root=tmp_path, session=Session(html(*SAMPLES)), min_count=3
    )
    contents = path.read_text(encoding="utf-8")
    path.write_text(contents.replace(date.today().isoformat(), "2026-01-01"), encoding="utf-8")
    with pytest.raises(RuntimeError, match="No recent verified snapshot"):
        prepare_gpw_snapshot(
            project_root=tmp_path,
            session=Session("", exception=ConnectionError("offline")),
            min_count=3,
        )


def make_db():
    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE "SECURITIES" (
        "ASSET_ID" BIGINT PRIMARY KEY, "INSTRUMENT_CLASS" VARCHAR,
        "MARKET_TYPE" VARCHAR, "NAME" VARCHAR, "SYMBOL" VARCHAR,
        "CURRENCY" VARCHAR, "CALENDAR_ID" INT, "VENUE" VARCHAR,
        "ISIN" VARCHAR, "IS_ACTIVE" BOOLEAN)""")

    class Cursor:
        def __init__(self):
            self.cursor = conn.cursor()

        def __enter__(self):
            return self

        def __exit__(self, _typ, _val, _tb):
            self.cursor.close()

        def execute(self, *args):
            return self.cursor.execute(*args)

        def fetchall(self):
            return self.cursor.fetchall()

    class Ducklike:
        def cursor(self):
            return Cursor()

        def execute(self, sql, params=()):
            # SQLite's CAST(text AS DATE) is not DuckDB DATE semantics.
            # Emulate only the DATE comparison in this in-memory test double.
            sql = sql.replace('CAST(p."DATE" AS DATE)', 'substr(p."DATE",1,10)')
            params = tuple(x.isoformat() if isinstance(x, date) else x for x in params)
            return conn.execute(sql, params)

    return Ducklike()


def write_universe(path, records):
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=("symbol", "name", "isin"), extrasaction="ignore"
        )
        writer.writeheader()
        writer.writerows(records)


def test_db_insert_and_repeat_import(tmp_path):
    conn = make_db()
    path = tmp_path / "gpw.csv"
    records = resolved_universe(
        parse_gpw_universe(html(*SAMPLES)), project_root=tmp_path, as_of=date.today()
    )
    write_universe(path, records)
    assert _add_securities(conn, path=path, venue="GPW") == 3
    assert _add_securities(conn, path=path, venue="GPW") == 0
    assert conn.execute('SELECT COUNT(*),COUNT("ISIN") FROM "SECURITIES"').fetchone() == (3, 3)


def test_db_enrich_old_security_without_changing_asset_id(tmp_path):
    conn = make_db()
    conn.execute(
        'INSERT INTO "SECURITIES" ("ASSET_ID","SYMBOL","VENUE","CURRENCY") VALUES (?,?,?,?)',
        (48, "11B.WA", "GPW", "PLN"),
    )
    path = tmp_path / "gpw.csv"
    write_universe(path, [{"symbol": "11B.WA", "name": "11 bit studios", "isin": "PL11BTS00015"}])
    assert _add_securities(conn, path=path, venue="GPW") == 0
    assert conn.execute('SELECT "ASSET_ID", "ISIN" FROM "SECURITIES"').fetchone() == (
        48,
        "PL11BTS00015",
    )


def test_db_reuse_existing_symbol_by_isin(tmp_path):
    conn = make_db()
    conn.execute(
        'INSERT INTO "SECURITIES" ("ASSET_ID","SYMBOL","VENUE","CURRENCY","ISIN") VALUES (?,?,?,?,?)',
        (17, "PKO.WA", "GPW", "PLN", "PLPKO0000016"),
    )
    path = tmp_path / "gpw.csv"
    write_universe(path, [{"symbol": "PKOBP.WA", "name": "PKO Bank", "isin": "PLPKO0000016"}])
    assert _add_securities(conn, path=path, venue="GPW") == 0
    assert conn.execute('SELECT "SYMBOL" FROM "SECURITIES"').fetchall() == [("PKO.WA",)]


def test_db_reject_existing_isin_conflict(tmp_path):
    conn = make_db()
    conn.execute(
        'INSERT INTO "SECURITIES" ("ASSET_ID","SYMBOL","VENUE","CURRENCY","ISIN") VALUES (?,?,?,?,?)',
        (17, "11B.WA", "GPW", "PLN", "PLKGHM000017"),
    )
    path = tmp_path / "gpw.csv"
    write_universe(path, [{"symbol": "11B.WA", "name": "11 bit studios", "isin": "PL11BTS00015"}])
    with pytest.raises(ValueError, match="Conflicting existing ISIN"):
        _add_securities(conn, path=path, venue="GPW")


def test_db_preserves_other_venues(tmp_path):
    conn = make_db()
    conn.execute(
        'INSERT INTO "SECURITIES" ("ASSET_ID","SYMBOL","VENUE","CURRENCY") VALUES (?,?,?,?)',
        (17, "NC01.WA", "NC", "PLN"),
    )
    path = tmp_path / "gpw.csv"
    write_universe(path, [{"symbol": "11B.WA", "name": "11 bit studios", "isin": "PL11BTS00015"}])
    assert _add_securities(conn, path=path, venue="GPW") == 1
    assert conn.execute('SELECT "VENUE" FROM "SECURITIES" WHERE "ASSET_ID"=17').fetchone() == (
        "NC",
    )


def test_recent_year_check_rejects_old_only_history(monkeypatch):
    import database.daedalus_readiness as dr

    target = date(2026, 12, 4)
    recent = tuple(target - timedelta(days=i) for i in range(19, -1, -1))
    older = {date(2023, 1, 1) + timedelta(days=i) for i in range(260)}
    monkeypatch.setattr(dr, "price_dates", lambda **kwargs: older)
    issues = market_checks(
        connection=None, selected={"GPW": ("OLD.WA",)}, target=target, recent=recent
    )
    assert any("stale" in v for v in issues)


def test_recent_year_check_accepts_complete_history(monkeypatch):
    import database.daedalus_readiness as dr

    target = date(2026, 12, 4)
    recent = tuple(target - timedelta(days=i) for i in range(19, -1, -1))
    # 260 sessions spread across 365 calendar days including the endpoints.
    coverage = {target - timedelta(days=round(i * 365 / 259)) for i in range(260)}
    monkeypatch.setattr(dr, "price_dates", lambda **kwargs: coverage)
    import database.gpw_coverage as gc

    monkeypatch.setattr(gc, "complete_ohlcv_count", lambda **kwargs: 260)
    assert not market_checks(
        connection=None, selected={"GPW": ("FULL.WA",)}, target=target, recent=recent
    )


def test_year_check_detects_incomplete_ohlcv(monkeypatch):
    import database.daedalus_readiness as dr
    import database.gpw_coverage as gc

    target = date(2026, 12, 4)
    recent = tuple(target - timedelta(days=i) for i in range(19, -1, -1))
    coverage = {target - timedelta(days=round(i * 365 / 259)) for i in range(260)}
    monkeypatch.setattr(dr, "price_dates", lambda **kwargs: coverage)
    monkeypatch.setattr(gc, "complete_ohlcv_count", lambda **kwargs: 150)
    issues = market_checks(
        connection=None, selected={"GPW": ("HALF.WA",)}, target=target, recent=recent
    )
    assert any("complete OHLCV bars" in issue for issue in issues)


def test_coverage_counts_bars_with_null_volume():
    from database.gpw_coverage import complete_ohlcv_count

    conn = make_db()
    # sqlite wrapper supports parameterized queries, real DuckDB uses the same SQL.
    conn.execute(
        'CREATE TABLE "PRICES" ("ASSET_ID" INT, "DATE" DATE, "OPEN" DECIMAL, '
        '"HIGH" DECIMAL, "LOW" DECIMAL, "CLOSE" DECIMAL, "VOLUME" DECIMAL)'
    )
    conn.execute(
        'INSERT INTO "SECURITIES" ("ASSET_ID","SYMBOL","VENUE","CURRENCY") VALUES (?,?,?,?)',
        (1, "11B.WA", "GPW", "PLN"),
    )
    conn.execute(
        'INSERT INTO "PRICES" VALUES (1,?,?,?,?,?,?)', ("2026-12-01", 10, 11, 9, 10.5, 800)
    )
    conn.execute(
        'INSERT INTO "PRICES" VALUES (1,?,?,?,?,?,?)', ("2026-12-02", 10, 11, 9, 10.5, None)
    )
    assert (
        complete_ohlcv_count(
            connection=conn, symbol="11B.WA", start=date(2026, 12, 1), end=date(2026, 12, 3)
        )
        == 1
    )


def test_coverage_csv_exposes_unready_securities(tmp_path, monkeypatch):
    import ikaros_app.gpw_coverage as report

    target = date(2026, 12, 4)
    year_start = target - timedelta(days=365)
    records = [
        (1, "FULL.WA", "PL11BTS00015", year_start, target, 251, 250),
        (2, "NEW.WA", "PLPKO0000016", target - timedelta(days=50), target, 31, 31),
    ]
    monkeypatch.setattr(report, "gpw_coverage_rows", lambda **kwargs: records)
    output, ready, total = report.write_gpw_coverage(
        connection=None,
        project_root=tmp_path,
        target=target,
        recent_session=target - timedelta(days=4),
    )
    assert (ready, total) == (1, 2)
    with output.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert [r["status"] for r in rows] == ["READY", "INCOMPLETE"]


def test_bootstrap_uses_generated_gpw_csv_without_a_manual_manifest(tmp_path, monkeypatch):
    import database.local_bootstrap as lb

    generated = tmp_path / "output" / "reference" / "gpw_main_market_universe.csv"
    generated.parent.mkdir(parents=True)
    generated.write_text("symbol,name,isin\n11B.WA,11 bit studios,PL11BTS00015\n", encoding="utf-8")
    seen = []
    monkeypatch.setattr(lb, "_add_currency_reference", lambda *a, **k: (0, 0))
    monkeypatch.setattr(
        lb, "_add_securities", lambda conn, *, path, venue: seen.append((venue, path)) or 1
    )
    monkeypatch.setattr(lb, "_add_providers", lambda conn: {"YFINANCE": 1})
    monkeypatch.setattr(lb, "_add_gpw_yahoo_mappings", lambda *a, **k: 1)
    monkeypatch.setattr(lb, "register_foreign_yahoo_mappings", lambda *a, **k: 0)
    monkeypatch.setattr(lb, "_add_contracts", lambda *a, **k: 0)
    monkeypatch.setattr(lb, "_add_rate_series", lambda *a, **k: 0)
    monkeypatch.setattr(lb, "seed_mappings", lambda *a, **k: {})
    report = lb.bootstrap(object(), project_root=tmp_path, write=True, gpw_universe_csv=generated)
    assert ("GPW", generated) in seen
    assert report.securities == 1
    assert not any("(GPW)" in path for path in report.missing_files)


def test_missing_gpw_manifest_remains_optional_for_other_scenarios(tmp_path, monkeypatch):
    import database.local_bootstrap as lb

    report = lb.bootstrap(object(), project_root=tmp_path, write=False)
    assert any("gpw_stocks.csv (GPW)" in path for path in report.missing_files)
