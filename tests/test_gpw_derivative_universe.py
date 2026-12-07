"""Offline GPW derivative-universe contract tests. No network or DuckDB needed."""

from datetime import date
import sqlite3
from pathlib import Path
import pytest

from ingestion.gpw_derivative_universe import (
    ListedContract,
    _candidate_months,
    _repair_pdf_ocr,
    parse_bulletin_pages,
    valid_isin,
)
from database.gpw_derivative_registry import register_contracts, resolve_underlying


def _with_checkdigit(prefix: str) -> str:
    assert len(prefix) == 11
    return next(prefix + str(d) for d in range(10) if valid_isin(prefix + str(d)))


def _rows() -> list[str]:
    futures = [
        f"{n + 1} {_with_checkdigit('PL0GF' + f'{n:06d}')} FABCZ{n:02d} 2026-12-18 0 0 0 0"
        for n in range(45)
    ]
    options = [
        f"{n + 46} {_with_checkdigit('PL0GO' + f'{n:06d}')} OW20L26{3000 + n:04d} 2026-12-18 "
        f"{'K' if n % 2 else 'S'} 0 0 0 0"
        for n in range(55)
    ]
    return [
        "Kontrakty terminowe / Futures contracts\n" + "\n".join(futures),
        "Opcje indeksowe / Index option\n" + "\n".join(options),
    ]


def _item(code: str, kind="FUTURE", isin=None, expiry=date(2026, 12, 18), side=None, strike=None):
    return ListedContract(
        code,
        isin or _with_checkdigit("PL0GF000010"),
        kind,
        expiry,
        side,
        strike,
        "https://www.gpw.pl/pub/GPW/statystyki/statystyki_miesieczne/202610_GPW.pdf",
    )


def _db():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
    CREATE TABLE "SECURITIES" ("SYMBOL" TEXT, "VENUE" TEXT, "INSTRUMENT_CLASS" TEXT);
    INSERT INTO "SECURITIES" VALUES ('KGH.WA','GPW','stock');
    CREATE TABLE "DERIVATIVE_CONTRACTS" (
        "CONTRACT_ID" TEXT PRIMARY KEY,"SYMBOL" TEXT,"INSTRUMENT_TYPE" TEXT,
        "UNDERLYING_SYMBOL" TEXT,"EXPIRY_DATE" TEXT,"VENUE" TEXT,"ISIN" TEXT,
        "OPTION_SIDE" TEXT,"STRIKE" NUMERIC,"CURRENCY" TEXT,"SOURCE" TEXT);
    """)
    return conn


def test_real_gpw_futures_and_options_isin_ocr():
    assert _repair_pdf_ocr("PLOGF0034330") == "PL0GF0034330"
    assert _repair_pdf_ocr("PLOG00386252") == "PL0GO0386252"
    assert valid_isin("PL0GF0034330")
    assert valid_isin("PL0GO0386252")
    assert not valid_isin("PL0GO0386253")


def test_futures_options_bulletin_parsing():
    parsed = parse_bulletin_pages(_rows(), source_url="https://www.gpw.pl/test.pdf")
    assert len(parsed) == 100
    assert sum(x.kind == "FUTURE" for x in parsed) == 45
    assert sum(x.kind == "OPTION" for x in parsed) == 55
    opt = next(x for x in parsed if x.contract_id == "OW20L263001")
    assert opt.option_side == "CALL"
    assert opt.strike == 3001


def test_real_rows_futures_options():
    text = (
        "Kontrakty terminowe / Futures contracts\n"
        "1 PLOGF0034330 FW20Z2620 2026-12-18 43 864,88 0 0\n"
        "2 PLOGF0034942 FW20H2720 2027-03-19 749,52 0 0\n"
    )
    parsed = parse_bulletin_pages([text, *_rows()], source_url="https://www.gpw.pl/test.pdf")
    assert next(x for x in parsed if x.contract_id == "FW20Z2620").isin == "PL0GF0034330"


def test_reject_incomplete_pdf_extraction():
    with pytest.raises(ValueError, match="incomplete"):
        parse_bulletin_pages(
            ["Futures contracts\n1 PL0GF0034330 FW20Z2620 2026-12-18"],
            source_url="https://www.gpw.pl/test.pdf",
        )


def test_months_do_not_request_current_unfinished_bulletin():
    assert _candidate_months(date(2026, 12, 7))[:2] == ["202611", "202610"]
    assert _candidate_months(date(2027, 1, 1))[:2] == ["202612", "202611"]


def test_reference_registration_enriches_and_is_idempotent(tmp_path: Path):
    with _db() as conn:
        old = _item("FW20Z2620", isin="PL0GF0034330")
        conn.execute(
            'INSERT INTO "DERIVATIVE_CONTRACTS" ("CONTRACT_ID","INSTRUMENT_TYPE",'
            '"UNDERLYING_SYMBOL","EXPIRY_DATE","VENUE") VALUES (?,?,?,?,?)',
            ("FW20Z2620", "FUTURE", "WIG20", "2026-12-18", "GPW"),
        )
        new = _item("FKGHZ26", isin="PL0GF0034942")
        option = ListedContract(
            "OW20L263950",
            "PL0GO0386252",
            "OPTION",
            date(2026, 12, 18),
            "CALL",
            3950,
            "https://www.gpw.pl/pdf",
        )
        conn.commit()
        report = register_contracts(conn, [old, new, option], write=True, report_dir=tmp_path)
        assert report.added == 2
        assert report.enriched == 1
        assert report.unknown_underlyings == 0
        assert (
            conn.execute(
                'SELECT "ISIN" FROM "DERIVATIVE_CONTRACTS" WHERE "CONTRACT_ID"=?', ("FW20Z2620",)
            ).fetchone()[0]
            == "PL0GF0034330"
        )
        assert (
            conn.execute(
                'SELECT "UNDERLYING_SYMBOL" FROM "DERIVATIVE_CONTRACTS" WHERE "CONTRACT_ID"=?',
                ("FKGHZ26",),
            ).fetchone()[0]
            == "KGH.WA"
        )
        assert conn.execute(
            'SELECT "OPTION_SIDE","STRIKE" FROM "DERIVATIVE_CONTRACTS" WHERE "CONTRACT_ID"=?',
            ("OW20L263950",),
        ).fetchone() == ("CALL", 3950)
        assert register_contracts(conn, [old, new, option], write=True).added == 0
        assert (tmp_path / "gpw_derivative_registry_coverage.csv").is_file()


def test_preview_does_not_modify_database(tmp_path: Path):
    with _db() as conn:
        conn.execute('ALTER TABLE "DERIVATIVE_CONTRACTS" DROP COLUMN "ISIN"')
        report = register_contracts(conn, [_item("FW20Z2620")], write=False, report_dir=tmp_path)
        assert report.added == 1
        assert conn.execute('SELECT COUNT(*) FROM "DERIVATIVE_CONTRACTS"').fetchone()[0] == 0


def test_conflicting_registered_isin_prevents_write():
    with _db() as conn:
        conn.execute(
            'INSERT INTO "DERIVATIVE_CONTRACTS" ("CONTRACT_ID","INSTRUMENT_TYPE",'
            '"EXPIRY_DATE","VENUE","ISIN") VALUES (?,?,?,?,?)',
            ("FW20Z2620", "FUTURE", "2026-12-18", "GPW", "PL0GF0034942"),
        )
        conn.commit()
        with pytest.raises(ValueError, match="conflicting ISIN"):
            register_contracts(conn, [_item("FW20Z2620", isin="PL0GF0034330")], write=True)
        assert conn.execute('SELECT COUNT(*) FROM "DERIVATIVE_CONTRACTS"').fetchone()[0] == 1


def test_unknown_underlying_does_not_guess():
    assert resolve_underlying("FZZZZ26", {"KGH": "KGH.WA"}) is None
    assert resolve_underlying("FKGHZ26", {"KGH": "KGH.WA"}) == "KGH.WA"
    assert resolve_underlying("FW20Z2620", {}) == "WIG20"
    assert resolve_underlying("OW20L263950", {}) == "WIG20"


def test_invalid_isin_prevents_writes():
    with _db() as conn:
        with pytest.raises(ValueError, match="Invalid ISIN"):
            register_contracts(conn, [_item("FW20Z2620", isin="PL0GF0034331")], write=True)
        assert conn.execute('SELECT COUNT(*) FROM "DERIVATIVE_CONTRACTS"').fetchone()[0] == 0
