"""Offline regression tests for the GPW/NC tick size reference pipeline."""

from __future__ import annotations

import hashlib
import io
import sqlite3
from datetime import date
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile

import pytest
from database.tick_sizes import (
    Assignment,
    band_for_adnt,
    ensure_tables,
    lookup,
    rules,
    store_assignments,
    tick_for_price,
)
from ingestion.tick_size_sources import (
    discover_equity_archives,
    parse_equity_zip,
    parse_fitrs_xml,
    read_isin_map,
)

sqlite3.register_adapter(Decimal, str)
sqlite3.register_adapter(date, lambda value: value.isoformat())
sqlite3.register_converter("DATE", lambda b: date.fromisoformat(b.decode()))


def db():
    conn = sqlite3.connect(":memory:", detect_types=sqlite3.PARSE_DECLTYPES, isolation_level=None)
    conn.execute(
        'CREATE TABLE "SECURITIES" ("ASSET_ID" INTEGER PRIMARY KEY, "VENUE" VARCHAR, "INSTRUMENT_CLASS" VARCHAR)'
    )
    conn.executemany(
        'INSERT INTO "SECURITIES" VALUES (?,?,?)', [(1, "GPW", "stock"), (2, "NC", "stock")]
    )
    return conn


def sample(asset=1, venue="GPW", adnt="8", valid_from=date(2026, 4, 6), sha=None):
    return Assignment(
        asset,
        venue,
        "PLPKO0000016" if asset == 1 else "PLGMV0000016",
        Decimal(adnt),
        valid_from,
        None,
        date(2026, 2, 27),
        "https://fitrs.esma.europa.eu/fitrs/FULECR_20260227_E_1of1.zip",
        sha or "c" * 64,
    )


def xml(isin="PLPKO0000016", adnt="9"):
    return (
        '<BizData xmlns="urn:test"><Pyld><Document><FinInstrmRptgEqtyTradgActvtyRslt>'
        "<EqtyTrnsprncyData><Id>"
        + isin
        + "</Id><Sttstcs><AvrgDalyNbOfTxs>99999</AvrgDalyNbOfTxs></Sttstcs>"
        "<RlvntMkt><Id>XWAR</Id><AvrgDalyNbOfTxs>" + adnt + "</AvrgDalyNbOfTxs></RlvntMkt>"
        "</EqtyTrnsprncyData></FinInstrmRptgEqtyTradgActvtyRslt></Document></Pyld></BizData>"
    ).encode()


def test_114_rules_and_band_boundaries():
    assert len(rules()) == 19 * 6
    assert [
        band_for_adnt(x) for x in (0, 9.9999, 10, 79.9, 80, 599, 600, 1999, 2000, 8999, 9000)
    ] == [1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6]
    with pytest.raises(ValueError):
        band_for_adnt(-1)


def test_price_thresholds_and_values():
    assert tick_for_price("49.9999", 1) == Decimal("0.2")
    assert tick_for_price("50", 1) == Decimal("0.5")
    assert tick_for_price("50", 6) == Decimal("0.01")
    assert tick_for_price("0.01", 1) == Decimal("0.0005")
    assert tick_for_price("50000", 1) == Decimal("500")
    with pytest.raises(ValueError):
        tick_for_price("-1", 1)


def test_schema_idempotency():
    conn = db()
    ensure_tables(conn)
    ensure_tables(conn)
    assert conn.execute('SELECT COUNT(*) FROM "TICK_SIZE_RULES"').fetchone()[0] == 114


def test_effective_history_and_idempotency():
    conn = db()
    first = sample()
    assert store_assignments(conn, [first], write=True) == 1
    assert store_assignments(conn, [first], write=True) == 0
    assert lookup(
        conn, asset_id=1, venue="GPW", day=date(2026, 4, 6), price=Decimal("50")
    ) == Decimal("0.5")
    changed = sample(adnt="20", valid_from=date(2026, 12, 7), sha="d" * 64)
    assert store_assignments(conn, [changed], write=True) == 1
    assert lookup(
        conn, asset_id=1, venue="GPW", day=date(2026, 12, 6), price=Decimal("50")
    ) == Decimal("0.5")
    assert lookup(
        conn, asset_id=1, venue="GPW", day=date(2026, 12, 7), price=Decimal("50")
    ) == Decimal("0.2")
    assert store_assignments(conn, [changed], write=True) == 0


def test_missing_assignment_fails_closed():
    conn = db()
    ensure_tables(conn)
    with pytest.raises(ValueError, match="Missing/ambiguous"):
        lookup(conn, asset_id=2, venue="NC", day=date(2026, 12, 7), price=Decimal("4"))


def test_unknown_asset_and_venue_rejected():
    conn = db()
    with pytest.raises(ValueError, match="Unknown security"):
        store_assignments(conn, [sample(asset=1, venue="NC")], write=True)


def test_fitrs_parser_uses_relevant_market_adnt_not_trading_statistics():
    rows = parse_fitrs_xml(
        xml(),
        source_url="https://fitrs.esma.europa.eu/x.zip",
        source_date=date(2026, 2, 27),
        sha256="f" * 64,
    )
    assert len(rows) == 1 and rows[0].adnt == Decimal("9")


def test_fitrs_parser_rejects_bad_schema_and_bad_data():
    with pytest.raises(ValueError, match="Not an ESMA"):
        parse_fitrs_xml(b"<unrelated/>", source_url="x", source_date=date.today(), sha256="1" * 64)
    with pytest.raises(ValueError, match="Invalid relevant-market"):
        parse_fitrs_xml(xml(adnt="-1"), source_url="x", source_date=date.today(), sha256="1" * 64)


def test_zip_parsing():
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr("FULECR_20260227_E_1of1.xml", xml())
    rows = parse_equity_zip(
        buffer.getvalue(),
        url="https://fitrs.esma.europa.eu/fitrs/x.zip",
        source_date=date(2026, 2, 27),
    )
    assert rows[0].sha256 == hashlib.sha256(buffer.getvalue()).hexdigest()


def test_isin_identity_review(tmp_path: Path):
    p = tmp_path / "identities.csv"
    p.write_text("isin,symbol,venue\nPLPKO0000016,PKO.WA,GPW\n")
    assert read_isin_map(p)["PLPKO0000016"] == ("PKO.WA", "GPW")
    p.write_text("isin,symbol,venue\nPLPKO0000016,PKO.WA,GPW\nPLPKO0000016,GMV.WA,NC\n")
    with pytest.raises(ValueError, match="Conflicting"):
        read_isin_map(p)


def test_no_partial_archive_set():
    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {
                "response": {
                    "numFound": 1,
                    "docs": [
                        {
                            "file_name": "FULECR_20261205_E_1of2.zip",
                            "download_link": "https://fitrs.esma.europa.eu/fitrs/FULECR_20261205_E_1of2.zip",
                        }
                    ],
                }
            }

    class Session:
        def get(self, *args, **kwargs):
            return Response()

    with pytest.raises(ValueError, match="No complete"):
        discover_equity_archives(Session(), target=date(2026, 12, 7))


def test_isin_check_digits():
    from ingestion.tick_size_sources import valid_isin

    assert valid_isin("PLKGHM000017")
    assert not valid_isin("PLKGHM0000017")
    assert not valid_isin("PLPKO0000017")


def test_explicit_partial_archive_set_rejected():
    from ingestion.tick_size_sources import validate_complete_archive_group

    with pytest.raises(ValueError, match="Incomplete"):
        validate_complete_archive_group(
            ["https://fitrs.esma.europa.eu/fitrs/FULECR_20261205_E_1of2.zip"]
        )
    validate_complete_archive_group(
        [
            "https://fitrs.esma.europa.eu/fitrs/FULECR_20261205_E_1of2.zip",
            "https://fitrs.esma.europa.eu/fitrs/FULECR_20261205_E_2of2.zip",
        ]
    )


def test_february_snapshot_found_for_march_first():
    seen = []

    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            return {
                "response": {
                    "numFound": 1,
                    "docs": [
                        {
                            "file_name": "FULECR_20260227_E_1of1.zip",
                            "download_link": "http://fitrs.esma.europa.eu/fitrs/FULECR_20260227_E_1of1.zip",
                        }
                    ],
                }
            }

    class Session:
        def get(self, _url, params, timeout):
            seen.append(dict(params))
            return Response()

    urls = discover_equity_archives(Session(), target=date(2026, 3, 1))
    assert urls == ["https://fitrs.esma.europa.eu/fitrs/FULECR_20260227_E_1of1.zip"]
    assert "2025-12-01" in seen[0]["fq"]
    assert "2026-03-01" in seen[0]["fq"]


def test_archive_discovery_pages_and_rejects_later_dates():
    calls = []

    class Response:
        def __init__(self, docs):
            self.docs = docs

        def raise_for_status(self):
            pass

        def json(self):
            return {"response": {"numFound": 3, "docs": self.docs}}

    class Session:
        def get(self, _url, params, timeout):
            calls.append(params["start"])
            if params["start"] == 0:
                return Response(
                    [
                        {
                            "file_name": "FULECR_20260302_E_1of1.zip",
                            "download_link": "https://fitrs.esma.europa.eu/fitrs/FULECR_20260302_E_1of1.zip",
                        },
                        {
                            "file_name": "FULECR_20260227_E_1of2.zip",
                            "download_link": "https://fitrs.esma.europa.eu/fitrs/FULECR_20260227_E_1of2.zip",
                        },
                    ]
                )
            return Response(
                [
                    {
                        "file_name": "FULECR_20260227_E_2of2.zip",
                        "download_link": "https://fitrs.esma.europa.eu/fitrs/FULECR_20260227_E_2of2.zip",
                    }
                ]
            )

    urls = discover_equity_archives(Session(), target=date(2026, 3, 1))
    assert calls == [0, 2]
    assert len(urls) == 2 and urls[1].endswith("2of2.zip")


def test_isin_added_to_security_master_schema():
    source = Path(__file__).parents[1] / "database" / "schema.py"
    content = source.read_text(encoding="utf-8")
    assert '"isin": "VARCHAR(12)"' in content
    assert '("is_active", "isin")' in content
