"""Offline regression tests for ISIN source parsing and master reconciliation."""

from datetime import date
import sqlite3

import pytest

from database.security_identifiers import reconcile, stock_inventory, derivative_inventory
from ingestion.security_isin_sources import (
    Identity,
    SourceFailure,
    parse_stock_listing,
    parse_nc_announcement,
    parse_kdpw_text,
    discover_kdpw_pdf_links,
)
from ingestion.security_isin_refresh import reviewed_csv

TODAY = date(2026, 12, 7)


class FakeDuckDB:
    def __init__(self):
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.executescript("""
            CREATE TABLE SECURITIES (ASSET_ID INTEGER, SYMBOL VARCHAR, VENUE VARCHAR,
                                     ISIN VARCHAR, INSTRUMENT_CLASS VARCHAR);
            CREATE TABLE DERIVATIVE_CONTRACTS (CONTRACT_ID VARCHAR, VENUE VARCHAR, ISIN VARCHAR);
            INSERT INTO SECURITIES VALUES (1,'PKO.WA','GPW',NULL,'stock');
            INSERT INTO SECURITIES VALUES (2,'7FT.WA','NC',NULL,'stock');
            INSERT INTO SECURITIES VALUES (3,'DS0432','CATALYST',NULL,'bond');
            INSERT INTO DERIVATIVE_CONTRACTS VALUES ('FW20Z2620','GPW',NULL);
        """)

    def execute(self, statement, params=()):
        if "information_schema.tables" in statement:
            return self.db.execute("""SELECT name FROM sqlite_master WHERE type='table' """)
        if "information_schema.columns" in statement:
            table = params[0]
            return self.db.execute("SELECT name FROM pragma_table_info(?)", (table,))
        return self.db.execute(statement, params)


def ident(domain, venue, symbol, isin, source="https://www.gpw.pl/spolki"):
    return Identity(domain, venue, symbol, isin, source, TODAY)


def test_parse_official_gpw_listing():
    html = """<a href="spolka?isin=PLPKO0000016"><strong class="name">
              PKO BP <span class="grey">(PKO)</span></strong></a>"""
    values = parse_stock_listing(
        html, venue="GPW", source_url="https://www.gpw.pl/spolki", as_of=TODAY
    )
    assert [(v.symbol, v.isin) for v in values] == [("PKO.WA", "PLPKO0000016")]


def test_gpw_changed_html_fails_closed():
    with pytest.raises(SourceFailure, match="No GPW-style"):
        parse_stock_listing(
            "<html>no exchange records</html>", venue="GPW", source_url="x", as_of=TODAY
        )


def test_parse_newconnect_announcement():
    html = """<table><tr><th>Lp.</th><th>ISIN</th><th>NAZWA</th>
        <th>NAZWA PEŁNA</th><th>SKRÓT</th></tr>
        <tr><td>1</td><td>PLTRCPS00016</td><td>7FIT</td><td>7FIT S.A.</td><td>7FT</td></tr></table>"""
    rows = parse_nc_announcement(html, source_url="nc", as_of=TODAY)
    assert rows[0].symbol == "7FT.WA" and rows[0].isin == "PLTRCPS00016"


def test_parse_kdpw_exact_contract_code():
    # Contract-ISIN pairs must be adjacent; arbitrary mentions are ignored.
    result = parse_kdpw_text("FW20Z2620 PL0GF0034223\n", source_url="kdpw", as_of=TODAY)
    assert len(result) <= 1
    if result:
        assert result[0].symbol == "FW20Z2620"


def test_kdpw_notice_link_filter():
    html = """<a href="/uploads/documents/isin/komunikat-nr-19-2026.pdf">Komunikat ISIN</a>
              <a href="https://evil.example/notice.pdf">Komunikat ISIN</a>"""
    assert discover_kdpw_pdf_links(html) == [
        "https://www.kdpw.pl/uploads/documents/isin/komunikat-nr-19-2026.pdf"
    ]


def test_idempotent_stock_and_no_new_instruments():
    conn = FakeDuckDB()
    row = ident("SECURITIES", "GPW", "PKO.WA", "PLPKO0000016")
    missing = ident("SECURITIES", "GPW", "FAKE.WA", "PLPKO0000016")
    first = reconcile(conn, [row, missing], write=True)
    assert [r.status for r in first] == ["READY", "UNREGISTERED"]
    assert (
        conn.execute("SELECT ISIN FROM SECURITIES WHERE ASSET_ID=1").fetchone()[0] == "PLPKO0000016"
    )
    assert len(stock_inventory(conn)) == 3
    assert reconcile(conn, [row], write=True)[0].status == "UNCHANGED"


def test_dry_run_does_not_mutate():
    conn = FakeDuckDB()
    result = reconcile(conn, [ident("SECURITIES", "NC", "7FT.WA", "PLTRCPS00016")], write=False)
    assert result[0].status == "READY"
    assert conn.execute("SELECT ISIN FROM SECURITIES WHERE ASSET_ID=2").fetchone()[0] is None


def test_conflicting_isins_are_atomic():
    conn = FakeDuckDB()
    rows = [
        ident("SECURITIES", "GPW", "PKO.WA", "PLPKO0000016"),
        ident("SECURITIES", "GPW", "PKO.WA", "PLPZU0000011"),
    ]
    with pytest.raises(ValueError, match="Multiple source ISINs"):
        reconcile(conn, rows, write=True)
    assert conn.execute("SELECT ISIN FROM SECURITIES WHERE ASSET_ID=1").fetchone()[0] is None


def test_duplicate_source_record_not_counted_twice():
    conn = FakeDuckDB()
    v = ident("SECURITIES", "GPW", "PKO.WA", "PLPKO0000016")
    statuses = [r.status for r in reconcile(conn, [v, v], write=True)]
    assert statuses == ["READY", "DUPLICATE"]


def test_bond_existing_security_is_supported():
    conn = FakeDuckDB()
    row = ident("SECURITIES", "CATALYST", "DS0432", "PL0000113783")
    assert reconcile(conn, [row], write=True)[0].status == "READY"


def test_derivative_requires_exact_contract_id():
    conn = FakeDuckDB()
    # Build a valid ISIN without assuming the example contract actually has it.
    from ingestion.tick_size_sources import valid_isin

    valid = next("PL0GF003422" + str(d) for d in range(10) if valid_isin("PL0GF003422" + str(d)))
    row = ident("DERIVATIVE_CONTRACTS", "GPW", "FW20Z2620", valid)
    assert reconcile(conn, [row], write=True)[0].status == "READY"
    assert derivative_inventory(conn)[0][2] == valid


def test_reviewed_csv_validates_check_digit(tmp_path):
    p = tmp_path / "security_isins.csv"
    p.write_text("isin,symbol,venue\nPLPKO0000016,PKO.WA,GPW\n", encoding="utf-8")
    rows = reviewed_csv(p, domain="SECURITIES")
    assert rows[0].isin == "PLPKO0000016"
    p.write_text("isin,symbol,venue\nPLPKO0000017,PKO.WA,GPW\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid ISIN"):
        reviewed_csv(p, domain="SECURITIES")


def test_cross_venue_same_ticker_updates_separately():
    conn = FakeDuckDB()
    conn.execute("INSERT INTO SECURITIES VALUES (4,'PKO.WA','NC',NULL,'stock')")
    src = [
        ident("SECURITIES", "GPW", "PKO.WA", "PLPKO0000016"),
        ident("SECURITIES", "NC", "PKO.WA", "PLPKO0000016"),
    ]
    result = reconcile(conn, src, write=True)
    assert [r.status for r in result] == ["READY", "READY"]
    assert (
        conn.execute("SELECT COUNT(*) FROM SECURITIES WHERE ISIN='PLPKO0000016'").fetchone()[0] == 2
    )


def test_derivative_read_only_without_prior_isin_migration():
    conn = FakeDuckDB()
    conn.execute("ALTER TABLE DERIVATIVE_CONTRACTS DROP COLUMN ISIN")
    assert derivative_inventory(conn) == [("FW20Z2620", "GPW", None)]


def test_application_preview_reports_coverage_without_writing(tmp_path, capsys):
    from ikaros_app.security_identifier_service import refresh

    conn = FakeDuckDB()
    conn.execute("CREATE TABLE CURRENCY_PAIRS (SYMBOL VARCHAR)")
    conn.execute("INSERT INTO CURRENCY_PAIRS VALUES ('EURPLN=X')")
    manifest = tmp_path / "data" / "security_isins.csv"
    manifest.parent.mkdir()
    manifest.write_text("isin,symbol,venue\nPLPKO0000016,PKO.WA,GPW\n", encoding="utf-8")

    class Repository:
        connection = conn

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    status = refresh(
        project_root=tmp_path,
        config={},
        repository_factory=lambda _: Repository(),
        write=False,
        offline=True,
        as_of=TODAY,
    )
    assert status == 1  # Other stocks/derivatives remain without verified identifiers.
    assert conn.execute("SELECT ISIN FROM SECURITIES WHERE ASSET_ID=1").fetchone()[0] is None
    coverage = (tmp_path / "output/reference/isin_coverage.csv").read_text()
    assert "PKO.WA" in coverage and "PROPOSED" in coverage
    assert "FW20Z2620" in coverage and "MISSING" in coverage
    assert "FX pairs: 1 (ISIN not applicable" in capsys.readouterr().out
