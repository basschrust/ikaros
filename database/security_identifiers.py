"""Conservative, idempotent ISIN reconciliation into existing Ikaros master tables.

Only exact venue/symbol or contract-id matches are accepted; no fuzzy names.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

from ingestion.security_isin_sources import Identity
from ingestion.tick_size_sources import valid_isin


@dataclass(frozen=True)
class Outcome:
    source: str
    domain: str
    venue: str
    symbol: str
    isin: str
    status: str
    detail: str = ""


def ensure_isin_columns(conn: Any) -> None:
    conn.execute('ALTER TABLE "SECURITIES" ADD COLUMN IF NOT EXISTS "ISIN" VARCHAR(12)')
    # DERIVATIVE_CONTRACTS is already created by the existing Ikaros
    # reference schema; if not, do not manufacture an incomplete stub.
    existing = {
        str(r[0]).upper()
        for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema=current_schema()"
        ).fetchall()
    }
    if "DERIVATIVE_CONTRACTS" in existing:
        conn.execute(
            'ALTER TABLE "DERIVATIVE_CONTRACTS" ADD COLUMN IF NOT EXISTS "ISIN" VARCHAR(12)'
        )


def _has_column(conn: Any, table: str, column: str) -> bool:
    return any(
        str(r[0]).upper() == column
        for r in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE lower(table_name)=?",
            (table.lower(),),
        ).fetchall()
    )


def stock_inventory(conn: Any) -> list[tuple[int, str, str, str | None, str]]:
    isin_expression = '"ISIN"' if _has_column(conn, "SECURITIES", "ISIN") else "NULL"
    return [
        (int(a), str(symbol), str(venue), str(isin) if isin is not None else None, str(cls))
        for a, symbol, venue, isin, cls in conn.execute(
            f'SELECT "ASSET_ID", "SYMBOL", "VENUE", {isin_expression}, '
            '"INSTRUMENT_CLASS" FROM "SECURITIES"'
        ).fetchall()
    ]


def derivative_inventory(conn: Any) -> list[tuple[str, str | None, str | None]]:
    tables = {
        str(row[0]).upper()
        for row in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema=current_schema()"
        ).fetchall()
    }
    if "DERIVATIVE_CONTRACTS" not in tables:
        return []
    isin_expression = '"ISIN"' if _has_column(conn, "DERIVATIVE_CONTRACTS", "ISIN") else "NULL"
    return [
        (
            str(cid),
            str(venue) if venue is not None else None,
            str(isin) if isin is not None else None,
        )
        for cid, venue, isin in conn.execute(
            f'SELECT "CONTRACT_ID", "VENUE", {isin_expression} FROM "DERIVATIVE_CONTRACTS"'
        ).fetchall()
    ]


def reconcile(conn: Any, entries: Iterable[Identity], *, write: bool) -> list[Outcome]:
    """Preview *all* source rows, then atomically update conflict-free matches.

    A conflict anywhere blocks all updates: Ikaros does not trust a source
    merely because an ISIN has a valid check digit.
    """
    master = {
        (v.upper(), s.upper()): (a, old, cls.lower()) for a, s, v, old, cls in stock_inventory(conn)
    }
    derivatives = {
        cid.upper(): (venue.upper() if venue else None, old)
        for cid, venue, old in derivative_inventory(conn)
    }
    results: list[Outcome] = []
    planned: dict[tuple[str, str], str] = {}
    targets: list[tuple[str, str, str, str]] = []
    rejected = []
    for e in entries:
        code = e.symbol.strip().upper()
        venue = e.venue.strip().upper()
        isin = e.isin.strip().upper()
        source = e.source_url
        domain = e.domain.upper()
        status = "UNREGISTERED"
        detail = "Not in existing Ikaros universe"
        key = (domain, code if domain == "DERIVATIVE_CONTRACTS" else venue + "/" + code)
        if not valid_isin(isin):
            status, detail = "INVALID", "ISIN check digit or shape invalid"
        elif key in planned:
            if planned[key] != isin:
                status, detail = "CONFLICT", "Multiple source ISINs for same instrument"
            else:
                status, detail = "DUPLICATE", "Same verified ISIN supplied more than once"
        elif domain == "SECURITIES":
            found = master.get((venue, code))
            if found is not None:
                _id, old, instrument_class = found
                if instrument_class not in {"stock", "equity", "bond"}:
                    status, detail = (
                        "NOT_APPLICABLE",
                        "ISIN source not suitable for instrument class",
                    )
                elif old and old.upper() != isin:
                    status, detail = "CONFLICT", f"Stored ISIN {old} differs"
                elif old:
                    status, detail = "UNCHANGED", "Already registered"
                else:
                    status, detail = "READY", ""
                    targets.append((domain, venue, code, isin))
        elif domain == "DERIVATIVE_CONTRACTS":
            found = derivatives.get(code)
            if found is not None:
                old_venue, old = found
                if old_venue not in {None, "", "GPW"}:
                    status, detail = "CONFLICT", f"Contract venue is {old_venue}"
                elif old and old.upper() != isin:
                    status, detail = "CONFLICT", f"Stored ISIN {old} differs"
                elif old:
                    status, detail = "UNCHANGED", "Already registered"
                else:
                    status, detail = "READY", ""
                    targets.append((domain, venue, code, isin))
        else:
            status, detail = "INVALID", "Unknown master-table domain"
        planned.setdefault(key, isin)
        results.append(Outcome(source, domain, venue, code, isin, status, detail))
        if status in {"INVALID", "CONFLICT"}:
            rejected.append(f"{domain}/{code}: {detail}")
    # Two distinct assets on one venue must not acquire the same ISIN.
    grouped: dict[tuple[str, str], set[str]] = {}
    for (venue, symbol), (_asset, old, _cls) in master.items():
        if old:
            grouped.setdefault((venue, old.upper()), set()).add(symbol)
    for row in results:
        if row.domain == "SECURITIES" and row.status == "READY":
            grouped.setdefault((row.venue, row.isin), set()).add(row.symbol)
    duplicates = [(key, symbols) for key, symbols in grouped.items() if len(symbols) > 1]
    if duplicates:
        rejected.append(f"Two instruments in one venue share an ISIN: {duplicates[:3]}")
    if rejected:
        raise ValueError("ISIN reconciliation rejected: " + "; ".join(rejected[:8]))
    if write and targets:
        conn.execute("BEGIN TRANSACTION")
        try:
            for domain, venue, code, isin in targets:
                if domain == "SECURITIES":
                    # Same ISIN and ticker can legitimately occur on two venues.
                    asset_id = master[(venue, code)][0]
                    conn.execute(
                        'UPDATE "SECURITIES" SET "ISIN"=? WHERE "ASSET_ID"=? AND "ISIN" IS NULL',
                        (isin, asset_id),
                    )
                else:
                    conn.execute(
                        'UPDATE "DERIVATIVE_CONTRACTS" SET "ISIN"=? '
                        'WHERE "CONTRACT_ID"=? AND "ISIN" IS NULL',
                        (isin, code),
                    )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
    return results


def fx_pair_count(conn: Any) -> int:
    """Spot FX pairs are not ISIN-identified securities."""
    return int(conn.execute('SELECT COUNT(*) FROM "CURRENCY_PAIRS"').fetchone()[0])
