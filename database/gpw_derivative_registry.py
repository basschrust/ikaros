"""Idempotent registration of GPW derivatives from verified GPW statistics.

Only GPW-documented contract ID, ISIN, expiry and contract type are required.
Missing underlyings/multipliers are surfaced as incomplete metadata, never guessed.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence
import csv

from ingestion.gpw_derivative_universe import ListedContract, valid_isin


@dataclass(frozen=True)
class ImportResult:
    discovered: int
    futures: int
    options: int
    added: int
    enriched: int
    unknown_underlyings: int


def _columns(conn: Any, table: str) -> set[str]:
    # Cursor.description works for both DuckDB and SQLite fixtures; PRAGMA
    # table_info accepts different quoting rules on the two backends.
    cur = conn.execute(f'SELECT * FROM "{table}" LIMIT 0')
    return {str(item[0]).upper() for item in cur.description}


def ensure_contract_isin(conn: Any) -> None:
    if "ISIN" not in _columns(conn, "DERIVATIVE_CONTRACTS"):
        conn.execute('ALTER TABLE "DERIVATIVE_CONTRACTS" ADD COLUMN "ISIN" VARCHAR(12)')


def resolve_underlying(code: str, equity_by_ticker: dict[str, str]) -> str | None:
    # Independently recognizable GPW index codes.
    if code.startswith(("FW20", "OW20")):
        return "WIG20"
    if code.startswith("FW40"):
        return "MWIG40"
    # GPW FX futures: underlyings are exchange-rate pairs, not equities.
    for key, symbol in {
        "FUSD": "USDPLN=X",
        "FEUR": "EURPLN=X",
        "FCHF": "CHFPLN=X",
        "FGBP": "GBPPLN=X",
    }.items():
        if code.startswith(key):
            return symbol
    # Named individual-stock futures: exact three-letter ticker only.
    if code.startswith("F") and len(code) > 4:
        return equity_by_ticker.get(code[1:4])
    return None


def _registered_equities(conn: Any) -> dict[str, str]:
    result = {}
    for (symbol,) in conn.execute(
        'SELECT "SYMBOL" FROM "SECURITIES" WHERE "VENUE"=\'GPW\' AND "INSTRUMENT_CLASS"=\'stock\''
    ).fetchall():
        sym = str(symbol).upper()
        base = sym.removesuffix(".WA")
        if len(base) == 3 and base not in result:
            result[base] = sym
    return result


def _normalize_old(val: Any) -> str | None:
    return str(val).strip().upper() if val is not None and str(val).strip() else None


def register_contracts(
    conn: Any, items: Sequence[ListedContract], *, write: bool, report_dir: Path | None = None
) -> ImportResult:
    """Validate complete batch first, then insert/update without overwriting metadata.

    ``write=False`` is a safe validation/preview operation and does not migrate.
    """
    columns = _columns(conn, "DERIVATIVE_CONTRACTS")
    missing = {
        "CONTRACT_ID",
        "INSTRUMENT_TYPE",
        "UNDERLYING_SYMBOL",
        "EXPIRY_DATE",
        "VENUE",
    } - columns
    if missing:
        raise ValueError(f"DERIVATIVE_CONTRACTS missing columns: {sorted(missing)}")
    has_isin = "ISIN" in columns
    if write:
        ensure_contract_isin(conn)
    existing = {}
    selected_cols = ["CONTRACT_ID", "INSTRUMENT_TYPE", "UNDERLYING_SYMBOL", "EXPIRY_DATE", "VENUE"]
    if has_isin:
        selected_cols.append("ISIN")
    sql = (
        "SELECT " + ",".join('"' + c + '"' for c in selected_cols) + ' FROM "DERIVATIVE_CONTRACTS"'
    )
    for row in conn.execute(sql).fetchall():
        values = dict(zip(selected_cols, row))
        key = str(values["CONTRACT_ID"]).upper()
        if key in existing:
            raise ValueError(f"Duplicate existing contract {key}")
        existing[key] = values
    equity = _registered_equities(conn)
    data = []
    seen_ids, seen_isins = set(), {}
    for item in items:
        code = item.contract_id.upper()
        if code in seen_ids:
            raise ValueError(f"Duplicate GPW contract {code}")
        seen_ids.add(code)
        if not valid_isin(item.isin):
            raise ValueError(f"Invalid ISIN for {code}: {item.isin}")
        prior = seen_isins.setdefault(item.isin, code)
        if prior != code:
            raise ValueError(f"ISIN {item.isin} reused by contracts {prior} and {code}")
        underlying = resolve_underlying(code, equity)
        old = existing.get(code)
        if old is not None:
            for field, fresh in [
                ("INSTRUMENT_TYPE", item.kind),
                ("EXPIRY_DATE", item.expiry.isoformat()),
                ("ISIN", item.isin),
                ("VENUE", "GPW"),
            ]:
                if field not in old:
                    continue
                prev = _normalize_old(old[field])
                if prev and prev[:10] != fresh and prev != fresh:
                    raise ValueError(f"{code}: conflicting {field}: local {prev!r}, GPW {fresh!r}")
            prev_underlying = _normalize_old(old["UNDERLYING_SYMBOL"])
            if prev_underlying and underlying and prev_underlying != underlying:
                raise ValueError(
                    f"{code}: conflicting underlying: {prev_underlying} vs {underlying}"
                )
        data.append((item, underlying, old))
    futures = sum(i.kind == "FUTURE" for i in items)
    options = sum(i.kind == "OPTION" for i in items)
    additions = sum(old is None for _i, _u, old in data)
    enriched = sum(
        old is not None and (not has_isin or not _normalize_old(old.get("ISIN")))
        for _i, _u, old in data
    )
    if report_dir is not None:
        report_dir.mkdir(parents=True, exist_ok=True)
        path = report_dir / "gpw_derivative_registry_coverage.csv"
        with path.open("w", encoding="utf-8-sig", newline="") as fp:
            wr = csv.writer(fp)
            wr.writerow(
                ["contract_id", "type", "isin", "expiry", "underlying", "status", "source_url"]
            )
            for item, underlying, old in data:
                wr.writerow(
                    [
                        item.contract_id,
                        item.kind,
                        item.isin,
                        item.expiry.isoformat(),
                        underlying or "",
                        "NEW" if old is None else "EXISTING",
                        item.source_url,
                    ]
                )
    if write:
        available = _columns(conn, "DERIVATIVE_CONTRACTS")
        for item, underlying, old in data:
            if old is None:
                names = [
                    "CONTRACT_ID",
                    "INSTRUMENT_TYPE",
                    "UNDERLYING_SYMBOL",
                    "EXPIRY_DATE",
                    "VENUE",
                    "ISIN",
                ]
                vals: list[Any] = [
                    item.contract_id,
                    item.kind,
                    underlying,
                    item.expiry.isoformat(),
                    "GPW",
                    item.isin,
                ]
                extras = {
                    "SYMBOL": item.contract_id,
                    "CURRENCY": "PLN",
                    "OPTION_SIDE": item.option_side,
                    "STRIKE": item.strike,
                    "SOURCE": item.source_url,
                }
                for name, val in extras.items():
                    if name in available and val is not None:
                        names.append(name)
                        vals.append(val)
                sql = (
                    'INSERT INTO "DERIVATIVE_CONTRACTS" ('
                    + ",".join('"' + v + '"' for v in names)
                    + ") VALUES ("
                    + ",".join("?" for _ in vals)
                    + ")"
                )
                conn.execute(sql, vals)
            else:
                values: dict[str, Any] = {}
                for field, fresh in [
                    ("ISIN", item.isin),
                    ("UNDERLYING_SYMBOL", underlying),
                    ("VENUE", "GPW"),
                ]:
                    if fresh is not None and not _normalize_old(old.get(field)):
                        values[field] = fresh
                for field, fresh in [
                    ("OPTION_SIDE", item.option_side),
                    ("STRIKE", item.strike),
                    ("SYMBOL", item.contract_id),
                    ("SOURCE", item.source_url),
                ]:
                    if field in columns and fresh is not None:
                        current = conn.execute(
                            f'SELECT "{field}" FROM "DERIVATIVE_CONTRACTS" WHERE "CONTRACT_ID"=?',
                            (item.contract_id,),
                        ).fetchone()
                        if current and current[0] is None:
                            values[field] = fresh
                if values:
                    set_sql = ",".join('"' + name + '"=?' for name in values)
                    conn.execute(
                        'UPDATE "DERIVATIVE_CONTRACTS" SET ' + set_sql + ' WHERE "CONTRACT_ID"=?',
                        (*values.values(), item.contract_id),
                    )
    return ImportResult(
        len(items),
        futures,
        options,
        additions,
        enriched,
        sum(underlying is None for _i, underlying, _old in data),
    )
