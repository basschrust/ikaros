"""Populate a new local DuckDB from reviewed, LOCAL universe/reference files.

No Snowflake calls, no cloud database dependency, no price imports. All writes
are limited to reference tables and provider-symbol mappings, preserving the
candidate-first publication boundary.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from database.candidate_catalog import register_foreign_yahoo_mappings
from database.market_quote_seed import seed_mappings

VENUE_FILES = {
    "GPW": "gpw_stocks.csv",
    "NC": "gpw_stocks.nc.csv",
    "US": "us_sp500.csv",
    "PSE": "europe_pse.csv",
    "XETRA": "europe_xetra.csv",
    "PARIS": "europe_paris.csv",
    "LSE": "europe_lse.csv",
    "BSE": "europe_bse.csv",
}
VENUE_CURRENCY = {
    "GPW": "PLN",
    "NC": "PLN",
    "US": "USD",
    "PSE": "CZK",
    "XETRA": "EUR",
    "PARIS": "EUR",
    "LSE": "GBP",
    "BSE": "HUF",
}
SUFFIX = {
    "GPW": ".WA",
    "NC": ".WA",
    "PSE": ".PR",
    "XETRA": ".DE",
    "PARIS": ".PA",
    "LSE": ".L",
    "BSE": ".BD",
}
PROVIDERS = {
    "YFINANCE": ("Yahoo Finance", 10),
    "STOOQ": ("Stooq", 20),
    "BIZNESRADAR": ("BiznesRadar", 30),
}


@dataclass(frozen=True)
class BootstrapReport:
    currencies: int
    currency_pairs: int
    securities: int
    provider_symbols: int
    derivative_contracts: int
    rate_series: int
    missing_files: tuple[str, ...]


def _rows(conn: Any, query: str, params: tuple[object, ...] = ()) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(query, params)
        return list(cur.fetchall())


def _insert(conn: Any, sql: str, params: tuple[object, ...]) -> None:
    with conn.cursor() as cur:
        cur.execute(sql, params)


def _csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        records = list(csv.DictReader(stream))
    return [
        {str(k).lower().strip(): str(v or "").strip() for k, v in row.items()} for row in records
    ]


def _add_currency_reference(conn: Any, *, config_path: Path) -> tuple[int, int]:
    with config_path.open(encoding="utf-8") as stream:
        settings = yaml.safe_load(stream)
    ids: dict[str, int] = {
        str(code): int(identifier)
        for identifier, code in _rows(conn, 'SELECT "CURRENCY_ID", "CODE" FROM "CURRENCIES"')
    }
    nxt = max(ids.values(), default=0)
    added_currencies = 0
    for spec in settings.get("currencies", []):
        code = str(spec["code"]).upper()
        if code in ids:
            continue
        nxt += 1
        _insert(
            conn,
            'INSERT INTO "CURRENCIES" ("CURRENCY_ID","CODE","SYMBOL","NAME","MINOR_UNIT","IS_ACTIVE") VALUES (?,?,?,?,?,TRUE)',
            (nxt, code, code, str(spec.get("name", code)), int(spec.get("minor_unit", 2))),
        )
        ids[code] = nxt
        added_currencies += 1
    existing = {
        str(symbol): (int(identifier), int(base), int(quote))
        for identifier, symbol, base, quote in _rows(
            conn,
            'SELECT "CURRENCY_PAIR_ID","SYMBOL","BASE_CURRENCY_ID","QUOTE_CURRENCY_ID" FROM "CURRENCY_PAIRS"',
        )
    }
    pair_id = max((row[0] for row in existing.values()), default=0)
    added_pairs = 0
    for pair in settings.get("currency_pairs", []):
        symbol = str(pair["symbol"])
        base = ids[str(pair["base"]).upper()]
        quote = ids[str(pair["quote"]).upper()]
        if symbol in existing:
            if existing[symbol][1:] != (base, quote):
                raise ValueError(f"Currency pair {symbol} reference mismatch")
            continue
        pair_id += 1
        _insert(
            conn,
            'INSERT INTO "CURRENCY_PAIRS" ("CURRENCY_PAIR_ID","BASE_CURRENCY_ID","QUOTE_CURRENCY_ID","SYMBOL","IS_ACTIVE") VALUES (?,?,?,?,TRUE)',
            (pair_id, base, quote, symbol),
        )
        added_pairs += 1
    return added_currencies, added_pairs


def _add_securities(conn: Any, *, path: Path, venue: str) -> int:
    """Seed securities and persist verified ISINs without replacing existing IDs.

    Existing universe CSVs without an ISIN remain supported. An ISIN on a new
    official GPW row is persisted during registration. Conflicts fail closed.
    """
    from ingestion.tick_size_sources import valid_isin

    records = _csv(path)
    current = {
        str(symbol): (int(identifier), str(existing_venue), str(currency), str(isin or ""))
        for symbol, identifier, existing_venue, currency, isin in _rows(
            conn,
            'SELECT "SYMBOL","ASSET_ID","VENUE","CURRENCY","ISIN" FROM "SECURITIES"',
        )
    }
    current_by_isin = {
        (old_venue, isin): symbol
        for symbol, (_id, old_venue, _cur, isin) in current.items()
        if isin
    }
    next_id = max((value[0] for value in current.values()), default=0)
    count = 0
    seen = set()
    seen_isins: dict[str, str] = {}
    for item in records:
        symbol = (item.get("symbol") or item.get("ticker") or "").upper().strip()
        name = (item.get("name") or symbol).strip()
        isin = (item.get("isin") or "").upper().strip()
        if not symbol or not name:
            raise ValueError(f"Missing ticker/name in {path}")
        if isin and not valid_isin(isin):
            raise ValueError(f"Invalid {venue} ISIN for {symbol}: {isin}")
        if venue == "US":
            symbol = symbol.replace(".", "-")
        if venue in SUFFIX and not symbol.endswith(SUFFIX[venue]):
            symbol += SUFFIX[venue]
        if symbol in seen:
            raise ValueError(f"Duplicate {venue} symbol {symbol} in {path}")
        seen.add(symbol)
        if isin:
            if isin in seen_isins and seen_isins[isin] != symbol:
                raise ValueError(f"Duplicate {venue} ISIN {isin} in {path}")
            seen_isins[isin] = symbol
            # Existing verified ISIN is more reliable than an inferred Yahoo
            # alias for a GPW ticker. Keep the existing canonical instrument.
            symbol = current_by_isin.get((venue, isin), symbol)
        if symbol in current:
            identifier, old_venue, currency, old_isin = current[symbol]
            if (old_venue, currency) != (venue, VENUE_CURRENCY[venue]):
                raise ValueError(f"Existing SECURITIES reference mismatch for {symbol}")
            if isin and old_isin and old_isin != isin:
                raise ValueError(
                    f"Conflicting existing ISIN for {venue}/{symbol}: {old_isin} vs {isin}"
                )
            if isin and not old_isin:
                _insert(
                    conn, 'UPDATE "SECURITIES" SET "ISIN"=? WHERE "ASSET_ID"=?', (isin, identifier)
                )
                current[symbol] = (identifier, venue, currency, isin)
                current_by_isin[(venue, isin)] = symbol
            continue
        next_id += 1
        _insert(
            conn,
            'INSERT INTO "SECURITIES" '
            '("ASSET_ID","INSTRUMENT_CLASS","MARKET_TYPE","NAME","SYMBOL",'
            '"CURRENCY","CALENDAR_ID","VENUE","ISIN","IS_ACTIVE") '
            "VALUES (?,?,?,?,?,?,?,?,?,TRUE)",
            (
                next_id,
                "stock",
                "continuous",
                name,
                symbol,
                VENUE_CURRENCY[venue],
                0,
                venue,
                isin or None,
            ),
        )
        count += 1
        current[symbol] = (next_id, venue, VENUE_CURRENCY[venue], isin)
        if isin:
            current_by_isin[(venue, isin)] = symbol
    return count


def _add_providers(conn: Any) -> dict[str, int]:
    existing = {
        str(code): int(identifier)
        for identifier, code in _rows(conn, 'SELECT "PROVIDER_ID","PROVIDER_CODE" FROM "PROVIDERS"')
    }
    next_id = max(existing.values(), default=0)
    for code, (name, priority) in PROVIDERS.items():
        if code in existing:
            continue
        next_id += 1
        _insert(
            conn,
            'INSERT INTO "PROVIDERS" ("PROVIDER_ID","PROVIDER_CODE","NAME","PRIORITY","IS_ACTIVE") VALUES (?,?,?,?,TRUE)',
            (next_id, code, name, priority),
        )
        existing[code] = next_id
    return existing


def _add_gpw_yahoo_mappings(conn: Any, *, provider_id: int) -> int:
    rows = _rows(
        conn,
        'SELECT "ASSET_ID","SYMBOL" FROM "SECURITIES" WHERE "VENUE"=\'GPW\' AND "IS_ACTIVE"=TRUE',
    )
    existing = {
        (int(asset), int(pid)): str(alias)
        for asset, pid, alias in _rows(
            conn,
            'SELECT "ASSET_ID","PROVIDER_ID","PROVIDER_SYMBOL" FROM "PROVIDER_SYMBOLS"',
        )
    }
    current_max = _rows(
        conn, 'SELECT COALESCE(MAX("PROVIDER_SYMBOL_ID"),0) FROM "PROVIDER_SYMBOLS"'
    )
    next_id = int(current_max[0][0])
    created = 0
    for asset_id, alias in rows:
        key = (int(asset_id), provider_id)
        if key in existing:
            if existing[key] != alias:
                raise ValueError(f"Conflicting GPW Yahoo mapping for {alias}")
            continue
        next_id += 1
        _insert(
            conn,
            'INSERT INTO "PROVIDER_SYMBOLS" ("PROVIDER_SYMBOL_ID","ASSET_ID","PROVIDER_ID","PROVIDER_SYMBOL","VALID_FROM") VALUES (?,?,?,?,CAST(? AS DATE))',
            (next_id, asset_id, provider_id, alias, "1990-01-01"),
        )
        created += 1
    return created


def _add_contracts(conn: Any, *, path: Path | None) -> int:
    """Register legacy or venue-aware CSVs; never assume venue if omitted.

    Existing 4-column user CSVs remain accepted. Their missing VENUE is NULL,
    *not* GPW, until an independently reviewed import fills it.
    """
    if path is None:
        return 0
    present = {
        str(cid): (str(kind), str(underlying), str(expiry)[:10], venue)
        for cid, kind, underlying, expiry, venue in _rows(
            conn,
            'SELECT "CONTRACT_ID","INSTRUMENT_TYPE","UNDERLYING_SYMBOL",'
            '"EXPIRY_DATE","VENUE" FROM "DERIVATIVE_CONTRACTS"',
        )
    }
    created = 0
    for item in _csv(path):
        symbol = item["contract_id"].strip().upper()
        kind = item["instrument_type"].strip().upper()
        underlying = item["underlying_symbol"].strip().upper()
        expiry = item["expiry_date"]
        venue = item.get("venue", "").strip().upper() or None
        if kind not in ("FUTURE", "OPTION"):
            raise ValueError(f"Invalid contract type {kind!r}")
        if venue is not None and not venue.replace("_", "").isalnum():
            raise ValueError(f"Invalid venue for {symbol}: {venue!r}")
        if symbol in present:
            original = present[symbol]
            if original[:3] != (kind, underlying, expiry):
                raise ValueError(f"Conflicting derivative metadata for {symbol}")
            old_venue = original[3]
            if old_venue is not None and venue is not None and str(old_venue).upper() != venue:
                raise ValueError(
                    f"Conflicting derivative venue for {symbol}: {old_venue!r} vs {venue!r}"
                )
            if old_venue is None and venue is not None:
                _insert(
                    conn,
                    'UPDATE "DERIVATIVE_CONTRACTS" SET "VENUE"=? WHERE "CONTRACT_ID"=?',
                    (venue, symbol),
                )
                present[symbol] = (*original[:3], venue)
            continue
        _insert(
            conn,
            'INSERT INTO "DERIVATIVE_CONTRACTS" '
            '("CONTRACT_ID","INSTRUMENT_TYPE","UNDERLYING_SYMBOL","EXPIRY_DATE","VENUE") '
            "VALUES (?,?,?,CAST(? AS DATE),?)",
            (symbol, kind, underlying, expiry, venue),
        )
        created += 1
        present[symbol] = (kind, underlying, expiry, venue)
    return created


def _add_rate_series(conn: Any, *, path: Path | None) -> int:
    if path is None:
        # Reuse the existing curated local provider catalogs. No Snowflake or
        # network access is necessary to register the available series.
        from run.backfill_rates import select_series
        from database.candidate_observations import register_rate_series

        specs, _sources = select_series(None)
        before = int(_rows(conn, 'SELECT COUNT(*) FROM "RATE_SERIES"')[0][0])
        register_rate_series(conn, specs.values(), backend="duckdb", write=True)
        after = int(_rows(conn, 'SELECT COUNT(*) FROM "RATE_SERIES"')[0][0])
        return after - before
    existing = {row[0] for row in _rows(conn, 'SELECT "SERIES_ID" FROM "RATE_SERIES"')}
    count = 0
    for item in _csv(path):
        symbol = item["series_id"]
        if symbol in existing:
            continue
        fields = (
            "series_id",
            "currency",
            "source",
            "curve_type",
            "tenor",
            "source_key",
            "compounding",
            "day_count",
        )
        _insert(
            conn,
            'INSERT INTO "RATE_SERIES" ("SERIES_ID","CURRENCY","SOURCE","CURVE_TYPE","TENOR","SOURCE_KEY","COMPOUNDING","DAY_COUNT") VALUES (?,?,?,?,?,?,?,?)',
            tuple(item.get(field, "") for field in fields),
        )
        count += 1
    return count


def bootstrap(
    connection: Any,
    *,
    project_root: Path,
    contracts_csv: Path | None = None,
    rates_csv: Path | None = None,
    write: bool,
    gpw_universe_csv: Path | None = None,
) -> BootstrapReport:
    """Seed local reference data. Idempotent; never writes authoritative prices."""
    data_dir = project_root / "data"
    missing = tuple(
        f"data/{filename} ({venue})"
        for venue, filename in VENUE_FILES.items()
        if not (
            gpw_universe_csv
            if venue == "GPW" and gpw_universe_csv is not None
            else data_dir / filename
        ).is_file()
    )
    if not write:
        return BootstrapReport(0, 0, 0, 0, 0, 0, missing)
    currencies, pairs = _add_currency_reference(
        connection, config_path=project_root / "config" / "currencies.yaml"
    )
    security_count = 0
    for venue, filename in VENUE_FILES.items():
        path = (
            gpw_universe_csv
            if venue == "GPW" and gpw_universe_csv is not None
            else data_dir / filename
        )
        if path.is_file():
            security_count += _add_securities(connection, path=path, venue=venue)
    providers = _add_providers(connection)
    mappings = _add_gpw_yahoo_mappings(connection, provider_id=providers["YFINANCE"])
    # Foreign Yahoo mappings are already implemented in candidate_catalog.
    mappings += register_foreign_yahoo_mappings(connection, backend="duckdb", write=True)
    contracts = _add_contracts(connection, path=contracts_csv)
    rates = _add_rate_series(connection, path=rates_csv)
    assigned = seed_mappings(connection, backend="duckdb", write=True)
    mappings += sum(assigned.values())
    return BootstrapReport(currencies, pairs, security_count, mappings, contracts, rates, missing)
