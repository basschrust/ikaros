"""Discover the complete GPW Main Market equity universe for local bootstrap.

This is reference data only. Prices still go through candidate-first ingestion.
Official GPW company rows supply trading tickers, issuer names and ISINs.
Source outages never silently turn a partial page into a smaller universe.
"""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
import os
import re
from tempfile import NamedTemporaryFile

import requests
from bs4 import BeautifulSoup

from ingestion.security_isin_sources import HEADERS, MAX_HTML, STOCK_PATTERN, STOCK_URLS
from ingestion.tick_size_sources import valid_isin

GPW_URL = STOCK_URLS["GPW"]
MIN_MAIN_MARKET_COMPANIES = 350
MAX_CACHE_AGE_DAYS = 7
FIELDS = ("symbol", "name", "isin", "source_url", "source_date")


def parse_gpw_universe(html: str) -> list[dict[str, str]]:
    """Extract unique verified identities from the exchange company listing.

    Yahoo-style names are chosen later using the repository's existing
    reviewed index aliases. No ticker is inferred from a company name.
    """
    found: dict[str, dict[str, str]] = {}
    isins: dict[str, str] = {}
    for raw_isin, raw_name, raw_ticker in STOCK_PATTERN.findall(html):
        ticker = raw_ticker.strip().upper()
        isin = raw_isin.strip().upper()
        if not re.fullmatch(r"[A-Z0-9]{1,14}", ticker):
            continue
        if not valid_isin(isin):
            raise ValueError(f"Invalid ISIN from GPW for {ticker}: {isin}")
        name = BeautifulSoup(raw_name, "html.parser").get_text(" ", strip=True)
        name = " ".join(name.split())
        if not name:
            raise ValueError(f"Missing issuer name for GPW ticker {ticker}")
        if ticker in found and found[ticker]["isin"] != isin:
            raise ValueError(f"GPW ticker {ticker} has conflicting ISINs")
        if isin in isins and isins[isin] != ticker:
            raise ValueError(f"GPW ISIN {isin} has conflicting ticker codes")
        isins[isin] = ticker
        found[ticker] = {"ticker": ticker, "name": name, "isin": isin}
    if not found:
        raise ValueError("GPW page contains no recognizable company rows; layout may have changed")
    return [found[key] for key in sorted(found)]


def load_reviewed_aliases(project_root: Path) -> dict[str, str]:
    """Use the already verified WIG20 GPW-ticker -> Yahoo-symbol crosswalk."""
    source = project_root / "data" / "wig20_gpw_official_sept2026.csv"
    if not source.is_file():
        return {}
    aliases: dict[str, str] = {}
    with source.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            ticker = (row.get("ticker") or "").strip().upper()
            symbol = (row.get("security_symbol") or "").strip().upper()
            if not ticker or not re.fullmatch(r"[A-Z0-9.\-]+\.WA", symbol):
                continue
            if ticker in aliases and aliases[ticker] != symbol:
                raise ValueError(f"Conflicting reviewed GPW alias for {ticker}")
            aliases[ticker] = symbol
    return aliases


def resolved_universe(
    stocks: list[dict[str, str]], *, project_root: Path, as_of: date
) -> list[dict[str, str]]:
    """Map GPW exchange trading codes to existing Ikaros stock symbols."""
    aliases = load_reviewed_aliases(project_root)
    results: list[dict[str, str]] = []
    seen_symbols: set[str] = set()
    for stock in stocks:
        ticker = stock["ticker"]
        symbol = aliases.get(ticker, f"{ticker}.WA")
        if symbol in seen_symbols:
            raise ValueError(f"Multiple GPW issuers mapped to {symbol}")
        seen_symbols.add(symbol)
        results.append(
            {
                "symbol": symbol,
                "name": stock["name"],
                "isin": stock["isin"],
                "source_url": GPW_URL,
                "source_date": as_of.isoformat(),
            }
        )
    return results


def _read_snapshot(path: Path, *, today: date, min_count: int) -> list[dict[str, str]]:
    if not path.is_file():
        raise FileNotFoundError(path)
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not set(FIELDS).issubset(reader.fieldnames or ()):
            raise ValueError("GPW cached snapshot schema is incomplete")
        records = list(reader)
    if len(records) < min_count:
        raise ValueError(f"GPW cached snapshot contains only {len(records)} companies")
    if len({r["symbol"] for r in records}) != len(records):
        raise ValueError("GPW cached snapshot contains duplicate symbols")
    for row in records:
        if row["source_url"] != GPW_URL or not valid_isin(row["isin"]):
            raise ValueError("GPW cached snapshot contains unverified identity")
        age = (today - date.fromisoformat(row["source_date"])).days
        if age < 0 or age > MAX_CACHE_AGE_DAYS:
            raise ValueError(f"GPW cached snapshot is stale ({age} days)")
    return records


def prepare_gpw_snapshot(
    *,
    project_root: Path,
    as_of: date | None = None,
    session: requests.Session | None = None,
    min_count: int = MIN_MAIN_MARKET_COMPANIES,
) -> tuple[Path, int, bool]:
    """Fetch, validate and atomically cache GPW stocks without a database lock.

    Returns (CSV path, number of companies, used_cached_copy). Cached fallback
    is permitted only for a recent previously validated source snapshot.
    """
    now = date.today()
    as_of = as_of or now
    path = project_root / "output" / "reference" / "gpw_main_market_universe.csv"
    try:
        session = session or requests.Session()
        response = session.get(GPW_URL, headers=HEADERS, timeout=(10, 40))
        response.raise_for_status()
        if len(response.content) > MAX_HTML:
            raise ValueError("GPW company listing is unexpectedly large")
        universe = parse_gpw_universe(response.content.decode("utf-8-sig", "replace"))
        if len(universe) < min_count:
            raise ValueError(
                f"Only {len(universe)} GPW companies detected; refusing partial universe"
            )
        rows = resolved_universe(universe, project_root=project_root, as_of=now)
    except (requests.RequestException, UnicodeError, ValueError) as exc:
        try:
            cached = _read_snapshot(path, today=now, min_count=min_count)
        except (OSError, ValueError) as stale:
            raise RuntimeError(
                f"GPW company listing unavailable or incomplete: {exc}. "
                f"No recent verified snapshot ({stale}). "
                "The Main Market universe was not modified."
            ) from exc
        return path, len(cached), True
    path.parent.mkdir(parents=True, exist_ok=True)
    # Never leave a partial CSV that bootstrap could accidentally read.
    temporary = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=path.parent,
            prefix=".gpw_universe_",
            suffix=".csv",
            delete=False,
        ) as handle:
            temporary = Path(handle.name)
            writer = csv.DictWriter(handle, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return path, len(rows), False
