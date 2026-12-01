"""Read an operator-supplied BOŚ/Bossa EOD futures export; never synthesize trades.

The supported MetaStock-style CSV/PRN layout is:
    <TICKER>,<DTYYYYMMDD>,<OPEN>,<HIGH>,<LOW>,<CLOSE>,<VOL>

The archive is read locally; downloading/authentication and licensing remain the
operator's responsibility. The provider does not depend on Daedalus.
"""

from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from zipfile import BadZipFile, ZipFile

# Upper bounds prevent ZIP bombs and accidental processing of non-EOD datasets.
MAX_ARCHIVE_BYTES = 250 * 1024 * 1024
MAX_MEMBER_BYTES = 160 * 1024 * 1024
MAX_TOTAL_UNCOMPRESSED = 400 * 1024 * 1024
CANDIDATE_SUFFIXES = {".mst", ".prn", ".txt", ".csv", ".dat", ""}
FUTURE = re.compile(r"^F[A-Z0-9]{4,24}$")
HEADER_ALIASES = {
    "ticker": {"TICKER", "SYMBOL"},
    "date": {"DTYYYYMMDD", "DATE", "DATA", "DT"},
    "open": {"OPEN", "OTWARCIE"},
    "high": {"HIGH", "MAX"},
    "low": {"LOW", "MIN"},
    "close": {"CLOSE", "ZAMKNIECIE"},
    "volume": {"VOL", "VOLUME", "WOLUMEN"},
    "open_interest": {"OPENINT", "OPEN_INTEREST", "OPENINTEREST", "LOP"},
    "settlement": {"SETTLEMENT", "SETTLE", "ROZLICZENIOWY"},
}
REQUIRED = ("ticker", "date", "open", "high", "low", "close", "volume")


@dataclass(frozen=True)
class BossaEODRow:
    symbol: str
    day: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    settlement: Decimal | None = None
    open_interest: int | None = None


def _decimal(value: str, *, location: str) -> Decimal:
    value = value.strip().replace("\u00a0", "").replace(" ", "")
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal at {location}: {value!r}") from exc
    if not number.is_finite():
        raise ValueError(f"Non-finite decimal at {location}")
    return number


def _integer(value: str, *, location: str) -> int:
    number = _decimal(value, location=location)
    if number != number.to_integral_value() or number < 0 or number >= 10**38:
        raise ValueError(f"Invalid integer volume/open interest at {location}: {value!r}")
    return int(number)


def _date(value: str, *, location: str) -> date:
    raw = value.strip()
    try:
        if re.fullmatch(r"\d{8}", raw):
            return date(int(raw[:4]), int(raw[4:6]), int(raw[6:]))
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"Unsupported EOD date at {location}: {value!r}") from exc


def _normalized_header(value: str) -> str:
    return re.sub(r"[<>\s-]", "", value.strip().upper().lstrip("\ufeff"))


def _parse_file(stream: io.TextIOBase, *, label: str) -> list[BossaEODRow]:
    # BOŚ MetaStock exports use a comma delimiter; local analyst exports may
    # use a semicolon. Decimal values must still use dot notation.
    first = stream.readline()
    if not first.strip():
        raise ValueError(f"Empty BOŚ EOD member: {label}")
    delimiter = ";" if first.count(";") > first.count(",") else ","
    header = next(csv.reader([first], delimiter=delimiter))
    normalized = [_normalized_header(item) for item in header]
    columns: dict[str, int] = {}
    for key, aliases in HEADER_ALIASES.items():
        positions = [i for i, name in enumerate(normalized) if name in aliases]
        if len(positions) > 1:
            raise ValueError(f"Ambiguous {key} column in {label}")
        if positions:
            columns[key] = positions[0]
    missing = set(REQUIRED) - set(columns)
    if missing:
        raise ValueError(f"Not a BOŚ EOD OHLCV file ({label}): missing {sorted(missing)}")
    if len(set(columns.values())) != len(columns):
        raise ValueError(f"Duplicate BOŚ EOD column in {label}")

    records: list[BossaEODRow] = []
    for lineno, fields in enumerate(csv.reader(stream, delimiter=delimiter), start=2):
        if not fields or all(not x.strip() for x in fields):
            continue
        location = f"{label}:{lineno}"
        if len(fields) != len(header):
            raise ValueError(f"Incorrect column count at {location}")
        symbol = fields[columns["ticker"]].strip().upper()
        if not FUTURE.fullmatch(symbol):
            # The archive may contain continuous series, indices, and equity
            # instruments. Only exact futures IDs can enter this adapter.
            continue
        if "PER" in normalized:
            period = fields[normalized.index("PER")].strip().upper()
            if period not in ("D", "DAY", "DAILY"):
                continue
        dt = _date(fields[columns["date"]], location=location)
        prices = {
            name: _decimal(fields[columns[name]], location=f"{location} {name}")
            for name in ("open", "high", "low", "close")
        }
        volume = _integer(fields[columns["volume"]], location=f"{location} volume")
        # A zero-volume record is not proof of an executed OHLC candle. Do not
        # publish what may be a settlement/reference-only observation.
        if volume == 0:
            continue
        if (
            min(prices.values()) <= 0
            or prices["high"] < max(prices.values())
            or prices["low"] > min(prices.values())
        ):
            raise ValueError(f"Inconsistent OHLC at {location}")
        oi = (
            _integer(fields[columns["open_interest"]], location=f"{location} OI")
            if "open_interest" in columns and fields[columns["open_interest"]].strip()
            else None
        )
        settlement = (
            _decimal(fields[columns["settlement"]], location=f"{location} settle")
            if "settlement" in columns and fields[columns["settlement"]].strip()
            else None
        )
        if settlement is not None and settlement <= 0:
            raise ValueError(f"Invalid settlement at {location}")
        records.append(
            BossaEODRow(
                symbol, dt, **prices, volume=volume, settlement=settlement, open_interest=oi
            )
        )
    return records


def _read_archive(path: Path) -> dict[str, dict[date, BossaEODRow]]:
    if not path.is_file():
        raise FileNotFoundError(f"BOŚ futures EOD archive not found: {path}")
    if path.stat().st_size > MAX_ARCHIVE_BYTES:
        raise ValueError(f"BOŚ EOD archive too large: {path}")
    by_symbol: dict[str, dict[date, BossaEODRow]] = {}
    if path.suffix.lower() == ".zip":
        try:
            with ZipFile(path) as archive:
                members = [
                    m
                    for m in archive.infolist()
                    if not m.is_dir() and Path(m.filename).suffix.lower() in CANDIDATE_SUFFIXES
                ]
                if not members:
                    raise ValueError(f"No MetaStock data members in archive: {path}")
                if sum(m.file_size for m in members) > MAX_TOTAL_UNCOMPRESSED:
                    raise ValueError("BOŚ archive exceeds uncompressed size limit")
                for member in members:
                    if member.file_size > MAX_MEMBER_BYTES:
                        raise ValueError(f"BOŚ archive member too large: {member.filename}")
                    with (
                        archive.open(member) as binary,
                        io.TextIOWrapper(
                            binary, encoding="utf-8-sig", errors="strict", newline=""
                        ) as stream,
                    ):
                        _add(by_symbol, _parse_file(stream, label=member.filename))
        except BadZipFile as exc:
            raise ValueError(f"Invalid BOŚ ZIP archive: {path}") from exc
    else:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            _add(by_symbol, _parse_file(stream, label=path.name))
    if not by_symbol:
        raise ValueError(f"BOŚ EOD archive contains no traded exact futures contracts: {path}")
    return by_symbol


def _add(target: dict[str, dict[date, BossaEODRow]], rows: list[BossaEODRow]) -> None:
    for row in rows:
        current = target.setdefault(row.symbol, {})
        prior = current.get(row.day)
        if prior is not None and prior != row:
            raise ValueError(f"Conflicting BOŚ records for {row.symbol} {row.day}")
        current[row.day] = row


@lru_cache(maxsize=3)
def _cached(path: str, _size: int, _mtime: int) -> dict[str, dict[date, BossaEODRow]]:
    return _read_archive(Path(path))


def load_archive(path: Path) -> dict[str, dict[date, BossaEODRow]]:
    """Return exact-contract EOD rows, cached by file path, size and mtime."""
    resolved = path.expanduser().resolve()
    stat = resolved.stat()
    return _cached(str(resolved), stat.st_size, stat.st_mtime_ns)
