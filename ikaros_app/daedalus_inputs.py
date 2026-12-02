"""Validate independently reviewed WIG20 reference CSVs (no database access)."""

from __future__ import annotations

import csv
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any


WEIGHT_FIELDS = {
    "as_of",
    "index_symbol",
    "ticker",
    "security_symbol",
    "weight_pct",
    "source",
    "source_url",
}
CONTRACT_FIELDS = {
    "contract_id",
    "symbol",
    "venue",
    "instrument_type",
    "underlying_symbol",
    "expiry_date",
    "currency",
    "multiplier",
    "strike",
    "option_side",
    "source",
}


def read_csv(*, path: Path, fields: set[str]) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or not fields.issubset(
            {x.strip().lower() for x in reader.fieldnames}
        ):
            raise ValueError(
                f"{path}: missing required CSV fields: "
                f"{sorted(fields - {x.strip().lower() for x in (reader.fieldnames or [])})}"
            )
        rows = [
            {str(k).strip().lower(): str(v or "").strip() for k, v in row.items()} for row in reader
        ]
    if not rows:
        raise ValueError(f"{path}: empty CSV")
    return rows


def positive_decimal(*, value: str, label: str) -> Decimal:
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid {label}: {value!r}") from exc
    if not number.is_finite() or number <= 0:
        raise ValueError(f"{label} must be strictly positive: {value!r}")
    return number


def validate_weights(*, rows: list[dict[str, str]]) -> tuple[date, list[dict[str, Any]]]:
    if len(rows) != 20:
        raise ValueError(f"Expected exactly 20 WIG20 constituents, got {len(rows)}")
    dates = {date.fromisoformat(row["as_of"]) for row in rows}
    if len(dates) != 1:
        raise ValueError("WIG20 CSV must contain exactly one effective date")
    result = []
    seen_symbols: set[str] = set()
    seen_tickers: set[str] = set()
    for row in rows:
        if row["index_symbol"] != "WIG20":
            raise ValueError("Only WIG20 is supported")
        symbol = row["security_symbol"].upper()
        ticker = row["ticker"].upper()
        if not symbol.endswith(".WA") or not ticker:
            raise ValueError(f"Invalid ticker/security_symbol: {ticker!r}/{symbol!r}")
        if symbol in seen_symbols or ticker in seen_tickers:
            raise ValueError("Duplicate WIG20 symbol or ticker")
        seen_symbols.add(symbol)
        seen_tickers.add(ticker)
        if not row["source"].strip() or not row["source_url"].startswith("https://"):
            raise ValueError("Official snapshot needs source and source_url")
        value = positive_decimal(value=row["weight_pct"], label="weight_pct")
        if value > 100:
            raise ValueError("Weight percentage exceeds 100")
        result.append(
            {
                "symbol": symbol,
                "weight": value / 100,
                "source": f"{row['source']} | {row['source_url']}",
            }
        )
    total = sum((item["weight"] for item in result), Decimal(0))
    if abs(total - Decimal(1)) > Decimal("0.002"):
        raise ValueError(f"WIG20 official weight total {total} is not approximately 1")
    if len({item["source"] for item in result}) != 1:
        raise ValueError("One snapshot must have one common source")
    return next(iter(dates)), result


def validate_contracts(*, rows: list[dict[str, str]]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in rows:
        cid = item["contract_id"].upper()
        if not cid or cid in seen:
            raise ValueError(f"Missing or duplicate contract ID: {cid!r}")
        seen.add(cid)
        kind = item["instrument_type"].upper()
        if kind not in {"FUTURE", "OPTION"}:
            raise ValueError(f"Invalid contract type {kind}")
        if item["symbol"].upper() != cid:
            raise ValueError(f"Contract {cid}: symbol must equal the verified contract ID")
        if item["underlying_symbol"].upper() != "WIG20":
            raise ValueError(f"Contract {cid}: only WIG20 supported")
        # This importer is specifically for GPW WIG20 contracts. Do not accept
        # an unknown venue or silently infer it from the symbol or underlying.
        venue = item.get("venue", "").upper().strip()
        if venue != "GPW":
            raise ValueError(f"Contract {cid}: reviewed WIG20 venue must be GPW, got {venue!r}")
        expiry = date.fromisoformat(item["expiry_date"])
        currency = item["currency"].upper()
        if currency != "PLN":
            raise ValueError(f"Contract {cid}: expected PLN currency")
        multiplier = positive_decimal(value=item["multiplier"], label="multiplier")
        if kind == "FUTURE" and multiplier != 20:
            raise ValueError(f"WIG20 future {cid}: expected 20 PLN/point")
        if kind == "OPTION" and multiplier != 10:
            raise ValueError(f"WIG20 option {cid}: expected 10 PLN/point")
        strike = positive_decimal(value=item["strike"], label="strike") if item["strike"] else None
        side = item["option_side"].upper() or None
        if kind == "OPTION" and (strike is None or side not in {"CALL", "PUT"}):
            raise ValueError(f"Option {cid} requires verified strike and CALL/PUT")
        if kind == "FUTURE" and (strike is not None or side is not None):
            raise ValueError(f"Future {cid} must not have strike or option side")
        if not item["source"].startswith("https://"):
            raise ValueError(f"Contract {cid} requires a verifiable source URL")
        result.append(
            {
                "contract_id": cid,
                "symbol": cid,
                "venue": venue,
                "instrument_type": kind,
                "underlying_symbol": "WIG20",
                "expiry_date": expiry,
                "currency": currency,
                "multiplier": multiplier,
                "strike": strike,
                "option_side": side,
                "source": item["source"],
            }
        )
    return result
