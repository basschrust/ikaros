"""Read available official identity sources and reviewed CSVs for registered assets."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

from ingestion.security_isin_sources import (
    Identity,
    download_stock_listings,
    download_kdpw_contracts,
    download_nc_classification,
)
from ingestion.tick_size_sources import valid_isin


def reviewed_csv(path: Path, *, domain: str) -> list[Identity]:
    if not path.is_file():
        return []
    found = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        for index, row in enumerate(csv.DictReader(handle), start=2):
            record = {str(k).strip().lower(): (v or "").strip().upper() for k, v in row.items()}
            isin = record.get("isin", "")
            if not valid_isin(isin):
                raise ValueError(f"Invalid ISIN in {path}, row {index}: {isin!r}")
            if domain == "DERIVATIVE_CONTRACTS":
                code = record.get("contract_id") or record.get("symbol") or ""
                venue = record.get("venue") or "GPW"
            else:
                code = record.get("symbol") or record.get("ticker") or ""
                venue = record.get("venue") or "GPW"
                if venue in {"GPW", "NC"} and "." not in code:
                    code += ".WA"
            if not code:
                raise ValueError(f"Missing instrument identifier in {path} row {index}")
            found.append(Identity(domain, venue, code, isin, path.resolve().as_uri(), date.today()))
    return found


def gather(
    *, root: Path, network: bool, as_of: date, contract_notices: tuple[str, ...] | None = None
) -> tuple[list[Identity], list[str]]:
    references = []
    warnings = []
    # Previously reviewed input is still accepted; it does not replace the DB master.
    references.extend(reviewed_csv(root / "data" / "security_isins.csv", domain="SECURITIES"))
    references.extend(reviewed_csv(root / "data" / "bond_isins.csv", domain="SECURITIES"))
    # The existing derivative registry CSV may include an optional reviewed ISIN.
    path = root / "data" / "derivative_contracts.csv"
    if path.exists():
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames and "isin" in {x.strip().lower() for x in reader.fieldnames}:
                references.extend(reviewed_csv(path, domain="DERIVATIVE_CONTRACTS"))
    if network:
        stocks, issues = download_stock_listings(as_of=as_of)
        references.extend(stocks)
        warnings.extend(issues)
        if not any(x.venue == "NC" for x in stocks):
            fallback, issues = download_nc_classification(as_of=as_of)
            references.extend(fallback)
            warnings.extend(issues)
        derivs, issues = download_kdpw_contracts(as_of=as_of, pdf_urls=contract_notices)
        references.extend(derivs)
        warnings.extend(issues)
    return references, warnings
