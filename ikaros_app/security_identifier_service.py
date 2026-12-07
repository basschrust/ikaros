"""Application-level ISIN refresh; the CLI is intentionally kept small."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
from typing import Callable

from database.security_identifiers import (
    ensure_isin_columns,
    stock_inventory,
    derivative_inventory,
    reconcile,
    fx_pair_count,
)
from ingestion.security_isin_refresh import gather


def refresh(
    *,
    project_root: Path,
    config: dict,
    repository_factory: Callable,
    write: bool,
    offline: bool,
    as_of: date,
    kdpw_pdfs: tuple[str, ...] | None = None,
) -> int:
    """Fetch, match and persist known identities; return nonzero if incomplete.

    This is not a bond-registration job or FX-security conversion. Every
    update requires an existing instrument record and a verified source pair.
    """
    print(f"ISIN reference refresh: {'WRITE' if write else 'PLAN ONLY'} (as of {as_of})")
    try:
        entries, warnings = gather(
            root=project_root, network=not offline, as_of=as_of, contract_notices=kdpw_pdfs
        )
    except (ValueError, OSError) as exc:
        raise ValueError(f"Invalid reviewed ISIN source: {exc}") from exc
    for warning in warnings:
        print("SOURCE WARNING:", warning)
    with repository_factory(config) as repo:
        conn = repo.connection
        if write:
            ensure_isin_columns(conn)
        results = reconcile(conn, entries, write=write)
        inventory = stock_inventory(conn)
        contracts = derivative_inventory(conn)
        stock_by_key = {
            (x.venue, x.symbol): x
            for x in results
            if x.domain == "SECURITIES" and x.status in {"READY", "UNCHANGED"}
        }
        deriv_by_key = {
            x.symbol: x
            for x in results
            if x.domain == "DERIVATIVE_CONTRACTS" and x.status in {"READY", "UNCHANGED"}
        }
        report_rows = []
        for _aid, symbol, venue, isin, cls in inventory:
            offer = stock_by_key.get((venue.upper(), symbol.upper()))
            value = isin or (offer.isin if offer and not write else "")
            report_rows.append(
                (
                    "SECURITIES",
                    venue,
                    symbol,
                    cls,
                    value,
                    "STORED" if isin else ("PROPOSED" if offer and not write else "MISSING"),
                )
            )
        for code, venue, isin in contracts:
            offer = deriv_by_key.get(code.upper())
            value = isin or (offer.isin if offer and not write else "")
            report_rows.append(
                (
                    "DERIVATIVE_CONTRACTS",
                    venue or "",
                    code,
                    "derivative",
                    value,
                    "STORED" if isin else ("PROPOSED" if offer and not write else "MISSING"),
                )
            )
        fx_total = fx_pair_count(conn)
        print(f"FX pairs: {fx_total} (ISIN not applicable; currency-pair identifiers retained)")
        print(
            f"ISIN: sources={len(entries)} accepted={sum(r.status == 'READY' for r in results)} "
            f"unchanged={sum(r.status == 'UNCHANGED' for r in results)} "
            f"unregistered={sum(r.status == 'UNREGISTERED' for r in results)}"
        )
        for label, rows in (
            (
                "GPW stocks",
                [
                    x
                    for x in report_rows
                    if x[0] == "SECURITIES"
                    and x[1] == "GPW"
                    and x[3].lower() in ("stock", "equity")
                ],
            ),
            (
                "NC stocks",
                [
                    x
                    for x in report_rows
                    if x[0] == "SECURITIES" and x[1] == "NC" and x[3].lower() in ("stock", "equity")
                ],
            ),
            ("Bonds", [x for x in report_rows if x[0] == "SECURITIES" and x[3].lower() == "bond"]),
            (
                "GPW derivatives",
                [x for x in report_rows if x[0] == "DERIVATIVE_CONTRACTS" and x[1] in ("", "GPW")],
            ),
        ):
            print(f"  {label}: {sum(bool(x[4]) for x in rows)}/{len(rows)} with ISIN")

        out = project_root / "output" / "reference"
        out.mkdir(parents=True, exist_ok=True)
        coverage = out / "isin_coverage.csv"
        with coverage.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(("domain", "venue", "symbol", "instrument_class", "isin", "status"))
            writer.writerows(report_rows)
        print(f"Coverage report: {coverage}")

        source_report = out / "isin_source_matches.csv"
        source_dates = {
            (e.domain, e.venue, e.symbol, e.isin, e.source_url): e.source_date for e in entries
        }
        with source_report.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(
                (
                    "domain",
                    "venue",
                    "symbol",
                    "isin",
                    "status",
                    "details",
                    "source_url",
                    "source_date",
                )
            )
            for r in results:
                value = source_dates.get((r.domain, r.venue, r.symbol, r.isin, r.source))
                writer.writerow(
                    (
                        r.domain,
                        r.venue,
                        r.symbol,
                        r.isin,
                        r.status,
                        r.detail,
                        r.source,
                        value.isoformat() if value else "",
                    )
                )
        print(f"Source reconciliation: {source_report}")
        unresolved = [
            r
            for r in report_rows
            if not r[4]
            and (
                (
                    r[0] == "SECURITIES"
                    and r[1] in ("GPW", "NC")
                    and r[3].lower() in ("stock", "equity", "bond")
                )
                or (r[0] == "DERIVATIVE_CONTRACTS" and r[1] in ("", "GPW"))
            )
        ]
    if unresolved:
        print(
            f"INCOMPLETE: {len(unresolved)} registered securities/contracts "
            "still lack an ISIN; see coverage report"
        )
    if not entries:
        print("WARNING: No ISIN reference rows received. Existing identifiers unchanged.")
    return 1 if unresolved or not entries else 0
