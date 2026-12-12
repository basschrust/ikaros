"""Report one-year, per-stock GPW OHLCV readiness without DB writes."""

from __future__ import annotations

import csv
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from database.gpw_coverage import gpw_coverage_rows

MIN_YEAR_BARS = 235


def write_gpw_coverage(
    *, connection: Any, project_root: Path, target: date, recent_session: date
) -> tuple[Path, int, int]:
    rows = gpw_coverage_rows(connection=connection, target=target)
    output = project_root / "output" / "reference" / "gpw_ohlcv_coverage.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    ready = 0
    year_start = target - timedelta(days=365)
    with output.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            (
                "asset_id",
                "symbol",
                "isin",
                "first_bar",
                "last_bar",
                "year_bars",
                "complete_ohlcv",
                "status",
            )
        )
        for asset_id, symbol, isin, first, last, observed, complete in rows:
            ok = (
                first is not None
                and last is not None
                and first <= year_start + timedelta(days=7)
                and last >= recent_session
                and int(complete) >= MIN_YEAR_BARS
            )
            if ok:
                ready += 1
            writer.writerow(
                (
                    asset_id,
                    symbol,
                    isin or "",
                    first or "",
                    last or "",
                    observed or 0,
                    complete or 0,
                    "READY" if ok else "INCOMPLETE",
                )
            )
    return output, ready, len(rows)
