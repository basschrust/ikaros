"""Read-only GPW equity OHLCV coverage from authoritative accepted prices.

Database SQL stays in the database layer; no price adjustment or synthetic
candles are performed. Zero volume is permitted for a genuine no-trade bar.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any


def complete_ohlcv_count(*, connection: Any, symbol: str, start: date, end: date) -> int:
    """Count distinct sessions with complete accepted OHLCV for one GPW share."""
    row = connection.execute(
        """SELECT COUNT(DISTINCT CASE
              WHEN p."OPEN" IS NOT NULL AND p."HIGH" IS NOT NULL
               AND p."LOW" IS NOT NULL AND p."CLOSE" IS NOT NULL
               AND p."VOLUME" IS NOT NULL AND p."VOLUME" >= 0
              THEN CAST(p."DATE" AS DATE) END)
           FROM "PRICES" p
           JOIN "SECURITIES" s ON s."ASSET_ID"=p."ASSET_ID"
           WHERE s."VENUE"='GPW' AND s."SYMBOL"=?
             AND CAST(p."DATE" AS DATE) BETWEEN ? AND ?""",
        (symbol, start, end),
    ).fetchone()
    return int(row[0] or 0)


def gpw_coverage_rows(*, connection: Any, target: date) -> list[tuple]:
    """One query for all registered GPW shares; useful for a CSV audit report."""
    year_start = target - timedelta(days=365)
    rows = connection.execute(
        '''SELECT s."ASSET_ID",s."SYMBOL",s."ISIN",
                 MIN(CAST(p."DATE" AS DATE)) AS first_bar,
                 MAX(CAST(p."DATE" AS DATE)) AS latest_bar,
                 COUNT(DISTINCT CASE
                   WHEN CAST(p."DATE" AS DATE) BETWEEN ? AND ?
                   THEN CAST(p."DATE" AS DATE) END) AS year_bars,
                 COUNT(DISTINCT CASE
                   WHEN CAST(p."DATE" AS DATE) BETWEEN ? AND ?
                    AND p."OPEN" IS NOT NULL AND p."HIGH" IS NOT NULL
                    AND p."LOW" IS NOT NULL AND p."CLOSE" IS NOT NULL
                    AND p."VOLUME" IS NOT NULL AND p."VOLUME" >= 0
                   THEN CAST(p."DATE" AS DATE) END) AS complete_ohlcv
           FROM "SECURITIES" s
           LEFT JOIN "PRICES" p ON p."ASSET_ID"=s."ASSET_ID"
           WHERE s."VENUE"='GPW' AND COALESCE(s."IS_ACTIVE",TRUE)=TRUE
           GROUP BY s."ASSET_ID",s."SYMBOL",s."ISIN"
           ORDER BY s."SYMBOL"''',
        (year_start, target, year_start, target),
    ).fetchall()
    return list(rows)
