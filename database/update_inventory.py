"""Registered-instrument inventory queries for the daily Ikaros updater.

Return backend-neutral rows; job-planning dataclasses belong to ikaros_app.
The supported datasets and SQL are preserved from the pre-refactor updater.
"""

from __future__ import annotations

from contextlib import closing
from typing import Any


def inventory_rows(*, connection: Any, dataset: str) -> list[tuple[Any, ...]]:
    if dataset in {"GPW", "US", "PSE", "XETRA", "PARIS", "LSE", "BSE"}:
        sql = '''SELECT s."SYMBOL", MAX(TO_DATE(p."DATE"))
                 FROM "SECURITIES" s LEFT JOIN "PRICES" p ON p."SYMBOL"=s."SYMBOL"
                 WHERE s."VENUE"=%s
                 GROUP BY s."SYMBOL" ORDER BY s."SYMBOL"'''
        params = (dataset,)
    elif dataset == "FX":
        sql = '''SELECT c."SYMBOL", MAX(TO_DATE(r."DATE"))
                 FROM "CURRENCY_PAIRS" c LEFT JOIN "FX_RATES" r
                 ON r."CURRENCY_PAIR_ID"=c."CURRENCY_PAIR_ID"
                 WHERE c."IS_ACTIVE"=TRUE
                 GROUP BY c."SYMBOL" ORDER BY c."SYMBOL"'''
        params = ()
    elif dataset == "WIG20":
        sql = """SELECT 'WIG20', MAX(TO_DATE("DATE")) FROM "INDEX_PRICES"
                 WHERE "INDEX_SYMBOL"='WIG20' """
        params = ()
    elif dataset == "RATES":
        sql = '''SELECT s."SERIES_ID", MAX(o."DATE")
                 FROM "RATE_SERIES" s LEFT JOIN "RATE_OBSERVATIONS" o
                 ON s."SERIES_ID"=o."SERIES_ID" WHERE s."IS_ACTIVE"=TRUE
                 GROUP BY s."SERIES_ID" ORDER BY s."SERIES_ID"'''
        params = ()
    elif dataset in {"FW20", "DERIVATIVES"}:
        predicate = (
            """c."INSTRUMENT_TYPE"='FUTURE' AND c."UNDERLYING_SYMBOL"='WIG20' """
            if dataset == "FW20"
            else """c."INSTRUMENT_TYPE" IN ('FUTURE','OPTION') """
        )
        sql = (
            """SELECT c."CONTRACT_ID", MAX(TO_DATE(p."DATE")), c."EXPIRY_DATE"
               FROM "DERIVATIVE_CONTRACTS" c LEFT JOIN "DERIVATIVE_PRICES" p
               ON p."CONTRACT_ID"=c."CONTRACT_ID" WHERE """
            + predicate
            + '''GROUP BY c."CONTRACT_ID", c."EXPIRY_DATE" ORDER BY c."CONTRACT_ID"'''
        )
        params = ()
    else:
        raise ValueError(f"Unsupported dataset: {dataset}")
    with closing(connection.cursor()) as cur:
        cur.execute(sql, params) if params else cur.execute(sql)
        return list(cur.fetchall())
