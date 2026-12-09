"""Official rate histories and provider catalog, usable without Snowflake imports.

The daily updater stages candidates via `ingestion.candidate_stage_job`; this
legacy direct-to-final write entrypoint is blocked by candidate guard.
Rates and bid/ask are fixed-point NUMBER(24,10), including temporary stages.
"""

from __future__ import annotations

import argparse
from datetime import date
import logging
from typing import Any

import requests
from ikaros_app.rates import RateSeries, RateObservation
from config.config import load_config
from database.repositories.factory import repository_from_config
from ikaros_app.operations import load_environment
from ikaros_app.rates import (
    ECBSpotYieldProvider,
    TreasuryYieldProvider,
    NYFedOvernightProvider,
    selected_sources,
)
from ikaros_app.rates_international import (
    BoERatesProvider,
    ECBESTRProvider,
    SNBPolicyProvider,
    configured_series as international_series,
)
from ikaros_app.rates_central_europe import (
    NBPPolicyProvider,
    CNBPolicyProvider,
    MNBPolicyProvider,
    configured_series as central_europe_series,
)
from ikaros_app.rates_government import (
    BoEGiltYieldProvider,
    EurostatGovYieldProvider,
    configured_series as government_series,
)
from ikaros_app.rates_swiss_government import (
    SNBGovernmentYieldProvider,
    configured_series as swiss_government_series,
)
from ikaros_app.rates_us_extended import (
    TreasuryRealYieldProvider,
    TreasuryBillYieldProvider,
    configured_series as extended_us_series,
)

LOG = logging.getLogger(__name__)

SCHEMA_DDL = (
    """CREATE TABLE IF NOT EXISTS "RATE_SERIES" (
       "SERIES_ID" VARCHAR, "CURRENCY" VARCHAR, "SOURCE" VARCHAR,
       "CURVE_TYPE" VARCHAR, "TENOR" VARCHAR, "SOURCE_KEY" VARCHAR,
       "COMPOUNDING" VARCHAR, "DAY_COUNT" VARCHAR,
       "IS_ACTIVE" BOOLEAN DEFAULT TRUE,
       "CREATED_AT" TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP())""",
    """CREATE TABLE IF NOT EXISTS "RATE_OBSERVATIONS" (
       "SERIES_ID" VARCHAR, "DATE" DATE, "RATE" NUMBER(24,10),
       "SOURCE" VARCHAR, "BID" NUMBER(24,10), "ASK" NUMBER(24,10),
       "INGESTED_AT" TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP())""",
)


def persist(
    connection: Any,
    series: dict[str, RateSeries],
    observations: list[RateObservation],
) -> int:
    """Legacy write path; candidate guard blocks final table DML."""
    if not observations:
        return 0
    with connection.cursor() as cur:
        for ddl in SCHEMA_DDL:
            cur.execute(ddl)
        cur.execute('ALTER TABLE "RATE_OBSERVATIONS" ADD COLUMN IF NOT EXISTS "BID" NUMBER(24,10)')
        cur.execute('ALTER TABLE "RATE_OBSERVATIONS" ADD COLUMN IF NOT EXISTS "ASK" NUMBER(24,10)')
        cur.execute("""CREATE TEMP TABLE IF NOT EXISTS "IKAROS_RATE_STAGE" (
            "SERIES_ID" VARCHAR, "DATE" DATE, "RATE" NUMBER(24,10), "SOURCE" VARCHAR,
            "BID" NUMBER(24,10), "ASK" NUMBER(24,10))""")
        try:
            cur.execute("BEGIN")
            for spec in series.values():
                cur.execute(
                    """SELECT "CURRENCY", "SOURCE", "CURVE_TYPE", "TENOR",
                    "SOURCE_KEY", "COMPOUNDING", "DAY_COUNT"
                    FROM "RATE_SERIES" WHERE "SERIES_ID"=%s""",
                    (spec.series_id,),
                )
                rows = cur.fetchall()
                expected = (
                    spec.currency,
                    spec.source,
                    spec.curve_type,
                    spec.tenor,
                    spec.source_key,
                    spec.compounding,
                    spec.day_count,
                )
                if len(rows) > 1 or (rows and tuple(rows[0]) != expected):
                    raise ValueError(f"Conflicting RATE_SERIES definition: {spec.series_id}")
                if not rows:
                    cur.execute(
                        """INSERT INTO "RATE_SERIES"
                        ("SERIES_ID","CURRENCY","SOURCE","CURVE_TYPE","TENOR",
                         "SOURCE_KEY","COMPOUNDING","DAY_COUNT")
                         VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (spec.series_id, *expected),
                    )
            cur.execute('DELETE FROM "IKAROS_RATE_STAGE"')
            cur.executemany(
                """INSERT INTO "IKAROS_RATE_STAGE"
                ("SERIES_ID","DATE","RATE","SOURCE","BID","ASK")
                VALUES (%s,TO_DATE(%s),%s,%s,%s,%s)""",
                [
                    (
                        r.series_id,
                        r.day.isoformat(),
                        r.rate,
                        series[r.series_id].source,
                        getattr(r, "bid", None),
                        getattr(r, "ask", None),
                    )
                    for r in observations
                ],
            )
            cur.execute("""SELECT COUNT(*) FROM "IKAROS_RATE_STAGE" s
                JOIN "RATE_OBSERVATIONS" t ON t."SERIES_ID"=s."SERIES_ID"
                AND t."DATE"=s."DATE"
                WHERE t."SOURCE"<>s."SOURCE" OR t."SOURCE" IS NULL""")
            if cur.fetchone()[0]:
                raise ValueError("Conflicting rate observation source; refusing overwrite")
            cur.execute("""MERGE INTO "RATE_OBSERVATIONS" t USING "IKAROS_RATE_STAGE" s
                ON t."SERIES_ID"=s."SERIES_ID" AND t."DATE"=s."DATE"
                WHEN MATCHED THEN UPDATE SET t."RATE"=s."RATE",
                    t."BID"=s."BID", t."ASK"=s."ASK",
                    t."INGESTED_AT"=CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT ("SERIES_ID","DATE","RATE","SOURCE","BID","ASK")
                    VALUES (s."SERIES_ID",s."DATE",s."RATE",s."SOURCE",s."BID",s."ASK")""")
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise
    return len(observations)


def select_series(
    series_ids: list[str] | None,
) -> tuple[dict[str, RateSeries], set[str]]:
    """Combine catalogs while refusing collisions and unknown series."""
    existing, _ = selected_sources(None)
    extended = international_series()
    overlap = set(existing) & set(extended)
    if overlap:
        raise ValueError(f"Duplicate configured rate IDs: {sorted(overlap)}")
    central = central_europe_series()
    overlap = (set(existing) | set(extended)) & set(central)
    if overlap:
        raise ValueError(f"Duplicate configured rate IDs: {sorted(overlap)}")
    government = government_series()
    overlap = (set(existing) | set(extended) | set(central)) & set(government)
    if overlap:
        raise ValueError(f"Duplicate configured government yield series IDs: {sorted(overlap)}")
    swiss = swiss_government_series()
    overlap = (set(existing) | set(extended) | set(central) | set(government)) & set(swiss)
    if overlap:
        raise ValueError(f"Duplicate Swiss government series IDs: {sorted(overlap)}")
    us_extended = extended_us_series()
    overlap = (set(existing) | set(extended) | set(central) | set(government) | set(swiss)) & set(
        us_extended
    )
    if overlap:
        raise ValueError(f"Duplicate extended US series IDs: {sorted(overlap)}")
    # Official POLSTR family; independent URLs produce competing source candidates.
    from ikaros_app.polstr_sources import configured_series as polstr_series

    official_pln = polstr_series()
    catalog = {**existing, **extended, **central, **government, **swiss, **us_extended}
    overlap = set(catalog) & set(official_pln)
    if overlap:
        raise ValueError(f"Duplicate POLSTR series IDs: {sorted(overlap)}")
    catalog.update(official_pln)
    wanted = set(series_ids) if series_ids is not None else set(catalog)
    unknown = wanted - set(catalog)
    if unknown:
        raise ValueError(f"Unknown rate series: {', '.join(sorted(unknown))}")
    selected = {s: catalog[s] for s in sorted(wanted)}
    return selected, {r.source for r in selected.values()}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p.add_argument("--series", nargs="+", help="Subset of configured rate-series IDs")
    p.add_argument("--write", action="store_true", help="Legacy direct final-table write")
    args = p.parse_args()
    if args.start > args.end:
        p.error("--start must not follow --end")
    selected, sources = select_series(args.series)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    all_observations = []
    with requests.Session() as session:
        session.headers.update({"User-Agent": "IkarosMarketData/1.0"})
        for provider in (
            TreasuryYieldProvider(),
            ECBSpotYieldProvider(),
            NYFedOvernightProvider(),
            BoERatesProvider(),
            ECBESTRProvider(),
            SNBPolicyProvider(),
            NBPPolicyProvider(),
            CNBPolicyProvider(),
            MNBPolicyProvider(),
            BoEGiltYieldProvider(),
            EurostatGovYieldProvider(),
            SNBGovernmentYieldProvider(),
            TreasuryRealYieldProvider(),
            TreasuryBillYieldProvider(),
        ):
            if provider.source not in sources:
                continue
            values = provider.history(session, args.start, args.end)
            chosen = [r for r in values if r.series_id in selected]
            if len({(r.series_id, r.day) for r in chosen}) != len(chosen):
                raise ValueError(f"Duplicate {provider.source} series/date observations")
            all_observations.extend(chosen)
            LOG.info(
                "%s observations=%d series=%d",
                provider.source,
                len(chosen),
                len({r.series_id for r in chosen}),
            )
    LOG.info("Rates observations=%d write=%s", len(all_observations), args.write)
    if not args.write or not all_observations:
        return
    load_environment()
    config = load_config("database.yaml")
    if config.get("database", {}).get("driver", "").lower() != "snowflake":
        p.error("Legacy direct writer requires Snowflake; use run.stage_candidates for local mode")
    with repository_from_config(config) as repo:
        count = persist(repo.connection, selected, all_observations)
    LOG.info("MERGED %d rate observations", count)


if __name__ == "__main__":
    main()
