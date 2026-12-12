"""Short-lived DuckDB access for starter-data staging.

Read source mappings, CLOSE the repository while talking to external providers,
then open a new short transaction to persist each retrieved candidate batch.
The caller still runs promotion independently. No SQL in this module.

GPW and NewConnect use the same validated equity adapters, but their mappings
are explicitly scoped to their respective venues. Unsupported modes fail
rather than silently retaining a long database lock.
"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Callable, Sequence

from ingestion.candidate_stage_job import StageReport


def stage_without_long_lock(
    *,
    open_repository: Callable[[], Any],
    dataset: str,
    symbols: Sequence[str] | None,
    start: date,
    end: date,
    backend: str,
    write: bool,
) -> StageReport:
    """Fetch with no repository open, then commit a candidate batch.

    This is especially important on Windows, where a writer prevents Daedalus
    from obtaining its own read-only Ikaros source connection.
    """
    if start > end:
        raise ValueError("Invalid inclusive date range")
    if backend != "duckdb":
        raise ValueError("Unlocked staging is supported for local DuckDB only")
    if dataset in {"WIG20", "DERIVATIVES", "FW20"}:
        return _market(open_repository, dataset, symbols, start, end, backend, write)
    if dataset in {"GPW", "NC"}:
        return _equities(open_repository, dataset, symbols, start, end, backend, write)
    if dataset == "FX":
        return _fx(open_repository, symbols, start, end, backend, write)
    raise ValueError(f"Unlocked staging does not support dataset {dataset}")


def _market(
    open_repository: Callable[[], Any],
    dataset: str,
    symbols: Sequence[str] | None,
    start: date,
    end: date,
    backend: str,
    write: bool,
) -> StageReport:
    from database.market_quote_pipeline import load_mappings, make_candidate
    from database.candidate_stage_queries import store_market_candidate
    from ingestion.market_quote_feeds import default_feeds

    kind = "INDEX" if dataset == "WIG20" else "DERIVATIVE"
    with open_repository() as repo:
        catalog = load_mappings(repo.connection, kind, symbols=symbols, backend=backend)
    feeds = default_feeds(kind)
    observed = new = 0
    errors: list[str] = []
    for symbol, mappings in sorted(catalog.items()):
        for mapping in mappings:
            low, high = max(start, mapping.valid_from), min(end, mapping.valid_to or end)
            if low > high:
                continue
            source = feeds.get(mapping.provider_code)
            if source is None:
                errors.append(f"{symbol} {mapping.provider_code}: adapter unavailable")
                continue
            try:
                # No DuckDB connection exists anywhere in this network operation.
                candles = source.history(mapping.provider_symbol, low, high)
                if len({c.day for c in candles}) != len(candles):
                    raise ValueError("Duplicate source/session candles")
                if any(not low <= c.day <= high for c in candles):
                    raise ValueError("Out-of-window source session")
                candidates = [make_candidate(kind, mapping, c) for c in candles]
            except (RuntimeError, ValueError, TypeError, OSError, KeyError) as exc:
                errors.append(f"{symbol} {mapping.provider_code}: {exc}")
                continue
            observed += len(candidates)
            if write and candidates:
                with open_repository() as repo:
                    for candidate in candidates:
                        new += int(
                            store_market_candidate(
                                repo.connection, kind=kind, candidate=candidate, backend=backend
                            )
                        )
    return StageReport(len(catalog), observed, new, tuple(errors))


def _equities(
    open_repository: Callable[[], Any],
    venue: str,
    symbols: Sequence[str] | None,
    start: date,
    end: date,
    backend: str,
    write: bool,
) -> StageReport:
    from database.gpw_price_pipeline import load_mappings, make_candidate
    from database.candidate_stage_queries import store_equity_candidates
    from database.candidate_catalog import active_foreign_mappings
    from ingestion.gpw_provider_feeds import default_feeds

    with open_repository() as repo:
        if venue == "GPW":
            catalog = load_mappings(repo.connection, symbols=symbols)
        else:
            catalog = {}
            for mapping in active_foreign_mappings(repo.connection, venue="NC", symbols=symbols):
                catalog.setdefault(mapping.asset_id, []).append(mapping)
    feeds = default_feeds()
    observed = new = 0
    errors: list[str] = []
    for mappings in catalog.values():
        for mapping in mappings:
            low, high = max(start, mapping.valid_from), min(end, mapping.valid_to or end)
            if low > high:
                continue
            try:
                # External history is fetched only AFTER the repository was closed.
                rows = feeds[mapping.provider_code].history(mapping.provider_symbol, low, high)
                candidates = [
                    make_candidate(mapping, candle, positive_volume=True)
                    for candle in rows
                    if low <= candle.day <= high
                ]
            except (RuntimeError, ValueError, TypeError, OSError, KeyError) as exc:
                errors.append(f"{mapping.canonical_symbol} {mapping.provider_code}: {exc}")
                continue
            observed += len(candidates)
            if write and candidates:
                with open_repository() as repo:
                    new += store_equity_candidates(repo.connection, candidates, backend=backend)
    return StageReport(len(catalog), observed, new, tuple(errors))


def _fx(
    open_repository: Callable[[], Any],
    symbols: Sequence[str] | None,
    start: date,
    end: date,
    backend: str,
    write: bool,
) -> StageReport:
    import pandas as pd
    from database.candidate_catalog import fx_pairs
    from database.candidate_observations import Observation, stage
    from ikaros_app.update import YAHOO_FX
    from run.ingest_fx_rates import fetch_fx_history

    with open_repository() as repo:
        pairs = fx_pairs(repo.connection, symbols=symbols)
    # This route is for starter market OHLC. NBP reference mids have different
    # semantics and must remain on the existing candidate-first NBP path.
    unsupported = sorted(set(pairs) - set(YAHOO_FX))
    if unsupported:
        raise ValueError(
            "Unlocked starter FX staging requires Yahoo OHLC mappings, got: "
            + ", ".join(unsupported)
        )
    observed = new = 0
    errors: list[str] = []
    for symbol in pairs:
        try:
            df = fetch_fx_history(
                symbol,
                start_date=start.isoformat(),
                end_date=(end + timedelta(days=1)).isoformat(),
            )
            observations = []
            for row in df.itertuples(index=False):
                if not start <= row.date <= end:
                    continue

                def decimal(column: str) -> Decimal | None:
                    raw = getattr(row, column, None)
                    if raw is None or pd.isna(raw):
                        return None
                    return Decimal(str(raw)).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)

                volume = decimal("volume")
                amount = (
                    int(volume)
                    if volume is not None and volume == volume.to_integral_value()
                    else None
                )
                observations.append(
                    Observation(
                        "FX",
                        symbol,
                        row.date,
                        "YFINANCE",
                        ref_id=pairs[symbol],
                        open=decimal("open"),
                        high=decimal("high"),
                        low=decimal("low"),
                        close=decimal("close"),
                        volume=amount,
                    )
                )
        except (RuntimeError, ValueError, TypeError, OSError, KeyError) as exc:
            errors.append(f"{symbol} YFINANCE: {exc}")
            continue
        if write and observations:
            with open_repository() as repo:
                _count, added = stage(repo.connection, observations, backend=backend, write=True)
                new += added
        observed += len(observations)
    return StageReport(len(pairs), observed, new, tuple(errors))
