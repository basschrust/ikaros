"""FX provider adapter; the old direct-to-FX_RATES command is retired.

Use run.stage_candidates and run.promote_candidates (or run.update_all)
for database writes. The fetch functions remain for existing callers.
"""

from __future__ import annotations

import io
import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stderr, redirect_stdout

import pandas as pd
from openbb import obb
from openbb_core.provider.utils.errors import EmptyDataError

logger = logging.getLogger(__name__)
START_DATE = "2025-01-01"


# IKAROS_QUIET_FX_PROVIDER_V1
@contextmanager
def _quiet_yfinance() -> Iterator[None]:
    """Hide incidental vendor messages, not errors returned by the source adapter."""
    if os.getenv("IKAROS_VERBOSE") == "1":
        yield
        return
    names = ("yfinance", "openbb", "openbb_core", "openbb_yfinance")
    previous = [(logging.getLogger(name), logging.getLogger(name).level) for name in names]
    try:
        for log, _level in previous:
            log.setLevel(logging.CRITICAL + 1)
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            yield
    finally:
        for log, level in previous:
            log.setLevel(level)


def fetch_fx_history(
    symbol: str,
    start_date: str = START_DATE,
    end_date: str | None = None,
) -> pd.DataFrame:
    """Fetch daily FX OHLC from Yahoo/OpenBB, reporting empty results clearly."""
    try:
        with _quiet_yfinance():
            result = obb.currency.price.historical(
                symbol=symbol,
                start_date=start_date,
                end_date=end_date,
                interval="1d",
                provider="yfinance",
            )
    except EmptyDataError:
        raise RuntimeError(
            f"no FX quotes from Yahoo/OpenBB for {start_date}..{end_date or 'latest'}; "
            "source returned empty data (not proof of delisting)"
        ) from None
    df = result.to_dataframe().reset_index()
    if df.empty:
        raise RuntimeError(
            f"no FX quotes from Yahoo/OpenBB for {start_date}..{end_date or 'latest'}; "
            "source returned an empty data frame"
        )
    df.columns = [str(col).lower() for col in df.columns]
    if "date" not in df.columns:
        df = df.rename(columns={"index": "date"})
    required = ["date", "open", "high", "low", "close"]
    missing = set(required) - set(df.columns)
    if missing:
        raise ValueError(f"{symbol}: missing columns {sorted(missing)}")
    if "volume" not in df.columns:
        df["volume"] = pd.NA
    df["date"] = pd.to_datetime(df["date"]).dt.date
    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["symbol"] = symbol
    return (
        df[["symbol", "date", "open", "high", "low", "close", "volume"]]
        .sort_values("date")
        .reset_index(drop=True)
    )


def fetch_all_fx_history(
    ccy_pairs: pd.DataFrame,
    start_date: str = START_DATE,
    end_date: str | None = None,
) -> pd.DataFrame:
    frames = []
    for pair in ccy_pairs.itertuples(index=False):
        try:
            df = fetch_fx_history(symbol=pair.symbol, start_date=start_date, end_date=end_date)
            df["currency_pair_id"] = pair.currency_pair_id
            frames.append(df)
            logger.info("Fetched %s: %d rows", pair.symbol, len(df))
        except Exception as exc:
            logger.warning("FX source unavailable for %s: %s", pair.symbol, exc)
            logger.debug("FX provider traceback for %s", pair.symbol, exc_info=True)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def main() -> None:
    raise RuntimeError(
        "Legacy direct FX writer is retired. Use: "
        "python -m run.update_all --datasets FX --write, or stage/promote separately."
    )


if __name__ == "__main__":
    main()
