"""Stage authorized BOŚ/Bossa EOD futures; optionally invoke the independent promoter.

Example:
    python -m run.stage_bossa_eod --archive data/bossa/mstfut.zip \\
        --date 2026-11-27 --symbols FW20Z2620 FW20H2720 FW20M2720 --write --publish

Never downloads files, fabricates trades, or updates final prices directly.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from datetime import date
from pathlib import Path

from database.bossa_eod import register_futures
from database.candidate_stage_queries import store_market_candidate
from database.market_quote_pipeline import load_mappings, make_candidate, validate
from ingestion.market_quote_feeds import MarketCandle, bossa_archive_path
from providers.derivatives.bossa_eod import load_archive


def _candle(row: object) -> MarketCandle:
    return MarketCandle(
        row.day,
        row.open,
        row.high,
        row.low,
        row.close,
        row.volume,
        row.settlement,
        row.open_interest,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--archive", type=Path, help="Authorized local Bossa futures EOD ZIP/PRN/CSV"
    )
    parser.add_argument("--date", type=date.fromisoformat, help="One completed EOD session")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument(
        "--symbols", nargs="+", required=True, help="Exact registered GPW futures IDs"
    )
    parser.add_argument(
        "--write", action="store_true", help="Register BOŚ mapping and stage candidates"
    )
    parser.add_argument(
        "--publish", action="store_true", help="After staging, run independent promoter"
    )
    args = parser.parse_args(argv)
    if args.date:
        if args.start or args.end:
            parser.error("--date cannot be combined with --start/--end")
        start = end = args.date
    else:
        if not (args.start and args.end):
            parser.error("Supply --date or both --start and --end")
        start, end = args.start, args.end
    if start > end:
        parser.error("start is after end")
    if args.publish and not args.write:
        parser.error("--publish requires --write")
    symbols = tuple(dict.fromkeys(args.symbols))
    archive = args.archive or bossa_archive_path()
    if archive is None:
        parser.error("No BOŚ EOD file configured; use --archive or set IKAROS_BOSSA_EOD_ARCHIVE")
    try:
        daily = load_archive(archive)
    except (OSError, ValueError, UnicodeError) as exc:
        parser.error(str(exc))
    present: dict[str, list[MarketCandle]] = {}
    missing: list[str] = []
    for symbol in symbols:
        candles = [
            _candle(row)
            for day, row in sorted(daily.get(symbol, {}).items())
            if start <= day <= end
        ]
        if not candles:
            missing.append(symbol)
            continue
        for item in candles:
            status, reason = validate("DERIVATIVE", item)
            if status != "VALID":
                parser.error(f"BOŚ {symbol} {item.day}: {reason}")
        present[symbol] = candles
    print(
        f"BOŚ EOD {archive}: requested={len(symbols)} with_trades={len(present)} "
        f"observations={sum(map(len, present.values()))} missing={len(missing)}"
    )
    for symbol in missing:
        print(f"UNRESOLVED: {symbol} no verified traded candles in {start}..{end}")
    if not present:
        return 1
    from config.config import load_config
    from database.repositories.factory import repository_from_config

    cfg = load_config("database.yaml")
    backend = cfg.get("database", {}).get("driver", "").lower()
    if backend != "duckdb" and backend != "snowflake":
        parser.error("Select DuckDB or Snowflake backend")
    count = 0
    with repository_from_config(cfg) as repo:
        added_provider, added_mappings = register_futures(
            repo.connection, symbols=tuple(present), backend=backend, write=args.write
        )
        print(
            f"BOŚ provider plan: providers_to_add={added_provider} mappings_to_add={added_mappings}"
        )
        if args.write:
            mappings = load_mappings(
                repo.connection, "DERIVATIVE", symbols=tuple(present), backend=backend
            )
            for symbol, candles in present.items():
                bossa = [m for m in mappings[symbol] if m.provider_code == "BOSSA"]
                if len(bossa) != 1:
                    raise RuntimeError(f"Expected exactly one registered BOŚ alias for {symbol}")
                for candle in candles:
                    count += int(
                        store_market_candidate(
                            repo.connection,
                            kind="DERIVATIVE",
                            candidate=make_candidate("DERIVATIVE", bossa[0], candle),
                            backend=backend,
                        )
                    )
    if args.write:
        print(f"STAGED BOŚ DERIVATIVES: new_candidates={count} (authoritative prices untouched)")
        if args.publish:
            command = [
                sys.executable,
                "-m",
                "run.promote_candidates",
                "--dataset",
                "DERIVATIVES",
                "--start",
                start.isoformat(),
                "--end",
                end.isoformat(),
                "--symbols",
                *present,
                "--write",
            ]
            print("Starting independent promotion process...")
            if subprocess.call(command):
                return 1
    else:
        print("DRY RUN: No database writes performed")
    return 1 if missing else 0


if __name__ == "__main__":
    raise SystemExit(main())
