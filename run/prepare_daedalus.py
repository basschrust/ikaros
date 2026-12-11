"""Prepare registered Ikaros market datasets for local Daedalus simulations."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

LOOKBACK = 252
FINANCING_SCENARIOS = frozenset({"wig20", "gpw", "newconnect", "whole_universe"})
# Scenario names are intentionally distinct from the ingestion-domain names.
# The last scenario expands automatically when a supported equity venue is added.
SCENARIOS = {
    "wig20": ("WIG20 constituents, index, GPW derivatives and essential FX", "wig20"),
    "gpw": ("All registered GPW equities, WIG20 index and GPW derivatives", "gpw"),
    "newconnect": ("All registered NewConnect equities only", "newconnect"),
    "fx": ("All active, registered currency pairs", "fx"),
    "whole_universe": ("All registered equities, index, FX and derivatives", "whole_universe"),
}


def default_market_dir(*, root: Path) -> Path:
    siblings = [
        p
        for p in root.parent.iterdir()
        if p.is_dir()
        and p.name.lower()
        in {
            "daedalus",
            "pymarketsim",
            "daedalus-master",
            "daedalus-main",
            "pymarketsim-master",
            "pymarketsim-main",
        }
        and (p / "input" / "wig20.yaml").is_file()
    ]
    if len(siblings) == 1:
        return siblings[0] / "input" / "market_data"
    return root / "output" / "market_data"


def configure(*, root: Path, market_dir: Path | None, persist: bool = True) -> Path:
    from dotenv import load_dotenv

    load_dotenv(root / ".env", override=False)
    if os.getenv("IKAROS_DB_DRIVER", "duckdb").lower() != "duckdb":
        raise ValueError("Local setup requires IKAROS_DB_DRIVER=duckdb; cloud settings untouched")
    configured = os.getenv("IKAROS_MARKET_DATA_DIR")
    directory = market_dir or (Path(configured) if configured else default_market_dir(root=root))
    directory = directory.expanduser()
    if not directory.is_absolute():
        directory = root / directory
    directory = directory.resolve()
    if market_dir is not None and configured:
        old = Path(configured).expanduser()
        if not old.is_absolute():
            old = root / old
        if old.resolve() != directory:
            raise ValueError("Existing market-data path differs; edit .env before changing it")
    os.environ["IKAROS_DB_DRIVER"] = "duckdb"
    os.environ["IKAROS_MARKET_DATA_DIR"] = str(directory)
    env = root / ".env"
    if not persist:
        return directory
    if not env.exists():
        with env.open("x", encoding="utf-8") as handle:
            handle.write(
                f'IKAROS_DB_DRIVER=duckdb\nIKAROS_MARKET_DATA_DIR="{directory.as_posix()}"\n'
            )
    elif not configured:
        with env.open("a", encoding="utf-8") as handle:
            handle.write(f'\nIKAROS_MARKET_DATA_DIR="{directory.as_posix()}"\n')
    return directory


def missing_ranges(*, missing: set[date]) -> list[tuple[date, date]]:
    ranges: list[tuple[date, date]] = []
    for day in sorted(missing):
        if ranges and (day - ranges[-1][1]).days <= 4:
            ranges[-1] = (ranges[-1][0], day)
        else:
            ranges.append((day, day))
    return ranges


def dataset_error(*, value: str) -> str:
    options = "\n".join(f"  {key:<17} {description}" for key, (description, _) in SCENARIOS.items())
    return (
        f"Unknown dataset: {value!r}\n\n"
        "Usage: uv run python -m run.prepare_daedalus --dataset DATASET\n"
        "       uv run python -m run.prepare_daedalus  # default: wig20\n\n"
        f"Available datasets:\n{options}\n"
    )


def ensure_dataset_registry(*, connection: Any) -> None:
    """Idempotent local registry; does not modify existing scenario rows."""
    connection.execute(
        'CREATE TABLE IF NOT EXISTS "IKAROS_DATASETS" ('
        '"DATASET" VARCHAR PRIMARY KEY, "DESCRIPTION" VARCHAR NOT NULL, '
        '"SELECTION_RULE" VARCHAR NOT NULL, "IS_ACTIVE" BOOLEAN NOT NULL DEFAULT TRUE)'
    )
    for name, (description, rule) in SCENARIOS.items():
        connection.execute(
            'INSERT INTO "IKAROS_DATASETS" ("DATASET", "DESCRIPTION", "SELECTION_RULE") '
            "SELECT ?, ?, ? WHERE NOT EXISTS ("
            'SELECT 1 FROM "IKAROS_DATASETS" WHERE "DATASET"=?)',
            (name, description, rule, name),
        )


def select_instruments(
    *, connection: Any, scenario: str, wig20: tuple[str, ...], target: date
) -> dict[str, tuple[str, ...]]:
    """Resolve symbols from the authoritative reference catalog, not a hardcoded inventory."""
    from database.local_backfill_catalog import EQUITY_VENUES, registered_instruments

    if scenario == "wig20":
        equity_venues = ()
    elif scenario == "gpw":
        equity_venues = ("GPW",)
    elif scenario == "newconnect":
        equity_venues = ("NC",)
    elif scenario == "whole_universe":
        equity_venues = tuple(sorted(EQUITY_VENUES))
    else:
        equity_venues = ()
    chosen: dict[str, tuple[str, ...]] = {}
    if scenario in {"wig20", "gpw", "newconnect", "whole_universe"}:
        if scenario != "newconnect":
            chosen["WIG20"] = ("WIG20",)
        if scenario == "wig20":
            chosen["GPW"] = wig20
        else:
            for venue in equity_venues:
                chosen[venue] = tuple(
                    x.symbol for x in registered_instruments(connection=connection, dataset=venue)
                )
    if scenario == "wig20":
        # Preserve the previous starter contract and its cheap two-pair FX preparation.
        chosen["FX"] = ("EURPLN=X", "USDPLN=X")
    elif scenario in {"fx", "whole_universe"}:
        chosen["FX"] = tuple(
            x.symbol for x in registered_instruments(connection=connection, dataset="FX")
        )
    if scenario in {"wig20", "gpw", "whole_universe"}:
        if scenario == "wig20":
            # Preserve starter behaviour even before provider mappings are installed.
            allowed = {
                str(row[0])
                for row in connection.execute(
                    'SELECT "CONTRACT_ID" FROM "DERIVATIVE_CONTRACTS" '
                    'WHERE "UNDERLYING_SYMBOL"=? AND "EXPIRY_DATE">?',
                    ("WIG20", target),
                ).fetchall()
            }
        else:
            contracts = registered_instruments(connection=connection, dataset="DERIVATIVES")
            allowed = {x.symbol for x in contracts if x.expiry is not None and x.expiry > target}
        if scenario == "gpw":
            rows = connection.execute(
                'SELECT "CONTRACT_ID" FROM "DERIVATIVE_CONTRACTS" '
                'WHERE "UNDERLYING_SYMBOL"=? AND "EXPIRY_DATE">?',
                ("WIG20", target),
            ).fetchall()
            allowed &= {str(row[0]) for row in rows}
        chosen["DERIVATIVES"] = tuple(sorted(allowed))
    return chosen


def market_checks(
    *, connection: Any, selected: dict[str, tuple[str, ...]], target: date, recent: tuple[date, ...]
) -> list[str]:
    """Common reference-price check; WIG20 also has its stricter legacy readiness check."""
    from database.daedalus_readiness import price_dates

    issues = []
    for dataset, symbols in selected.items():
        if not symbols:
            issues.append(f"{dataset}: no registered instruments")
            continue
        for symbol in symbols:
            dates = price_dates(
                connection=connection,
                dataset="GPW" if dataset not in {"DERIVATIVES", "FX", "WIG20"} else dataset,
                symbol=symbol,
                target=target,
            )
            if not dates:
                issues.append(f"{dataset} {symbol}: no accepted historical closes")
            elif dataset == "GPW" and "GPW" in selected:
                # A stock with 252 ancient candles must not be considered ready
                # for a fresh one-year research dataset. New IPOs and illiquid
                # names are reported as incomplete, never padded with fake bars.
                first = min(dates)
                last = max(dates)
                year_start = target - timedelta(days=365)
                recent_candles = sum(year_start <= day <= target for day in dates)
                if first > year_start + timedelta(days=7):
                    issues.append(
                        f"GPW {symbol}: history begins {first}; one-year span starts {year_start}"
                    )
                elif last < recent[-min(3, len(recent))]:
                    issues.append(f"GPW {symbol}: latest candle {last} is stale")
                elif recent_candles < 235:
                    issues.append(
                        f"GPW {symbol}: only {recent_candles} daily bars in past year "
                        "(235 minimum for research coverage)"
                    )
                else:
                    from database.gpw_coverage import complete_ohlcv_count

                    completed = complete_ohlcv_count(
                        connection=connection, symbol=symbol, start=year_start, end=target
                    )
                    if completed < 235:
                        issues.append(
                            f"GPW {symbol}: only {completed} complete OHLCV bars "
                            "in the past year (235 required)"
                        )
            elif dataset != "DERIVATIVES" and dataset != "FX" and len(dates) < LOOKBACK:
                issues.append(f"{dataset} {symbol}: only {len(dates)}/{LOOKBACK} closes")
            elif dataset == "FX" and max(dates) < recent[-min(3, len(recent))]:
                issues.append(f"FX {symbol}: missing recent quote")
    return issues


def newconnect_readiness(
    *,
    connection: Any,
    symbols: tuple[str, ...],
    target: date,
    minimum_history_sessions: int = 30,
) -> tuple[list[str], list[str]]:
    """Judge NC as a sparse-trading venue, not a fully daily-traded GPW index.

    Compatible with Daedalus's NewConnect scenario: individual missing sessions
    are legal; require enough real history and a trade within the last 14 days.
    At least one eligible security must trade on the requested target date to
    advertise that date as the local historical cutoff. No candles are filled.
    """
    from database.daedalus_readiness import price_dates

    if not symbols:
        return ["NC: no registered active stocks with provider mappings"], []
    eligible = 0
    latest: date | None = None
    missing: list[str] = []
    for symbol in symbols:
        dates = price_dates(connection=connection, dataset="GPW", symbol=symbol, target=target)
        last = max(dates) if dates else None
        if len(dates) < minimum_history_sessions:
            missing.append(f"{symbol}: {len(dates)}/{minimum_history_sessions} historical closes")
        elif last is None or last < target - timedelta(days=14):
            missing.append(f"{symbol}: last close {last} is stale")
        else:
            eligible += 1
            latest = max(latest, last) if latest is not None else last
    print(
        f"NC coverage: {eligible}/{len(symbols)} eligible "
        f"(at least {minimum_history_sessions} actual closes, last <=14d old); "
        f"latest eligible close={latest}; excluded={len(missing)}"
    )
    problems = []
    if not eligible:
        problems.append("NC: no stocks with sufficient valid historical prices")
    elif latest != target:
        problems.append(
            f"NC: latest eligible close {latest}, requested cutoff {target}; "
            "no eligible stock traded on target session"
        )
    return problems, missing


def report_newconnect(*, problems: list[str], excluded: list[str], status: int) -> int:
    """Incomplete individual NC histories are exclusions, not scenario failures."""
    for item in excluded[:15]:
        print(f"NC EXCLUDED: {item}")
    if len(excluded) > 15:
        print(f"NC EXCLUDED: {len(excluded) - 15} more (see source data for coverage)")
    if status:
        print("WARNING: Some NC ingestion source jobs failed; accepted prices were kept.")
    if problems:
        for item in problems:
            print(f"MISSING: {item}")
        print("NOT READY: NewConnect has no valid data for the required historical cutoff.")
        return 1
    print("LOCAL NEWCONNECT CHECK PASSED (sparse histories permitted).")
    return 0


def financing_series() -> tuple[str, ...]:
    """Use the authoritative POLSTR catalog, not separate scenario configuration."""
    from ikaros_app.polstr_sources import SERIES

    return tuple(sorted(details[0] for details in SERIES.values()))


def financing_issues(*, connection: Any, target: date) -> list[str]:
    """Use the database-side curve readiness query."""
    from database.pln_curve import curve_readiness

    return curve_readiness(connection, as_of=target)


def store_financing_history(*, connection: Any, start: date, target: date) -> tuple[int, int]:
    """Store point-in-time weekday curves. Never synthesize missing rate observations."""
    from database.pln_curve import store_curve

    built = unavailable = 0
    day = start
    while day <= target:
        if day.weekday() < 5:
            try:
                count, _quality = store_curve(connection, as_of=day)
            except ValueError as exc:
                if "No recent official POLSTR overnight fixing" not in str(exc):
                    raise
                unavailable += 1
            else:
                built += int(count > 0)
        day += timedelta(days=1)
    print(
        f"PLN financing history: {built} new snapshots, {unavailable} days without a recent fixing"
    )
    issues = financing_issues(connection=connection, target=target)
    if issues:
        raise ValueError("; ".join(issues))
    return built, unavailable


def prepare_financing(
    *,
    start: date,
    target: date,
    project_root: Path,
    settings: dict,
    open_repository: Any,
    execute_jobs: Any,
    backfill_job: Any,
    verbose: bool,
    worker_timeout: int,
) -> tuple[int, list[str]]:
    """Use the existing candidate-first RATES worker and dated curve repository."""
    print(f"Preparing PLN financing: POLSTR ON/1M/3M/6M through {target} (1Y proxy)")
    status = execute_jobs(
        jobs=[backfill_job("RATES", start, target, financing_series())],
        project_root=project_root,
        write=True,
        fail_fast=False,
        quiet=not verbose,
        release_db_during_fetch=False,
        worker_timeout_seconds=worker_timeout,
    )
    problems = ["PLN financing: POLSTR rate ingestion failed"] if status else []
    try:
        with open_repository(settings) as repo:
            store_financing_history(connection=repo.connection, start=start, target=target)
    except ValueError as exc:
        problems.append(f"PLN financing: {exc}")
    return status, problems


def report(*, problems: list[str], status: int, dataset: str = "wig20") -> int:
    if problems or status:
        for problem in problems:
            print(f"MISSING: {problem}")
        if status:
            print("One or more source jobs failed. Existing accepted prices were kept.")
        print("NOT READY: rerun setup after resolving the reported issues.")
        return 1
    print(f"LOCAL {dataset.upper()} CHECK PASSED. Run Daedalus's own preparation/validation next.")
    return 0


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dataset",
        default="wig20",
        metavar="DATASET",
        help="Preparation scenario (default: wig20)",
    )
    parser.add_argument("--market-data-dir", type=Path)
    parser.add_argument("--through", type=date.fromisoformat)
    parser.add_argument(
        "--start", type=date.fromisoformat, help="History start (default 450 days before target)"
    )
    parser.add_argument("--reference-only", action="store_true", help="Seed reference data only")
    parser.add_argument(
        "--check-only", action="store_true", help="Inspect existing data without writing"
    )
    parser.add_argument("--verbose", action="store_true", help="Print provider diagnostics")
    parser.add_argument(
        "--option-limit",
        type=int,
        default=None,
        help="Maximum unready options (default 24 for wig20; all for other datasets; 0 skips)",
    )
    parser.add_argument(
        "--worker-timeout", type=int, default=180, help="Seconds per source worker (0 disables)"
    )
    args = parser.parse_args(argv)
    if args.dataset not in SCENARIOS:
        parser.exit(2, dataset_error(value=args.dataset))
    if (args.option_limit is not None and args.option_limit < 0) or args.worker_timeout < 0:
        parser.error("--option-limit and --worker-timeout must be >=0")
    if args.check_only and args.reference_only:
        parser.error("Choose only one of --check-only and --reference-only")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    from config.config import PROJECT_ROOT, load_config
    from database.daedalus_readiness import check_file, price_dates
    from database.repositories.factory import repository_from_config
    from ikaros_app.update import yesterday_warsaw
    from run.ingest_gpw_prices import last_gpw_sessions
    from run.backfill_local import BackfillJob, date_windows, execute_jobs

    try:
        through = args.through or yesterday_warsaw()
        if through > yesterday_warsaw():
            raise ValueError("Choose a completed date (through yesterday in Warsaw)")
        recent = tuple(last_gpw_sessions(through, 20))
        target = recent[-1]
        start = args.start or target - timedelta(days=450)
        if start > target:
            raise ValueError("History start is after the last completed GPW session")
        directory = configure(
            root=PROJECT_ROOT, market_dir=args.market_data_dir, persist=not args.check_only
        )
        db_path = directory / "ikaros.duckdb"
        print(
            f"Dataset: {args.dataset}\nMarket data: {db_path}\nTarget GPW session: {target}",
            flush=True,
        )
        if args.check_only:
            if not db_path.is_file():
                raise ValueError("Market database does not exist. Run setup-ikaros.cmd first.")
            if args.dataset == "wig20":
                problems = check_file(path=db_path, target=target, recent_sessions=recent)
            else:
                import duckdb

                with duckdb.connect(str(db_path), read_only=True) as conn:
                    selected = select_instruments(
                        connection=conn, scenario=args.dataset, wig20=(), target=target
                    )
                    if args.dataset == "newconnect":
                        problems, excluded = newconnect_readiness(
                            connection=conn, symbols=selected.get("NC", ()), target=target
                        )
                    else:
                        problems = market_checks(
                            connection=conn, selected=selected, target=target, recent=recent
                        )
            if args.dataset in FINANCING_SCENARIOS:
                import duckdb

                with duckdb.connect(str(db_path), read_only=True) as conn:
                    problems.extend(financing_issues(connection=conn, target=target))
            if args.dataset == "newconnect":
                return report_newconnect(problems=problems, excluded=excluded, status=0)
            return report(problems=problems, status=0, dataset=args.dataset)
        from database.daedalus_starter import seed
        from database.local_bootstrap import bootstrap

        # Download official GPW reference data *before* opening DuckDB; this
        # avoids holding the single-writer lock during an external HTTP call.
        gpw_universe_csv = None
        if args.dataset == "gpw":
            from ingestion.gpw_universe import prepare_gpw_snapshot

            gpw_universe_csv, members, used_cache = prepare_gpw_snapshot(project_root=PROJECT_ROOT)
            print(
                f"GPW official Main Market universe: {members} shares "
                f"({'recent local snapshot' if used_cache else 'downloaded'})",
                flush=True,
            )

        # Register every documented GPW futures/options series before selecting
        # backfill jobs. PDF download happens outside the DuckDB writer lock.
        derivative_contracts = None
        derivative_issue = None
        if args.dataset in {"gpw", "whole_universe"}:
            from ingestion.gpw_derivative_universe import load_contracts

            derivative_contracts, derivative_issue = load_contracts(
                as_of=target, project_root=PROJECT_ROOT
            )
            futures_count = sum(x.kind == "FUTURE" for x in derivative_contracts)
            options_count = sum(x.kind == "OPTION" for x in derivative_contracts)
            print(
                f"GPW official derivative bulletin {derivative_issue}: "
                f"{futures_count} futures, {options_count} options with validated ISINs",
                flush=True,
            )

        settings = load_config("database.yaml")
        override = settings["database"].get("duckdb", {}).get("output_dir")
        if override and Path(override).expanduser().resolve() != directory:
            raise ValueError(
                "database.duckdb.output_dir conflicts with .env; use one consistent path"
            )
        with repository_from_config(settings) as repo:
            conn = repo.connection
            personal_contracts = PROJECT_ROOT / "data" / "derivative_contracts.csv"
            bootstrap(
                conn,
                project_root=PROJECT_ROOT,
                contracts_csv=personal_contracts if personal_contracts.is_file() else None,
                gpw_universe_csv=gpw_universe_csv,
                write=True,
            )
            if derivative_contracts is not None:
                from database.daedalus_reference import ensure_reference_schema
                from database.gpw_derivative_registry import register_contracts

                ensure_reference_schema(conn)
                imported = register_contracts(
                    conn,
                    derivative_contracts,
                    write=True,
                    report_dir=PROJECT_ROOT / "output" / "reference",
                )
                print(
                    f"GPW derivatives: discovered={imported.discovered}, "
                    f"new={imported.added}, enriched={imported.enriched}, "
                    f"unknown underlyings={imported.unknown_underlyings}",
                    flush=True,
                )
            # NewConnect is an equity-only scenario: no WIG20 seed/index/contracts.
            wig20 = (
                seed(connection=conn, project_root=PROJECT_ROOT, target=target)
                if args.dataset in {"wig20", "gpw", "whole_universe"}
                else ()
            )
            ensure_dataset_registry(connection=conn)
            if args.dataset in FINANCING_SCENARIOS:
                from database.candidate_observations import register_rate_series
                from run.backfill_rates import select_series

                rate_specs, _ = select_series(list(financing_series()))
                register_rate_series(conn, rate_specs.values(), backend="duckdb", write=True)
            selected = select_instruments(
                connection=conn, scenario=args.dataset, wig20=wig20, target=target
            )
            for name, symbols in selected.items():
                print(f"Registered {name}: {len(symbols)} instruments")
            if args.reference_only:
                print("Reference setup complete. Prices were not downloaded.")
                return 0
            # Seed() ensures a verified starter index; GPW/full selectors are catalog-driven.
            index_dates = (
                price_dates(connection=conn, dataset="WIG20", symbol="WIG20", target=target)
                if "WIG20" in selected
                else set()
            )
            required = set(sorted(index_dates)[-LOOKBACK:]) | set(recent)
            jobs: list[BackfillJob] = []
            for dataset, symbols in selected.items():
                if dataset == "DERIVATIVES":
                    continue
                grouped: dict[tuple[date, date], list[str]] = {}
                for symbol in symbols:
                    dates = (
                        index_dates
                        if dataset == "WIG20"
                        else price_dates(
                            connection=conn,
                            dataset="GPW" if dataset not in {"FX", "WIG20"} else dataset,
                            symbol=symbol,
                            target=target,
                        )
                    )
                    if args.start is not None or len(dates) < LOOKBACK:
                        ranges = [(start, target)]
                    elif dataset == "FX":
                        if target in dates:
                            continue
                        ranges = [(max(start, max(dates) - timedelta(days=1)), target)]
                    else:
                        ranges = missing_ranges(missing=required - dates)
                    for begin, end in ranges:
                        for first, last in date_windows(start=begin, end=end, days=60):
                            grouped.setdefault((first, last), []).append(symbol)
                for (first, last), batch in sorted(grouped.items()):
                    jobs.append(BackfillJob(dataset, first, last, tuple(batch)))
            contracts = selected.get("DERIVATIVES", ())
            types = (
                dict(
                    conn.execute(
                        'SELECT "CONTRACT_ID", "INSTRUMENT_TYPE" FROM "DERIVATIVE_CONTRACTS"'
                    ).fetchall()
                )
                if contracts
                else {}
            )
            futures_pending: list[tuple[str, date]] = []
            options_pending: list[tuple[str, date, int]] = []
            for symbol in contracts:
                kind = str(types.get(symbol, ""))
                if kind not in {"FUTURE", "OPTION"}:
                    continue
                dates = price_dates(
                    connection=conn, dataset="DERIVATIVES", symbol=symbol, target=target
                )
                if kind == "FUTURE" and target in dates:
                    continue
                if kind == "OPTION" and len(dates) >= 4 and max(dates) >= recent[-5]:
                    continue
                begin = max(start, target - timedelta(days=59))
                if dates and (kind == "FUTURE" or len(dates) >= 4):
                    begin = max(begin, max(dates) - timedelta(days=1))
                if kind == "FUTURE":
                    futures_pending.append((symbol, begin))
                else:
                    options_pending.append((symbol, begin, len(dates)))
            options_pending.sort(key=lambda entry: (-entry[2], entry[1], entry[0]))
            option_limit = (
                args.option_limit
                if args.option_limit is not None
                else (24 if args.dataset == "wig20" else len(options_pending))
            )
            selected_options = options_pending[:option_limit]
            for pending in (futures_pending, [(s, d) for s, d, _ in selected_options]):
                grouped_dates: dict[date, list[str]] = {}
                for symbol, begin in pending:
                    grouped_dates.setdefault(begin, []).append(symbol)
                for begin, batch in sorted(grouped_dates.items()):
                    for offset in range(0, len(batch), 8):
                        jobs.append(
                            BackfillJob(
                                "DERIVATIVES", begin, target, tuple(batch[offset : offset + 8])
                            )
                        )
            print(
                f"Preparation jobs: {len(jobs)}; futures missing={len(futures_pending)}; "
                f"option checks={len(selected_options)}/{len(options_pending)} pending; "
                f"worker timeout={args.worker_timeout}s",
                flush=True,
            )
        if args.verbose:
            os.environ["IKAROS_VERBOSE"] = "1"
        status = execute_jobs(
            jobs=jobs,
            project_root=PROJECT_ROOT,
            write=True,
            fail_fast=False,
            quiet=not args.verbose,
            release_db_during_fetch=True,
            worker_timeout_seconds=args.worker_timeout,
        )
        financing_status = 0
        financing_problems: list[str] = []
        if args.dataset in FINANCING_SCENARIOS:
            financing_status, financing_problems = prepare_financing(
                start=start,
                target=target,
                project_root=PROJECT_ROOT,
                settings=settings,
                open_repository=repository_from_config,
                execute_jobs=execute_jobs,
                backfill_job=BackfillJob,
                verbose=args.verbose,
                worker_timeout=args.worker_timeout,
            )
        if args.dataset == "wig20":
            problems = check_file(path=db_path, target=target, recent_sessions=recent)
        else:
            import duckdb

            with duckdb.connect(str(db_path), read_only=True) as conn:
                selected = select_instruments(
                    connection=conn, scenario=args.dataset, wig20=(), target=target
                )
                if args.dataset == "newconnect":
                    problems, excluded = newconnect_readiness(
                        connection=conn, symbols=selected.get("NC", ()), target=target
                    )
                else:
                    problems = market_checks(
                        connection=conn, selected=selected, target=target, recent=recent
                    )
                if args.dataset == "gpw":
                    from ikaros_app.gpw_coverage import write_gpw_coverage

                    coverage_path, ready, total = write_gpw_coverage(
                        connection=conn,
                        project_root=PROJECT_ROOT,
                        target=target,
                        recent_session=recent[-min(3, len(recent))],
                    )
                    print(
                        f"GPW complete-year OHLCV: {ready}/{total} READY. "
                        f"Coverage report: {coverage_path}"
                    )
        problems.extend(financing_problems)
        if args.dataset == "newconnect":
            return report_newconnect(problems=problems, excluded=excluded, status=status)
        return report(problems=problems, status=max(status, financing_status), dataset=args.dataset)
    except KeyboardInterrupt:
        print(
            "CANCELLED: preparation interrupted; child workers have been stopped. "
            "Committed market data were preserved.",
            file=sys.stderr,
        )
        return 130
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"SETUP INCOMPLETE: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"SETUP INCOMPLETE: {type(exc).__name__}: {exc}", file=sys.stderr)
        print(
            "Close any program using ikaros.duckdb, check the message above, then retry.",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
