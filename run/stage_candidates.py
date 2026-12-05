"""Fetch and persist candidate observations only; never publish final prices.

Default CLI output is concise. Full source failures go to JSONL under
output/ingestion_logs/. Pass --verbose for per-symbol source diagnostics.
Daily update launches this module as a subprocess and collects its JSONL report.
"""

from __future__ import annotations

import argparse
from datetime import date
import logging
import os
from pathlib import Path

from ikaros_app.update_reporting import (
    append_events,
    parse_failure,
    report_path,
    summarize_failures,
)

DATASETS = (
    "GPW",
    "NC",
    "US",
    "PSE",
    "XETRA",
    "PARIS",
    "LSE",
    "BSE",
    "FX",
    "RATES",
    "WIG20",
    "DERIVATIVES",
    "FW20",
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, choices=DATASETS)
    parser.add_argument("--symbols", nargs="+")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--write", action="store_true", help="Store candidate evidence only")
    parser.add_argument("--verbose", action="store_true", help="Show every source failure")
    parser.add_argument(
        "--release-db-during-fetch",
        action="store_true",
        help="Starter ingestion: release DuckDB while requesting provider history",
    )
    args = parser.parse_args(argv)
    if args.start > args.end:
        parser.error("start after end")

    from config.config import load_config

    # Keep standalone staging compatible with minimal config implementations.
    try:
        from config.config import PROJECT_ROOT
    except ImportError:
        PROJECT_ROOT = Path(__file__).resolve().parents[1]
    from database.repositories.factory import repository_from_config
    from ingestion.candidate_stage_job import run_stage

    # The worker returns each source failure in StageReport.errors. Don't let
    # it print the same failure to the console before the grouped CLI summary.
    source_logger = logging.getLogger("ingestion.candidate_stage_job")
    previous_level = source_logger.level
    source_logger.setLevel(logging.ERROR)

    config = load_config("database.yaml")
    backend = config.get("database", {}).get("driver", "").lower()
    if backend not in ("snowflake", "duckdb"):
        parser.error("Select a supported database backend")

    try:
        if args.release_db_during_fetch:
            from ingestion.candidate_stage_unlocked import stage_without_long_lock

            report = stage_without_long_lock(
                open_repository=lambda: repository_from_config(config),
                dataset=args.dataset,
                symbols=args.symbols,
                start=args.start,
                end=args.end,
                backend=backend,
                write=args.write,
            )
        else:
            with repository_from_config(config) as repo:
                report = run_stage(
                    repo.connection,
                    dataset=args.dataset,
                    symbols=args.symbols,
                    start=args.start,
                    end=args.end,
                    backend=backend,
                    write=args.write,
                )
    finally:
        source_logger.setLevel(previous_level)

    staged_event = {
        "kind": "staged",
        "dataset": args.dataset,
        "start": args.start.isoformat(),
        "end": args.end.isoformat(),
        "instruments": report.instruments,
        "observed": report.observations,
        "new_candidates": report.newly_stored,
        "source_errors": len(report.errors),
    }
    failures = [
        parse_failure(
            error,
            dataset=args.dataset,
            start=args.start.isoformat(),
            end=args.end.isoformat(),
        )
        for error in report.errors
    ]
    shared = os.environ.get("IKAROS_DAILY_REPORT")
    daily = bool(shared)
    log_path = (
        Path(shared)
        if shared
        else report_path(project_root=PROJECT_ROOT, target=args.end.isoformat())
    )
    # For interactive dry runs, do not write files unless there are errors.
    logged = False
    if args.write or failures or daily:
        try:
            append_events(log_path, [staged_event, *failures])
            logged = True
        except OSError as exc:
            # Reporting must not turn a successfully committed candidate batch
            # into an apparent ingestion failure. Show a compact fallback.
            print(f"WARNING: Could not write ingestion diagnostics to {log_path}: {exc}")
            if daily:
                for line in summarize_failures(failures):
                    print("SOURCE", line)

    if not daily:
        print(
            f"{'STAGED' if args.write else 'DRY_RUN'} {args.dataset}: "
            f"instruments={report.instruments} observed={report.observations} "
            f"new_candidates={report.newly_stored} source_errors={len(report.errors)}"
        )
        if failures:
            if args.verbose or os.environ.get("IKAROS_VERBOSE") == "1":
                for event in failures:
                    print(
                        f"SOURCE FAILURE {event['symbol']} {event['provider']}: {event['message']}"
                    )
            else:
                for line in summarize_failures(failures):
                    print("SOURCE", line)
            if logged:
                print(f"Source details: {log_path}")
    elif args.verbose or os.environ.get("IKAROS_VERBOSE") == "1":
        print(
            f"STAGED {args.dataset}: instruments={report.instruments} "
            f"observed={report.observations} new_candidates={report.newly_stored} "
            f"source_errors={len(failures)}"
        )
        for event in failures:
            print(f"SOURCE FAILURE {event['symbol']} {event['provider']}: {event['message']}")

    # Preserve the original exit-code contract: an illiquid derivative can have
    # zero observations. The daily report explicitly flags source incompleteness.
    if report.instruments == 0 or (
        report.observations == 0 and args.dataset not in ("DERIVATIVES", "FW20")
    ):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
