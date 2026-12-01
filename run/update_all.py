"""Candidate-first daily update for Snowflake or local DuckDB.

Default console output is deliberately compact: progress and grouped results.
Full per-symbol source failures are saved under output/ingestion_logs/.
Use --verbose for command lines and per-symbol source diagnostics.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import logging
import os
from pathlib import Path
import subprocess
import sys

from ikaros_app.update import DATASETS, Job, build_plan, fetch_inventory, yesterday_warsaw
from ikaros_app.update_reporting import (
    read_events,
    report_path,
    summarize_daily,
    summarize_failures,
)

LOG = logging.getLogger("ikaros.update")


def _candidate_dataset(dataset: str) -> str:
    if dataset in ("FX-YAHOO", "FX-NBP"):
        return "FX"
    if dataset == "FW20":
        return "DERIVATIVES"
    return dataset


def command_for_job(job: Job) -> tuple[str, ...]:
    return (
        sys.executable,
        "-m",
        "run.stage_candidates",
        "--dataset",
        _candidate_dataset(job.dataset),
        "--symbols",
        *job.symbols,
        "--start",
        job.start.isoformat(),
        "--end",
        job.end.isoformat(),
    )


def promotion_command_for_job(job: Job) -> tuple[str, ...]:
    return (
        sys.executable,
        "-m",
        "run.promote_candidates",
        "--dataset",
        _candidate_dataset(job.dataset),
        "--symbols",
        *job.symbols,
        "--start",
        job.start.isoformat(),
        "--end",
        job.end.isoformat(),
    )


def _dedupe_jobs(jobs: list[Job]) -> list[Job]:
    result: list[Job] = []
    seen: set[tuple[str, tuple[str, ...], date, date]] = set()
    for job in jobs:
        key = (job.dataset, job.symbols, job.start, job.end)
        if key not in seen:
            result.append(job)
            seen.add(key)
    return result


def _short_jobs(jobs: list[Job]) -> str:
    counts = Counter(j.dataset for j in jobs)
    return ", ".join(f"{name}={count}" for name, count in sorted(counts.items())) or "none"


def _progress(
    *, phase: str, number: int, total: int, job: Job, verbose: bool, cmd: list[str]
) -> None:
    # The first and last, and each 5th job, give progress without dumping
    # hundreds of contracts/long command lines to the console.
    if verbose or number in (1, total) or number % 5 == 0:
        LOG.info(
            "%s [%d/%d] %s %s..%s symbols=%d%s",
            phase,
            number,
            total,
            job.dataset,
            job.start,
            job.end,
            len(job.symbols),
            (" command=" + " ".join(cmd)) if verbose else "",
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--datasets", choices=DATASETS, nargs="+", default=list(DATASETS))
    parser.add_argument(
        "--write", action="store_true", help="Execute stage and promote (default plan-only)"
    )
    parser.add_argument("--through", type=date.fromisoformat, help="Last completed date")
    parser.add_argument("--overlap-days", type=int, default=2)
    parser.add_argument("--max-gap-days", type=int, default=90)
    parser.add_argument("--bootstrap-start", type=date.fromisoformat)
    parser.add_argument("--batch-size", type=int, default=30)
    parser.add_argument("--repair-lookback-sessions", type=int, default=20)
    parser.add_argument("--no-gap-repair", action="store_true")
    parser.add_argument("--repair-only", action="store_true")
    parser.add_argument("--recheck-derivatives", action="store_true")
    parser.add_argument("--verbose", action="store_true", help="Print commands and source errors")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    target = args.through or yesterday_warsaw()
    if target > yesterday_warsaw():
        parser.error("--through must be no later than yesterday in Warsaw")
    if args.overlap_days < 0 or args.max_gap_days < 2 or args.batch_size < 1:
        parser.error("Invalid overlap-days, max-gap-days or batch-size")
    if not 1 <= args.repair_lookback_sessions <= 100:
        parser.error("--repair-lookback-sessions must be 1..100")
    if args.repair_only and args.no_gap_repair:
        parser.error("--repair-only and --no-gap-repair are mutually exclusive")
    if args.recheck_derivatives and args.no_gap_repair:
        parser.error("--recheck-derivatives conflicts with --no-gap-repair")
    if args.repair_only and not (
        {"GPW", "WIG20"}.intersection(args.datasets) or args.recheck_derivatives
    ):
        parser.error("--repair-only requires GPW/WIG20 or --recheck-derivatives")
    if args.recheck_derivatives and not {"DERIVATIVES", "FW20"}.intersection(args.datasets):
        parser.error("--recheck-derivatives requires DERIVATIVES or FW20")

    from config.config import load_config

    # Reporting is optional metadata; unit tests and lightweight integrations
    # may provide a config stub without PROJECT_ROOT.
    try:
        from config.config import PROJECT_ROOT
    except ImportError:
        PROJECT_ROOT = Path(__file__).resolve().parents[1]
    from database.repositories.factory import repository_from_config
    from ikaros_app.gap_repair import gap_repair_jobs

    config = load_config("database.yaml")
    backend = config.get("database", {}).get("driver", "").lower()
    if backend not in ("snowflake", "duckdb"):
        parser.error("Select snowflake or duckdb in IKAROS_DB_DRIVER or config/database.yaml")
    selected = tuple(dict.fromkeys(args.datasets))
    with repository_from_config(config) as repo:
        inventories = {dataset: fetch_inventory(repo.connection, dataset) for dataset in selected}
        if backend == "duckdb" and not any(inventories.values()):
            LOG.error(
                "Local database has no instrument inventory. "
                "Run run.setup_local_duckdb --write first"
            )
            return 1
        plan = (
            build_plan(
                inventories,
                datasets=selected,
                target=target,
                overlap_days=args.overlap_days,
                max_gap_days=args.max_gap_days,
                bootstrap_start=args.bootstrap_start,
                batch_size=args.batch_size,
            )
            if not args.repair_only
            else None
        )
        repairs: list[Job] = []
        if not args.no_gap_repair:
            for dataset in ("WIG20", "GPW"):
                if dataset not in inventories:
                    continue
                missing_jobs, missing = gap_repair_jobs(
                    repo.connection,
                    dataset=dataset,
                    symbols=tuple(item.symbol for item in inventories[dataset]),
                    through=target,
                    lookback_sessions=args.repair_lookback_sessions,
                    batch_size=args.batch_size,
                )
                repairs.extend(missing_jobs)
                LOG.info(
                    "GAPS %s affected_symbols=%d missing_sessions=%d repair_jobs=%d",
                    dataset,
                    len(missing),
                    sum(len(days) for days in missing.values()),
                    len(missing_jobs),
                )
                if args.verbose:
                    for symbol, days in sorted(missing.items()):
                        LOG.info("MISSING %s %s: %s", dataset, symbol, ", ".join(map(str, days)))
        if args.recheck_derivatives:
            from ikaros_app.update import worker
            from run.ingest_gpw_prices import last_gpw_sessions

            first = last_gpw_sessions(target, args.repair_lookback_sessions)[0]
            kind = "DERIVATIVES" if "DERIVATIVES" in inventories else "FW20"
            eligible = sorted(
                {
                    row.symbol
                    for row in inventories[kind]
                    if row.expiry is not None and row.expiry >= first
                }
            )
            for offset in range(0, len(eligible), args.batch_size):
                batch = tuple(eligible[offset : offset + args.batch_size])
                repairs.append(
                    Job(
                        kind,
                        batch,
                        first,
                        target,
                        worker("run.ingest_market_prices", "--dataset", "DERIVATIVE"),
                    )
                )
            LOG.info("RECHECK %s contracts=%d from=%s", kind, len(eligible), first)

    normal = plan.jobs if plan else []
    pending_repairs = [
        repair
        for repair in repairs
        if not any(
            regular.dataset == repair.dataset
            and set(repair.symbols).issubset(regular.symbols)
            and regular.start <= repair.start
            and regular.end >= repair.end
            for regular in normal
        )
    ]
    jobs = _dedupe_jobs(normal + pending_repairs)
    LOG.info(
        "Daily update: backend=%s date=%s mode=%s jobs=%d (%s)",
        backend,
        target,
        "WRITE" if args.write else "PLAN ONLY",
        len(jobs),
        _short_jobs(jobs),
    )
    if plan is not None and plan.skipped:
        LOG.warning(
            "SKIPPED %d instruments (examples: %s)",
            len(plan.skipped),
            " | ".join(plan.skipped[:3]),
        )
        if args.verbose:
            for line in plan.skipped:
                LOG.warning("SKIP %s", line)

    failures = 0
    staged_jobs: list[Job] = []
    shared = (
        report_path(project_root=PROJECT_ROOT, target=target.isoformat()) if args.write else None
    )
    old_report = os.environ.get("IKAROS_DAILY_REPORT")
    old_verbose = os.environ.get("IKAROS_VERBOSE")
    try:
        if shared is not None:
            os.environ["IKAROS_DAILY_REPORT"] = str(shared.resolve())
            if args.verbose:
                os.environ["IKAROS_VERBOSE"] = "1"
            else:
                os.environ.pop("IKAROS_VERBOSE", None)
        for number, job in enumerate(jobs, 1):
            cmd = list(command_for_job(job)) + (["--write"] if args.write else [])
            _progress(
                phase="STAGE" if args.write else "PLAN",
                number=number,
                total=len(jobs),
                job=job,
                verbose=args.verbose,
                cmd=cmd,
            )
            if args.write:
                if subprocess.call(cmd):
                    failures += 1
                    LOG.error(
                        "STAGE FAILED %s %s..%s (batch %d)",
                        job.dataset,
                        job.start,
                        job.end,
                        number,
                    )
                else:
                    staged_jobs.append(job)
        if args.write:
            for number, job in enumerate(staged_jobs, 1):
                cmd = list(promotion_command_for_job(job)) + ["--write"]
                _progress(
                    phase="PROMOTE",
                    number=number,
                    total=len(staged_jobs),
                    job=job,
                    verbose=args.verbose,
                    cmd=cmd,
                )
                if subprocess.call(cmd):
                    failures += 1
                    LOG.error(
                        "PROMOTION FAILED %s %s..%s (batch %d)",
                        job.dataset,
                        job.start,
                        job.end,
                        number,
                    )
    finally:
        if old_report is None:
            os.environ.pop("IKAROS_DAILY_REPORT", None)
        else:
            os.environ["IKAROS_DAILY_REPORT"] = old_report
        if old_verbose is None:
            os.environ.pop("IKAROS_VERBOSE", None)
        else:
            os.environ["IKAROS_VERBOSE"] = old_verbose

    if args.write and "WIG20" in selected and not args.no_gap_repair:
        from ikaros_app.gap_repair import missing_sessions

        with repository_from_config(config) as repo:
            remaining = missing_sessions(
                repo.connection,
                dataset="WIG20",
                symbols=["WIG20"],
                through=target,
                lookback_sessions=args.repair_lookback_sessions,
                batch_size=args.batch_size,
                include_trailing=not args.repair_only,
            )
        if remaining:
            failures += 1
            LOG.error("WIG20 session gaps remain after update: %s", remaining)

    total_source_errors = 0
    diagnostics_ok = True
    if shared is not None and jobs:
        try:
            events = read_events(shared)
        except (OSError, ValueError) as exc:
            LOG.warning("Could not read the structured worker report: %s", exc)
            events = []
            diagnostics_ok = False
        total_source_errors = sum(
            int(item.get("source_errors", 0)) for item in events if item.get("kind") == "staged"
        )
        for line in summarize_daily(events):
            LOG.info("RESULT %s", line)
        lines = summarize_failures(events)
        if lines:
            LOG.warning(
                "SOURCE ISSUES: %d groups (source failures do not prove zero trades)",
                len(lines),
            )
            for line in lines:
                LOG.warning("SOURCE %s", line)
        if shared.exists():
            LOG.info("Full per-symbol source diagnostics: %s", shared)
        else:
            diagnostics_ok = False
            LOG.warning("No structured worker report was produced; review worker exit codes")
    status = (
        "FAILED"
        if failures
        else "UNVERIFIED_REPORT"
        if not diagnostics_ok
        else "PARTIAL_SOURCE"
        if total_source_errors
        else "DONE"
    )
    LOG.info(
        "Finished: date=%s jobs=%d worker_failures=%d source_errors=%d status=%s%s",
        target,
        len(jobs),
        failures,
        total_source_errors,
        status,
        " dry_run=True" if not args.write else "",
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
