"""Backfill every registered instrument to local DuckDB, candidate-first.

Quick start (after run.setup_local_duckdb --write):
    uv run python -m run.backfill_local --write

Defaults: 2025-01-01 through yesterday in Europe/Warsaw, 60-day windows,
30 symbols per worker. Read-only plan without --write. Never opens Snowflake.
"""

from __future__ import annotations

import argparse
from contextlib import nullcontext
import logging
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

from database.local_backfill_catalog import BACKFILL_DATASETS, RegisteredInstrument

LOG = logging.getLogger("ikaros.local_backfill")
DEFAULT_START = date(2025, 1, 1)
DEFAULT_WINDOW_DAYS = 60
DEFAULT_BATCH_SIZE = 30


@dataclass(frozen=True)
class BackfillJob:
    dataset: str
    start: date
    end: date
    symbols: tuple[str, ...]


def yesterday_warsaw() -> date:
    return datetime.now(ZoneInfo("Europe/Warsaw")).date() - timedelta(days=1)


def date_windows(*, start: date, end: date, days: int) -> list[tuple[date, date]]:
    """Non-overlapping, inclusive windows for source-rate-limit protection."""
    if days < 1 or start > end:
        raise ValueError("Require positive days and start <= end")
    windows: list[tuple[date, date]] = []
    current = start
    while current <= end:
        last = min(current + timedelta(days=days - 1), end)
        windows.append((current, last))
        current = last + timedelta(days=1)
    return windows


def build_jobs(
    *,
    inventories: Mapping[str, Sequence[RegisteredInstrument]],
    datasets: Sequence[str],
    start: date,
    end: date,
    window_days: int,
    batch_size: int,
) -> list[BackfillJob]:
    """Build deterministic jobs, including previously expired contracts."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    windows = date_windows(start=start, end=end, days=window_days)
    jobs: list[BackfillJob] = []
    for dataset in dict.fromkeys(datasets):
        if dataset not in BACKFILL_DATASETS:
            raise ValueError(f"Unsupported dataset {dataset}")
        for begin, finish in windows:
            symbols = sorted(
                {
                    item.symbol
                    for item in inventories.get(dataset, ())
                    if (item.valid_from is None or item.valid_from <= finish)
                    and (item.expiry is None or item.expiry >= begin)
                }
            )
            for index in range(0, len(symbols), batch_size):
                jobs.append(
                    BackfillJob(
                        dataset,
                        begin,
                        finish,
                        tuple(symbols[index : index + batch_size]),
                    )
                )
    return jobs


def worker_command(*, phase: str, job: BackfillJob) -> list[str]:
    if phase not in ("stage", "promote"):
        raise ValueError(f"Unknown candidate phase {phase}")
    return [
        sys.executable,
        "-m",
        f"run.{phase}_candidates",
        "--dataset",
        job.dataset,
        "--symbols",
        *job.symbols,
        "--start",
        job.start.isoformat(),
        "--end",
        job.end.isoformat(),
        "--write",
    ]


def _short_worker_problem(output: str) -> str:
    """Return a useful non-traceback message from captured provider output."""
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    for prefix in (
        "SOURCE FX",
        "SOURCE FAILURE",
        "SOURCE ",
        "WARNING SOURCE",
        "WARNING ",
        "ERROR:",
        "ERROR ",
    ):
        found = [line for line in lines if line.startswith(prefix)]
        if found:
            return found[0][:240]
    for line in reversed(lines):
        if line.startswith(("Traceback ", "File ", "raise ", "^", "During handling", "[Empty]")):
            continue
        if len(line) < 220 and not line.startswith("openbb_core."):
            return line
    return "Worker exited unsuccessfully; see detailed log"


def _terminate_worker_tree(worker: subprocess.Popen[bytes]) -> None:
    """Stop the worker AND its descendants after Ctrl+C or a timeout.

    On Windows Ctrl+C on a parent console is not guaranteed to interrupt a
    separately created child. taskkill /T prevents orphaned DuckDB writers.
    """
    if worker.poll() is not None:
        return
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/PID", str(worker.pid), "/T", "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=8,
            )
        except (OSError, subprocess.TimeoutExpired):
            worker.kill()
    else:
        try:
            os.killpg(worker.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            worker.terminate()
    try:
        worker.wait(timeout=3)
    except subprocess.TimeoutExpired:
        if os.name != "nt":
            try:
                os.killpg(worker.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        worker.kill()
        worker.wait(timeout=3)


def _supervised_worker(
    *,
    command: list[str],
    project_root: Path,
    environment: dict[str, str],
    details_path: Path | None,
    label: str,
    timeout_seconds: int,
    heartbeat_seconds: int = 15,
) -> int:
    """Supervise a worker with bounded lifetime and Windows tree cancellation.

    If details_path is provided, stream raw bytes directly to disk. Otherwise
    inherit the console streams for explicit verbose mode.
    """
    if details_path is not None:
        details_path.parent.mkdir(parents=True, exist_ok=True)
    destination = details_path.open("ab") if details_path is not None else nullcontext(None)
    with destination as details:
        kwargs: dict[str, object] = {"cwd": project_root, "env": environment}
        if details is not None:
            details.write(f"\n=== {label} ===\n".encode("utf-8"))
            details.flush()
            kwargs.update(stdout=details, stderr=subprocess.STDOUT)
        if os.name == "nt":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            kwargs["start_new_session"] = True
        worker = subprocess.Popen(command, **kwargs)
        begun = time.monotonic()
        last_report = begun
        try:
            while True:
                try:
                    return worker.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    elapsed = time.monotonic() - begun
                    if timeout_seconds > 0 and elapsed >= timeout_seconds:
                        LOG.error(
                            "Worker timed out (%ds): %s; stopping child tree",
                            int(elapsed),
                            label,
                        )
                        _terminate_worker_tree(worker)
                        return 124
                    if time.monotonic() - last_report >= heartbeat_seconds:
                        LOG.info(
                            "Still fetching %s (%ds)%s",
                            label,
                            int(elapsed),
                            f"; full diagnostics: {details_path}"
                            if details_path is not None
                            else "",
                        )
                        last_report = time.monotonic()
        except KeyboardInterrupt:
            LOG.warning("Interrupted: stopping %s and releasing its DuckDB connection", label)
            _terminate_worker_tree(worker)
            raise
        except BaseException:
            _terminate_worker_tree(worker)
            raise


def _tail_worker_log(path: Path, *, max_bytes: int = 12000) -> str:
    try:
        with path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - max_bytes))
            return handle.read().decode("utf-8", errors="replace")
    except OSError:
        return ""


def execute_jobs(
    *,
    jobs: Sequence[BackfillJob],
    project_root: Path,
    write: bool,
    fail_fast: bool,
    quiet: bool = False,
    release_db_during_fetch: bool = False,
    worker_timeout_seconds: int = 180,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> int:
    """Stage, then independently promote; quiet workers are supervised safely.

    Real subprocesses send output straight to disk without PIPE; an interrupted
    worker is terminated as a process tree. Injected test runners keep their
    previous keyword arguments and behavior.
    """
    if worker_timeout_seconds < 0:
        raise ValueError("worker_timeout_seconds must be >=0")
    LOG.info("Historical backfill: jobs=%d write=%s", len(jobs), write)
    if not write:
        for dataset in dict.fromkeys(job.dataset for job in jobs):
            subset = [job for job in jobs if job.dataset == dataset]
            LOG.info(
                "PLAN %s jobs=%d symbols=%d windows=%d",
                dataset,
                len(subset),
                len({s for job in subset for s in job.symbols}),
                len({(job.start, job.end) for job in subset}),
            )
        LOG.info("DRY RUN: rerun with --write to stage and promote")
        return 0

    environment = os.environ.copy()
    environment["IKAROS_DB_DRIVER"] = "duckdb"
    if quiet:
        environment["IKAROS_VERBOSE"] = "0"
    trace_path = (
        project_root
        / "output"
        / "ingestion_logs"
        / ("prepare_" + datetime.now().strftime("%Y%m%d_%H%M%S_%f") + ".log")
        if quiet
        else None
    )
    failures: list[tuple[str, BackfillJob, int]] = []
    for number, job in enumerate(jobs, 1):
        # A long job must have an identifying line even in quiet mode.
        LOG.info(
            "[%d/%d] %s %s..%s instruments=%d",
            number,
            len(jobs),
            job.dataset,
            job.start,
            job.end,
            len(job.symbols),
        )
        for phase in ("stage", "promote"):
            command = worker_command(phase=phase, job=job)
            if phase == "stage" and release_db_during_fetch:
                command.insert(-1, "--release-db-during-fetch")
            try:
                if runner is subprocess.run:
                    status = _supervised_worker(
                        command=command,
                        project_root=project_root,
                        environment=environment,
                        details_path=trace_path,
                        label=f"{phase.upper()} {job.dataset} {job.start}..{job.end} "
                        f"({len(job.symbols)} instruments)",
                        timeout_seconds=worker_timeout_seconds,
                    )
                    if status and quiet and trace_path is not None:
                        LOG.warning(
                            "SOURCE %s %s %s..%s: %s",
                            job.dataset,
                            phase,
                            job.start,
                            job.end,
                            _short_worker_problem(_tail_worker_log(trace_path)),
                        )
                else:
                    options: dict[str, object] = {
                        "check": False,
                        "cwd": project_root,
                        "env": environment,
                    }
                    if quiet:
                        # Compatibility for callers injecting a custom runner.
                        options.update(
                            stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT,
                            text=True,
                            errors="replace",
                        )
                    result = runner(command, **options)
                    status = result.returncode
                    if quiet:
                        output = getattr(result, "stdout", "") or ""
                        if output and trace_path is not None:
                            try:
                                trace_path.parent.mkdir(parents=True, exist_ok=True)
                                with trace_path.open("a", encoding="utf-8") as handle:
                                    handle.write(
                                        f"\n=== {phase.upper()} {job.dataset} "
                                        f"{job.start}..{job.end} ({', '.join(job.symbols)}) ===\n"
                                    )
                                    handle.write(output)
                                    if not output.endswith("\n"):
                                        handle.write("\n")
                            except OSError as exc:
                                LOG.warning("Unable to write worker diagnostics: %s", exc)
                        if status:
                            LOG.warning(
                                "SOURCE %s %s %s..%s: %s",
                                job.dataset,
                                phase,
                                job.start,
                                job.end,
                                _short_worker_problem(output),
                            )
            except OSError as exc:
                LOG.error("Unable to start %s for %s: %s", phase, job.dataset, exc)
                status = 1
            if status:
                failures.append((phase, job, status))
                if not quiet:
                    LOG.error(
                        "FAILED %s %s %s..%s instruments=%s exit=%s",
                        phase.upper(),
                        job.dataset,
                        job.start,
                        job.end,
                        ",".join(job.symbols),
                        status,
                    )
                if fail_fast:
                    LOG.error("Stopped on first failure; existing data preserved")
                    return 1
                break  # A failed stage is never promoted.
    if failures:
        LOG.error("Incomplete historical backfill: %d failed jobs", len(failures))
        if quiet:
            grouped: dict[tuple[str, str], int] = {}
            for phase, job, _status in failures:
                key = (job.dataset, phase)
                grouped[key] = grouped.get(key, 0) + 1
            LOG.error(
                "Failed windows: %s",
                ", ".join(
                    f"{dataset} {phase}={count}"
                    for (dataset, phase), count in sorted(grouped.items())
                ),
            )
            if trace_path is not None and trace_path.is_file():
                LOG.error("Full diagnostics: %s", trace_path)
        else:
            for phase, job, status in failures:
                LOG.error(
                    "RETRY phase=%s dataset=%s start=%s end=%s symbols=%s exit=%d",
                    phase,
                    job.dataset,
                    job.start,
                    job.end,
                    ",".join(job.symbols),
                    status,
                )
        return 1
    LOG.info("Historical backfill finished: %d successful jobs", len(jobs))
    return 0


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, default=DEFAULT_START)
    parser.add_argument("--through", type=date.fromisoformat)
    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=BACKFILL_DATASETS,
        default=list(BACKFILL_DATASETS),
    )
    parser.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--write", action="store_true", help="Execute; default is a dry-run plan")
    parser.add_argument("--fail-fast", action="store_true", help="Stop at the first failed job")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    through = args.through or yesterday_warsaw()
    if args.start > through:
        parser.error("--start must not follow --through")
    if through > yesterday_warsaw():
        parser.error("--through cannot be later than yesterday in Europe/Warsaw")
    if args.window_days < 1 or args.window_days > 90:
        parser.error("--window-days must be between 1 and 90")
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")

    from config.config import PROJECT_ROOT, load_config
    from database.local_backfill_catalog import registered_instruments
    from database.repositories.factory import repository_from_config

    config = load_config("database.yaml")
    if config.get("database", {}).get("driver", "").lower() != "duckdb":
        parser.error("Local historical backfill requires IKAROS_DB_DRIVER=duckdb")
    selected = tuple(dict.fromkeys(args.datasets))
    with repository_from_config(config) as repo:
        inventories = {
            dataset: registered_instruments(connection=repo.connection, dataset=dataset)
            for dataset in selected
        }
    for dataset, items in inventories.items():
        if not items:
            LOG.warning(
                "SKIP %s: no registered candidate-mapped instruments in local DuckDB. "
                "Run run.setup_local_duckdb --write "
                "(provide reviewed CSVs where applicable)",
                dataset,
            )
        else:
            LOG.info("REGISTERED %-11s %d instruments", dataset, len(items))
    jobs = build_jobs(
        inventories=inventories,
        datasets=selected,
        start=args.start,
        end=through,
        window_days=args.window_days,
        batch_size=args.batch_size,
    )
    if not jobs:
        LOG.error("No eligible instruments; refusing an empty backfill")
        return 1
    LOG.info("Local DuckDB backfill %s..%s; %d jobs", args.start, through, len(jobs))
    return execute_jobs(
        jobs=jobs,
        project_root=PROJECT_ROOT,
        write=args.write,
        fail_fast=args.fail_fast,
    )


if __name__ == "__main__":
    raise SystemExit(main())
