"""One-time, strict and idempotent fix for Ikaros's FX/prepare console output.

Run from the Ikaros project root:
    python tools/apply_quiet_prepare_fx.py

Edits only existing modules, backs originals up under output/patch_backups/.
No SQL, no database connections, no provider requests.
"""

from __future__ import annotations

import ast
import datetime as dt
from pathlib import Path
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def require_replace(source: str, original: str, replacement: str, *, label: str) -> str:
    if original not in source:
        raise ValueError(f"{label}: expected source anchor not found; no files changed")
    if source.count(original) != 1:
        raise ValueError(f"{label}: ambiguous source anchor ({source.count(original)} matches)")
    return source.replace(original, replacement, 1)


def patch_fx(source: str) -> str:
    marker = "# IKAROS_QUIET_FX_PROVIDER_V1"
    if marker in source:
        return source

    source = require_replace(
        source,
        "import logging\n",
        "import logging\nimport io\nimport os\n"
        "from contextlib import contextmanager, redirect_stderr, redirect_stdout\n"
        "from collections.abc import Iterator\n"
        "from openbb_core.provider.utils.errors import EmptyDataError\n",
        label="FX import",
    )
    before_func = "def fetch_fx_history(\n"
    helper = '''# IKAROS_QUIET_FX_PROVIDER_V1
@contextmanager
def _quiet_yfinance() -> Iterator[None]:
    """Suppress provider's incidental console chatter during one request only.

    Source errors are returned through the candidate pipeline. Opt in to
    raw vendor diagnostics with IKAROS_VERBOSE=1.
    """
    if os.getenv("IKAROS_VERBOSE") == "1":
        yield
        return
    names = ("yfinance", "openbb", "openbb_core", "openbb_yfinance")
    loggers = [(logging.getLogger(name), logging.getLogger(name).level) for name in names]
    try:
        for logger, _prior in loggers:
            logger.setLevel(logging.CRITICAL + 1)
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            yield
    finally:
        for logger, prior in loggers:
            logger.setLevel(prior)


'''
    source = require_replace(source, before_func, helper + before_func, label="FX helper")
    before_call = """    result = obb.currency.price.historical(
        symbol=symbol,
        start_date=start_date,
        end_date=end_date,
        interval="1d",
        provider="yfinance",
    )
    df = result.to_dataframe().reset_index()
"""
    after_call = """    # An empty provider response is an expected SOURCE failure, not a bug in
    # the ingestion process and not evidence that the symbol was delisted.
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
"""
    return require_replace(source, before_call, after_call, label="FX provider call")


def patch_backfill(source: str) -> str:
    marker = "# IKAROS_QUIET_WORKER_OUTPUT_V1"
    if marker in source:
        return source
    source = require_replace(
        source,
        "    fail_fast: bool,\n    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,\n",
        "    fail_fast: bool,\n    quiet: bool = False,\n"
        "    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,\n",
        label="Backfill signature",
    )
    source = require_replace(
        source,
        "    failures: list[tuple[str, BackfillJob, int]] = []\n    for number, job in enumerate(jobs, start=1):\n",
        """    failures: list[tuple[str, BackfillJob, int]] = []
    # IKAROS_QUIET_WORKER_OUTPUT_V1
    trace_path: Path | None = None
    if quiet:
        trace_path = project_root / "output" / "ingestion_logs" / (
            "prepare_" + datetime.now().strftime("%Y%m%d_%H%M%S_%f") + ".log"
        )
    for number, job in enumerate(jobs, start=1):
""",
        label="Backfill trace initialization",
    )
    original = """                result = runner(
                    command,
                    check=False,
                    cwd=project_root,
                    env=environment,
                )
                status = result.returncode
"""
    replacement = """                options: dict[str, object] = {
                    "check": False, "cwd": project_root, "env": environment,
                }
                if quiet:
                    options.update(
                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                        text=True, errors="replace",
                    )
                result = runner(command, **options)
                status = result.returncode
                if quiet:
                    output = getattr(result, "stdout", "") or ""
                    if output:
                        # Complete vendor diagnostics remain available, never
                        # dumped on the normal operator console.
                        if trace_path is not None:
                            try:
                                trace_path.parent.mkdir(parents=True, exist_ok=True)
                                with trace_path.open("a", encoding="utf-8") as handle:
                                    handle.write(
                                        f"\\n=== {phase.upper()} {job.dataset} "
                                        f"{job.start}..{job.end} "
                                        f"({', '.join(job.symbols)}) ===\\n"
                                    )
                                    handle.write(output)
                                    if not output.endswith("\\n"):
                                        handle.write("\\n")
                            except OSError as exc:
                                LOG.warning("Unable to save detailed worker output: %s", exc)
                        # Show one short human-readable source problem per job;
                        # preserve all technical messages in the trace file.
                        lines = [line.strip() for line in output.splitlines()]
                        source_lines = [
                            line for line in lines
                            if line.startswith(("SOURCE ", "SOURCE FAILURE "))
                        ]
                        if source_lines:
                            LOG.warning("%s", source_lines[0][:220])
                            if len(source_lines) > 1:
                                LOG.warning("... %d other grouped source messages", len(source_lines) - 1)
                        elif status:
                            # Non-provider failures must never disappear.
                            concise = next(
                                (
                                    line for line in reversed(lines)
                                    if line and not line.startswith(("  File ", "Traceback "))
                                    and len(line) < 280
                                ),
                                "worker returned nonzero status",
                            )
                            LOG.error("WORKER DETAIL %s", concise[:220])
"""
    source = require_replace(source, original, replacement, label="Backfill subprocess invocation")
    source = require_replace(
        source,
        """                LOG.error(
                    "FAILED %s %s %s..%s instruments=%s exit=%s",
                    phase.upper(),
                    job.dataset,
                    job.start,
                    job.end,
                    ",".join(job.symbols),
                    status,
                )
""",
        """                if not quiet:
                    LOG.error(
                        "FAILED %s %s %s..%s instruments=%s exit=%s",
                        phase.upper(),
                        job.dataset,
                        job.start,
                        job.end,
                        ",".join(job.symbols),
                        status,
                    )
""",
        label="Backfill per-job failure noise",
    )
    source = require_replace(
        source,
        '    if failures:\n        LOG.error("Incomplete historical backfill: %d failed jobs", len(failures))\n',
        """    if failures:
        LOG.error("Incomplete historical backfill: %d failed jobs", len(failures))
        if quiet:
            grouped: dict[tuple[str, str], int] = {}
            for phase, job, _status in failures:
                key = (job.dataset, phase)
                grouped[key] = grouped.get(key, 0) + 1
            labels = ", ".join(
                f"{dataset} {phase}={count}"
                for (dataset, phase), count in sorted(grouped.items())
            )
            LOG.error("Failed windows by dataset: %s", labels)
            if trace_path is not None and trace_path.is_file():
                LOG.error("Full worker diagnostics: %s", trace_path)
            return 1
""",
        label="Backfill failure report",
    )
    return source


def patch_prepare(source: str) -> str:
    marker = "# IKAROS_QUIET_PREPARE_V1"
    if marker in source:
        return source
    source = require_replace(
        source,
        """    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Check existing file without downloading or seeding",
    )
""",
        """    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Check existing file without downloading or seeding",
    )
    # IKAROS_QUIET_PREPARE_V1
    parser.add_argument("--verbose", action="store_true", help="Print raw provider diagnostics")
""",
        label="Prepare CLI flag",
    )
    source = require_replace(
        source,
        "        status = execute_jobs(jobs=jobs, project_root=PROJECT_ROOT, write=True, fail_fast=False)\n",
        """        if args.verbose:
            os.environ["IKAROS_VERBOSE"] = "1"
        status = execute_jobs(
            jobs=jobs, project_root=PROJECT_ROOT, write=True, fail_fast=False,
            quiet=not args.verbose,
        )
""",
        label="Prepare worker call",
    )
    return source


def main() -> int:
    root = ROOT
    transformations = {
        Path("run/ingest_fx_rates.py"): patch_fx,
        Path("run/backfill_local.py"): patch_backfill,
        Path("run/prepare_daedalus.py"): patch_prepare,
    }
    originals: dict[Path, str] = {}
    updates: dict[Path, str] = {}
    for relative, edit in transformations.items():
        path = root / relative
        if not path.is_file():
            print(f"ERROR: Missing {path}", file=sys.stderr)
            return 1
        original = path.read_text(encoding="utf-8")
        originals[relative] = original
        try:
            edited = edit(original)
            ast.parse(edited, filename=str(path))
        except (ValueError, SyntaxError) as exc:
            print(f"ERROR: Cannot safely patch {relative}: {exc}", file=sys.stderr)
            return 1
        if edited != original:
            updates[relative] = edited
    if not updates:
        print("Quiet FX/prepare fix is already installed. No files changed.")
        return 0
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = root / "output" / "patch_backups" / f"before_quiet_prepare_fx_{stamp}.zip"
    backup.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(backup, "w", zipfile.ZIP_DEFLATED) as archive:
        for relative in updates:
            archive.writestr(str(relative).replace("\\", "/"), originals[relative])
    for relative, edited in updates.items():
        (root / relative).write_text(edited, encoding="utf-8")
        print(f"UPDATED {relative}")
    print(f"Original files backed up: {backup}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
