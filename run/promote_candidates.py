"""Independent reconciler: only reads persisted candidates and promotes them.

No network or source adapter imports. Daily update writes grouped JSONL results;
direct invocation continues to print its ordinary promotion result.
"""

from __future__ import annotations

import argparse
from datetime import date
import os
from pathlib import Path

from run.stage_candidates import DATASETS
from ikaros_app.update_reporting import append_events


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, choices=DATASETS)
    parser.add_argument("--symbols", nargs="+")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--write", action="store_true", help="Publish selected stored candidates")
    args = parser.parse_args(argv)
    if args.start > args.end:
        parser.error("start after end")
    if not args.write:
        print("DRY RUN: no promotions; add --write to reconcile persisted candidates")
        return 0

    from config.config import load_config
    from database.repositories.factory import repository_from_config
    from database.candidate_promotion import promote_dataset

    config = load_config("database.yaml")
    backend = config.get("database", {}).get("driver", "").lower()
    if backend not in ("snowflake", "duckdb"):
        parser.error("Select Snowflake or DuckDB backend")
    with repository_from_config(config) as repo:
        report = promote_dataset(
            repo.connection,
            dataset=args.dataset,
            backend=backend,
            start=args.start,
            end=args.end,
            symbols=args.symbols,
        )
    record = {
        "kind": "promoted",
        "dataset": args.dataset,
        "start": args.start.isoformat(),
        "end": args.end.isoformat(),
        "considered": report.considered,
        "inserted": report.promoted,
        "existing": report.identical,
        "conflicts": report.conflicts,
        "invalid": report.invalid,
    }
    shared = os.environ.get("IKAROS_DAILY_REPORT")
    logged = False
    if shared:
        try:
            append_events(Path(shared), [record])
            logged = True
        except OSError as exc:
            # Promotion already committed; don't lie about its outcome because
            # an ancillary operational log was unavailable.
            print(f"WARNING: Could not write promotion diagnostics to {shared}: {exc}")
    if not logged or os.environ.get("IKAROS_VERBOSE") == "1":
        print(
            f"PROMOTED {args.dataset}: considered={report.considered} "
            f"inserted={report.promoted} existing={report.identical} "
            f"conflicts={report.conflicts} invalid={report.invalid}"
        )
    return 1 if report.conflicts else 0


if __name__ == "__main__":
    raise SystemExit(main())
