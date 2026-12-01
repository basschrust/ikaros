"""Print authoritative market coverage in the Ikaros backend selected by .env.

    python -m run.summary
    python -m run.summary --through 2026-11-27

Read-only for both DuckDB and Snowflake. Never initializes or modifies tables.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--through",
        type=date.fromisoformat,
        help="Report observations through this date (default: latest completed GPW session)",
    )
    args = parser.parse_args(argv)

    from config.config import load_config
    from database.market_summary import collect, format_summary, open_selected_backend
    from ikaros_app.update import yesterday_warsaw
    from run.ingest_gpw_prices import last_gpw_sessions

    latest = last_gpw_sessions(yesterday_warsaw(), 1)[-1]
    target = args.through or latest
    if target > latest:
        parser.error(f"--through must not be later than last completed GPW session {latest}")

    try:
        settings = load_config("database.yaml")
        root = Path(__file__).resolve().parents[1]
        with open_selected_backend(config=settings, project_root=root) as (
            connection,
            backend,
            source,
        ):
            summary = collect(connection=connection, backend=backend, target=target)
        print(format_summary(summary, source=source))
        return 0
    except Exception as exc:
        # Includes backend-specific connection/auth exceptions; never print secrets.
        print(f"SUMMARY UNAVAILABLE ({type(exc).__name__}): {exc}", file=sys.stderr)
        print(
            "Check Ikaros/.env, connection permissions, and backend availability. "
            "The summary does not create tables or modify market data.",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
