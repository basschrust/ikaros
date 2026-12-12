"""Initialize local DuckDB and register reviewed instruments, including GPW contracts.

Place reviewed GPW futures/options in data/derivative_contracts.csv and run:
    python -m run.setup_local_duckdb --write

Use --contracts-csv to override the default filename. Existing registrations
and authoritative prices are not deleted or overwritten.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime
from zoneinfo import ZoneInfo
from pathlib import Path

import duckdb


DEFAULT_CONTRACTS = Path("data/derivative_contracts.csv")


def resolve_contracts_csv(*, project_root: Path, requested: Path | None) -> Path | None:
    """Use the reviewed standard manifest when present, not an example file."""
    if requested is not None:
        path = requested if requested.is_absolute() else project_root / requested
        if not path.is_file():
            raise FileNotFoundError(f"Contract manifest not found: {path}")
        return path
    default = project_root / DEFAULT_CONTRACTS
    return default if default.is_file() else None


def _duckdb_connection_error(*, error: duckdb.IOException) -> str:
    """Translate an unavailable DuckDB connection into an actionable CLI message."""
    details = str(error)
    lock_marker = "file is already open in"
    marker_position = details.lower().find(lock_marker)
    if marker_position >= 0:
        lock_owner = details[marker_position + len(lock_marker) :].strip()
        return (
            "ERROR: Cannot open Ikaros DuckDB: database is locked by another process.\n"
            f"Lock owner: {lock_owner}\n"
            "Disconnect the database in DBeaver or the other application and retry.\n"
        )
    return (
        "ERROR: Cannot open Ikaros DuckDB.\n"
        f"DuckDB details: {details}\n"
        "Check the database path and file permissions, then retry.\n"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--contracts-csv",
        type=Path,
        help="Reviewed contracts CSV (default: data/derivative_contracts.csv if present)",
    )
    parser.add_argument("--rates-csv", type=Path)
    parser.add_argument(
        "--write", action="store_true", help="Seed local registry (dry-run by default)"
    )
    parser.add_argument(
        "--refresh-tick-sizes",
        action="store_true",
        help="Download/store GPW and NC tick bands from official ESMA FITRS",
    )
    parser.add_argument(
        "--tick-isins",
        type=Path,
        default=Path("data/security_isins.csv"),
        help="Reviewed mapping of ISIN to existing Ikaros stock symbol and venue",
    )
    parser.add_argument(
        "--tick-as-of", type=date.fromisoformat, help="Last ESMA publication day (default: today)"
    )
    parser.add_argument(
        "--tick-valid-from",
        type=date.fromisoformat,
        help="Start of applicability (default: tick-as-of)",
    )
    parser.add_argument("--tick-valid-to", type=date.fromisoformat)
    parser.add_argument(
        "--tick-source-url",
        action="append",
        help="Explicit official ESMA FULECR_E ZIP; omit for ESMA discovery",
    )
    parser.add_argument(
        "--refresh-isins",
        action="store_true",
        help="Discover and reconcile official ISINs for existing instruments",
    )
    parser.add_argument(
        "--isin-offline",
        action="store_true",
        help="Use reviewed CSVs only; skip GPW/NC/KDPW network",
    )
    parser.add_argument(
        "--isin-kdpw-pdf",
        action="append",
        help="Official KDPW derivative notice PDF URL (repeatable)",
    )
    parser.add_argument(
        "--isin-as-of", type=date.fromisoformat, help="Source snapshot date for ISIN reconciliation"
    )
    args = parser.parse_args(argv)
    if args.refresh_tick_sizes and not args.write:
        print("DRY RUN: tick-size refresh is not executed; add --write")
        return 0
    if args.tick_valid_to and args.tick_valid_from and args.tick_valid_to < args.tick_valid_from:
        parser.error("--tick-valid-to precedes --tick-valid-from")

    from config.config import PROJECT_ROOT, load_config
    from database.local_bootstrap import bootstrap
    from database.repositories.factory import repository_from_config

    config = load_config("database.yaml")
    if config.get("database", {}).get("driver") != "duckdb":
        parser.error("Local bootstrap requires IKAROS_DB_DRIVER=duckdb")
    try:
        contracts_csv = resolve_contracts_csv(
            project_root=PROJECT_ROOT, requested=args.contracts_csv
        )
    except FileNotFoundError as exc:
        parser.error(str(exc))

    if args.refresh_isins:
        from ikaros_app.security_identifier_service import refresh

        try:
            status = refresh(
                project_root=PROJECT_ROOT,
                config=config,
                repository_factory=repository_from_config,
                write=args.write,
                offline=args.isin_offline,
                as_of=args.isin_as_of or datetime.now(ZoneInfo("Europe/Warsaw")).date(),
                kdpw_pdfs=tuple(args.isin_kdpw_pdf) if args.isin_kdpw_pdf else None,
            )
        except ValueError as exc:
            parser.exit(1, f"ERROR: {exc}\nNo identifiers changed by the reconciliation.\n")
        except duckdb.IOException as exc:
            parser.exit(1, _duckdb_connection_error(error=exc))
        if not args.refresh_tick_sizes:
            return status

    if contracts_csv is None:
        print(
            "Derivative registry: no data/derivative_contracts.csv yet. "
            "Copy data/derivative_contracts.example.csv to that filename, "
            "review the contracts, and rerun --write."
        )
    else:
        print(f"Derivative registry: {contracts_csv}")

    try:
        repository = repository_from_config(config)
    except duckdb.IOException as exc:
        parser.exit(status=1, message=_duckdb_connection_error(error=exc))

    with repository as repo:
        report = bootstrap(
            repo.connection,
            project_root=PROJECT_ROOT,
            contracts_csv=contracts_csv,
            rates_csv=args.rates_csv,
            write=args.write,
        )
    print(f"{'SEEDED' if args.write else 'DRY_RUN'} local registry: {report}")
    if args.refresh_tick_sizes:
        from database.tick_sizes import Assignment, store_assignments
        from ingestion.tick_size_sources import download_observations, read_isin_map, valid_isin

        mapping_path = (
            args.tick_isins if args.tick_isins.is_absolute() else PROJECT_ROOT / args.tick_isins
        )
        as_of = args.tick_as_of or datetime.now(ZoneInfo("Europe/Warsaw")).date()
        effective = args.tick_valid_from or as_of
        # All security identities belong in the master, not in a separate
        # permanent input CSV. The reviewed CSV is a one-off import bridge.
        with repository_from_config(config) as repo:
            from database.tick_sizes import ensure_tables

            ensure_tables(repo.connection)
            conn = repo.connection
            conn.execute('ALTER TABLE "SECURITIES" ADD COLUMN IF NOT EXISTS "ISIN" VARCHAR(12)')
            if mapping_path.is_file():
                identities = read_isin_map(mapping_path)
                update_rows = []
                for isin, (symbol, venue) in identities.items():
                    matches = conn.execute(
                        'SELECT "ASSET_ID", "ISIN" FROM "SECURITIES" '
                        'WHERE "SYMBOL"=? AND "VENUE"=?',
                        (symbol, venue),
                    ).fetchall()
                    if len(matches) > 1:
                        parser.error(
                            f"Ambiguous security for {venue}/{symbol}: duplicate master records"
                        )
                    if matches:
                        asset_id, old_isin = matches[0]
                        if old_isin and str(old_isin).upper() != isin:
                            parser.error(
                                f"ISIN conflict for {venue}/{symbol}: stored {old_isin}, reviewed {isin}"
                            )
                        update_rows.append((isin, asset_id))
                # Reject one ISIN mapped to multiple asset records on the same
                # market; distinct cross-venue listings can legitimately share it.
                for isin, asset_id in update_rows:
                    duplicates = conn.execute(
                        'SELECT "ASSET_ID" FROM "SECURITIES" '
                        'WHERE "ISIN"=? AND "VENUE"=(SELECT "VENUE" FROM "SECURITIES" WHERE "ASSET_ID"=?) '
                        'AND "ASSET_ID"<>?',
                        (isin, asset_id, asset_id),
                    ).fetchall()
                    if duplicates:
                        parser.error(f"Duplicate ISIN in same venue: {isin}")
                conn.execute("BEGIN TRANSACTION")
                try:
                    for isin, asset_id in update_rows:
                        conn.execute(
                            'UPDATE "SECURITIES" SET "ISIN"=? WHERE "ASSET_ID"=? '
                            'AND "ISIN" IS NULL',
                            (isin, asset_id),
                        )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
                print(f"ISIN master: {len(update_rows)} reviewed mappings applied/confirmed")
            else:
                print(
                    f"ISIN master: optional mapping CSV not found ({mapping_path}); "
                    "using verified SECURITIES.ISIN values"
                )
            invalid = conn.execute(
                'SELECT "SYMBOL", "ISIN" FROM "SECURITIES" '
                "WHERE \"VENUE\" IN ('GPW','NC') AND \"ISIN\" IS NOT NULL"
            ).fetchall()
            bad = [(symbol, isin) for symbol, isin in invalid if not valid_isin(str(isin).upper())]
            if bad:
                parser.error(f"Invalid ISINs in SECURITIES (first 5): {bad[:5]}")
        import requests

        try:
            observations = download_observations(
                as_of=as_of,
                urls=args.tick_source_url,
                cache_dir=PROJECT_ROOT / "input" / "market_data" / "fitrs",
                source_date=as_of,
            )
        except (ValueError, OSError, requests.RequestException) as exc:
            parser.exit(
                1,
                message=(
                    f"ERROR: ESMA FITRS tick-size source unavailable or invalid: {exc}\n"
                    "No tick-band assignments were imported. Existing market prices and "
                    "previous tick bands remain unchanged.\n"
                ),
            )
        with repository_from_config(config) as repo:
            registered = repo.connection.execute(
                'SELECT "ASSET_ID", "SYMBOL", "VENUE", "ISIN" FROM "SECURITIES" '
                "WHERE \"VENUE\" IN ('GPW','NC')"
            ).fetchall()
            by_isin = {}
            for asset, symbol, venue, isin in registered:
                if isin is None:
                    continue
                if not valid_isin(str(isin).upper()):
                    parser.error(f"Invalid stored ISIN for {venue}/{symbol}: {isin}")
                key = (str(isin).upper(), str(venue))
                if key in by_isin:
                    parser.error(f"Duplicate ISIN in {venue}: {isin}")
                by_isin[key] = (int(asset), str(symbol))
            assignments = []
            matchable = set()
            for item in observations:
                for venue in ("GPW", "NC"):
                    resolved = by_isin.get((item.isin, venue))
                    if resolved is None:
                        continue
                    asset_id, symbol = resolved
                    matchable.add((symbol, venue))
                    assignments.append(
                        Assignment(
                            asset_id=asset_id,
                            venue=venue,
                            isin=item.isin,
                            adnt=item.adnt,
                            valid_from=effective,
                            valid_to=args.tick_valid_to,
                            source_date=item.source_date,
                            source_url=item.source_url,
                            source_sha256=item.sha256,
                        )
                    )
            expected = {(symbol, venue) for (_isin, venue), (_asset, symbol) in by_isin.items()}
            missing = sorted(expected - matchable)
            print(
                f"FITRS observations={len(observations)} reviewed_registered={len(expected)} "
                f"matched={len(assignments)} missing={len(missing)}"
            )
            if missing:
                print("Unresolved tick bands (first 20):", missing[:20])
            if not assignments:
                parser.error("No registered GPW/NC instruments matched FITRS ISIN results")
            count = store_assignments(repo.connection, assignments, write=True)
            print(
                f"STORED {count} new effective-dated security tick bands; "
                f"tick ladder: 114 RTS11 rows"
            )
    if report.missing_files:
        print("Optional local equity universe files missing:")
        for value in report.missing_files:
            print(" -", value)
        print("FX pairs come from config/currencies.yaml; equities need reviewed CSV files.")
    if contracts_csv is not None and args.write:
        print(
            "Derivative provider mappings are seeded automatically. "
            "Next: python -m run.update_all --datasets DERIVATIVES --write"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
