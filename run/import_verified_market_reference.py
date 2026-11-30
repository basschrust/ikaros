"""Import verified GPW WIG20 market reference data into Ikaros local DuckDB.

The source is independently verified CSV data, never Daedalus simulation output.
Default is validation/dry-run. Persistence is in database/ only.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from ikaros_app.daedalus_inputs import (
    WEIGHT_FIELDS,
    CONTRACT_FIELDS,
    read_csv,
    positive_decimal,
    validate_weights,
    validate_contracts,
)

# Existing integration code may import these functions from this entry point.
# All persistence and SQL remain in database/.
from database.daedalus_reference_store import (
    apply_reference_inputs,
    store_contracts as store_contracts,
    store_weights as store_weights,
)

__all__ = [
    "CONTRACT_FIELDS",
    "WEIGHT_FIELDS",
    "read_csv",
    "positive_decimal",
    "validate_contracts",
    "validate_weights",
    "store_contracts",
    "store_weights",
    "main",
]


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--weights-csv", type=Path)
    parser.add_argument("--contracts-csv", type=Path)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args(argv)
    if not args.weights_csv and not args.contracts_csv:
        parser.error("Supply --weights-csv and/or --contracts-csv")
    if args.weights_csv:
        date_effective, weights = validate_weights(
            rows=read_csv(path=args.weights_csv, fields=WEIGHT_FIELDS)
        )
        print(f"Validated WIG20 snapshot {date_effective}: {len(weights)} constituents")
    if args.contracts_csv:
        contracts = validate_contracts(
            rows=read_csv(path=args.contracts_csv, fields=CONTRACT_FIELDS)
        )
        print(f"Validated contract metadata: {len(contracts)}")
    if not args.write:
        print("DRY RUN: no database touched")
        return 0
    from config.config import load_config
    from database.repositories.factory import repository_from_config

    config = load_config("database.yaml")
    if config.get("database", {}).get("driver", "").lower() != "duckdb":
        parser.error("This command requires local DuckDB: IKAROS_DB_DRIVER=duckdb")
    with repository_from_config(config) as repo:
        added_weights, added_contracts, mapped = apply_reference_inputs(
            connection=repo.connection,
            as_of=date_effective if args.weights_csv else None,
            weights=weights if args.weights_csv else None,
            contracts=contracts if args.contracts_csv else None,
        )
        if args.weights_csv:
            print(f"WIG20 snapshot rows inserted: {added_weights}")
        if args.contracts_csv:
            print(f"Derivative contracts added/enriched: {added_contracts}")
            print(f"New provider aliases: {mapped}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
