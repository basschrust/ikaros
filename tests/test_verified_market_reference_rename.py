"""Regression tests: the legacy market-reference importer must not exist."""

from __future__ import annotations

import ast
import csv
from pathlib import Path

import pytest

from run import import_verified_market_reference as importer

ROOT = Path(__file__).resolve().parents[1]


def test_old_module_is_deleted_and_imports_migrated() -> None:
    assert not (ROOT / "run/import_local_daedalus_inputs.py").exists()
    for folder in ("run", "ingestion", "ikaros_app", "database", "tests"):
        for path in (ROOT / folder).rglob("*.py"):
            if path == Path(__file__).resolve():
                continue
            assert "import_local_daedalus_inputs" not in path.read_text(encoding="utf-8"), path


def test_new_entry_point_has_no_sql_or_db_operations() -> None:
    syntax = ast.parse(
        (ROOT / "run/import_verified_market_reference.py").read_text(encoding="utf-8")
    )
    for node in ast.walk(syntax):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            assert node.func.attr not in {
                "cursor",
                "execute",
                "executemany",
                "fetchone",
                "fetchall",
            }


def test_importer_exports_existing_public_helpers() -> None:
    for name in (
        "CONTRACT_FIELDS",
        "WEIGHT_FIELDS",
        "read_csv",
        "positive_decimal",
        "validate_weights",
        "validate_contracts",
        "store_weights",
        "store_contracts",
        "main",
    ):
        assert hasattr(importer, name), name


def test_importer_dry_run_does_not_touch_db(tmp_path: Path, capsys) -> None:
    filename = tmp_path / "verified_contract.csv"
    with filename.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=sorted(importer.CONTRACT_FIELDS))
        writer.writeheader()
        writer.writerow(
            {
                "contract_id": "FW20Z2620",
                "symbol": "FW20Z2620",
                "venue": "GPW",
                "instrument_type": "FUTURE",
                "underlying_symbol": "WIG20",
                "expiry_date": "2026-12-18",
                "currency": "PLN",
                "multiplier": "20",
                "strike": "",
                "option_side": "",
                "source": "https://example.org/reviewed",
            }
        )
    assert importer.main(argv=["--contracts-csv", str(filename)]) == 0
    output = capsys.readouterr().out
    assert "Validated contract metadata: 1" in output
    assert "DRY RUN: no database touched" in output


def test_requires_csv_argument() -> None:
    with pytest.raises(SystemExit) as exc:
        importer.main(argv=[])
    assert exc.value.code == 2
