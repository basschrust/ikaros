"""Offline scenario-selection checks; never call network providers."""

from datetime import date
from types import ModuleType, SimpleNamespace
import sys

import pytest

from run.prepare_daedalus import (
    SCENARIOS,
    ensure_dataset_registry,
    main,
    select_instruments,
)


def test_names_and_default():
    assert tuple(SCENARIOS) == ("wig20", "gpw", "fx", "whole_universe")
    assert SCENARIOS["wig20"][1] == "wig20"


def test_invalid_dataset_prints_usage_before_importing_database(capsys):
    with pytest.raises(SystemExit) as exc:
        main(argv=["--dataset", "not_a_dataset"])
    assert exc.value.code == 2
    output = capsys.readouterr()
    for key in SCENARIOS:
        assert key in output.err
    assert "uv run python -m run.prepare_daedalus" in output.err


def test_registry_is_idempotent():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect(":memory:") as connection:
        ensure_dataset_registry(connection=connection)
        ensure_dataset_registry(connection=connection)
        rows = connection.execute('SELECT "DATASET" FROM "IKAROS_DATASETS" ORDER BY 1').fetchall()
        assert {row[0] for row in rows} == set(SCENARIOS)
        connection.execute(
            'UPDATE "IKAROS_DATASETS" SET "DESCRIPTION"=? WHERE "DATASET"=?', ("custom", "fx")
        )
        ensure_dataset_registry(connection=connection)
        assert (
            connection.execute(
                'SELECT "DESCRIPTION" FROM "IKAROS_DATASETS" WHERE "DATASET"=?', ("fx",)
            ).fetchone()[0]
            == "custom"
        )


def test_scenario_selection_uses_catalog(monkeypatch):
    database = ModuleType("database")
    database.__path__ = []
    local_backfill_catalog = ModuleType("database.local_backfill_catalog")
    monkeypatch.setitem(sys.modules, "database", database)
    monkeypatch.setitem(sys.modules, "database.local_backfill_catalog", local_backfill_catalog)

    def registered(*, dataset, connection):
        del connection
        rows = {
            "GPW": ["A.WA", "B.WA"],
            "FX": ["EURPLN=X", "USDPLN=X", "CHFPLN=X"],
            "US": ["AAPL"],
            "DERIVATIVES": ["FW20", "FUS"],
        }
        return [SimpleNamespace(symbol=s, expiry=date(2027, 1, 1)) for s in rows.get(dataset, [])]

    monkeypatch.setattr(local_backfill_catalog, "registered_instruments", registered, raising=False)
    monkeypatch.setattr(
        local_backfill_catalog, "EQUITY_VENUES", frozenset({"GPW", "US"}), raising=False
    )

    class Conn:
        def execute(self, query, values):
            assert values == ("WIG20", date(2026, 12, 4))
            return SimpleNamespace(fetchall=lambda: [("FW20",)])

    conn = Conn()
    kwargs = dict(connection=conn, wig20=("A.WA",), target=date(2026, 12, 4))
    assert select_instruments(scenario="wig20", **kwargs)["GPW"] == ("A.WA",)
    assert select_instruments(scenario="gpw", **kwargs)["GPW"] == ("A.WA", "B.WA")
    assert set(select_instruments(scenario="fx", **kwargs)) == {"FX"}
    whole = select_instruments(scenario="whole_universe", **kwargs)
    assert whole["US"] == ("AAPL",)
    assert whole["DERIVATIVES"] == ("FUS", "FW20")
