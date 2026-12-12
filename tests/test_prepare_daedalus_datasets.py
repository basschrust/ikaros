"""Offline scenario-selection checks; never call network providers."""

from datetime import date
from types import ModuleType, SimpleNamespace
import sys
import sqlite3

import pytest

from run.prepare_daedalus import (
    SCENARIOS,
    ensure_dataset_registry,
    main,
    select_instruments,
)


def test_names_and_default():
    assert tuple(SCENARIOS) == ("wig20", "gpw", "newconnect", "fx", "whole_universe")
    assert SCENARIOS["wig20"][1] == "wig20"
    assert SCENARIOS["newconnect"][1] == "newconnect"


def test_invalid_dataset_prints_usage_before_importing_database(capsys):
    with pytest.raises(SystemExit) as exc:
        main(argv=["--dataset", "not_a_dataset"])
    assert exc.value.code == 2
    output = capsys.readouterr()
    for key in SCENARIOS:
        assert key in output.err
    assert "uv run python -m run.prepare_daedalus" in output.err


def test_registry_is_idempotent():
    with sqlite3.connect(":memory:") as connection:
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
    queried = []

    def registered(*, dataset, connection):
        del connection
        queried.append(dataset)
        rows = {
            "GPW": ["A.WA", "B.WA"],
            "NC": ["GMV.WA", "7FT.WA", "XYZ.WA"],
            "FX": ["EURPLN=X", "USDPLN=X", "CHFPLN=X"],
            "US": ["AAPL"],
            "DERIVATIVES": ["FW20", "FUS"],
        }
        return [SimpleNamespace(symbol=s, expiry=date(2027, 1, 1)) for s in rows.get(dataset, [])]

    monkeypatch.setattr(local_backfill_catalog, "registered_instruments", registered, raising=False)
    monkeypatch.setattr(
        local_backfill_catalog, "EQUITY_VENUES", frozenset({"GPW", "NC", "US"}), raising=False
    )

    class Conn:
        def execute(self, query, values):
            assert values == ("WIG20", date(2026, 12, 4))
            return SimpleNamespace(fetchall=lambda: [("FW20",)])

    conn = Conn()
    kwargs = dict(connection=conn, wig20=("A.WA",), target=date(2026, 12, 4))
    assert select_instruments(scenario="wig20", **kwargs)["GPW"] == ("A.WA",)
    assert select_instruments(scenario="gpw", **kwargs)["GPW"] == ("A.WA", "B.WA")
    before = len(queried)
    newconnect = select_instruments(scenario="newconnect", **kwargs)
    assert newconnect == {"NC": ("GMV.WA", "7FT.WA", "XYZ.WA")}
    assert queried[before:] == ["NC"]  # No index, GPW, FX or derivatives consulted.
    assert set(select_instruments(scenario="fx", **kwargs)) == {"FX"}
    whole = select_instruments(scenario="whole_universe", **kwargs)
    assert whole["NC"] == newconnect["NC"]
    assert whole["US"] == ("AAPL",)
    assert whole["DERIVATIVES"] == ("FUS", "FW20")


def test_newconnect_empty_catalog_is_not_reported_ready(monkeypatch):
    database = ModuleType("database")
    database.__path__ = []
    catalog = ModuleType("database.local_backfill_catalog")
    catalog.EQUITY_VENUES = frozenset({"NC"})
    catalog.registered_instruments = lambda **kwargs: []
    monkeypatch.setitem(sys.modules, "database", database)
    monkeypatch.setitem(sys.modules, "database.local_backfill_catalog", catalog)
    from run.prepare_daedalus import market_checks

    assert select_instruments(
        connection=None, scenario="newconnect", wig20=(), target=date(2026, 12, 4)
    ) == {"NC": ()}
    readiness = ModuleType("database.daedalus_readiness")
    readiness.price_dates = lambda **kwargs: set()
    monkeypatch.setitem(sys.modules, "database.daedalus_readiness", readiness)
    assert market_checks(
        connection=None, selected={"NC": ()}, target=date(2026, 12, 4), recent=(date(2026, 12, 4),)
    ) == ["NC: no registered instruments"]
