"""Offline regression tests for automatic PLN financing in Ikaros scenarios."""

from datetime import date
from pathlib import Path
import sqlite3

import pytest

from database.pln_curve import curve_readiness
from run.prepare_daedalus import (
    FINANCING_SCENARIOS,
    SCENARIOS,
    financing_issues,
    financing_series,
    prepare_financing,
    store_financing_history,
)


TARGET = date(2026, 12, 9)


def demo_rates() -> sqlite3.Connection:
    connection = sqlite3.connect(":memory:")
    connection.execute(
        'CREATE TABLE "RATE_OBSERVATIONS" ("SERIES_ID" TEXT, "DATE" DATE, "RATE" REAL)'
    )
    for stamp in ("2026-12-07", "2026-12-08"):
        connection.executemany(
            'INSERT INTO "RATE_OBSERVATIONS" VALUES (?, ?, ?)',
            [
                ("POLSTR_ON_PLN", stamp, 0.035),
                ("POLSTR_COMPOUNDED_1M_PLN", stamp, 0.036),
                ("POLSTR_COMPOUNDED_3M_PLN", stamp, 0.038),
                ("POLSTR_COMPOUNDED_6M_PLN", stamp, 0.04),
            ],
        )
    connection.commit()
    return connection


def test_financing_scenarios_share_four_official_polstr_series():
    assert FINANCING_SCENARIOS == {"wig20", "gpw", "newconnect", "whole_universe"}
    assert FINANCING_SCENARIOS <= set(SCENARIOS)
    assert "fx" not in FINANCING_SCENARIOS
    assert financing_series() == tuple(
        sorted(
            (
                "POLSTR_ON_PLN",
                "POLSTR_COMPOUNDED_1M_PLN",
                "POLSTR_COMPOUNDED_3M_PLN",
                "POLSTR_COMPOUNDED_6M_PLN",
            )
        )
    )


def test_financing_history_produces_dated_one_year_nodes_idempotently():
    with demo_rates() as connection:
        assert financing_issues(connection=connection, target=TARGET)
        built, unavailable = store_financing_history(
            connection=connection, start=date(2026, 12, 7), target=TARGET
        )
        assert built == 2
        assert unavailable == 1
        assert financing_issues(connection=connection, target=TARGET) == []
        points = connection.execute(
            'SELECT "TENOR", "MATURITY_DATE", "DISCOUNT_FACTOR" '
            'FROM "PLN_YIELD_CURVE_NODES" WHERE "AS_OF"=?',
            (TARGET,),
        ).fetchall()
        assert len(points) == 6
        year = next((m, float(df)) for t, m, df in points if t == "1Y")
        assert year[0] == "2027-12-09"
        assert 0 < year[1] < 1
        assert store_financing_history(
            connection=connection, start=date(2026, 12, 7), target=TARGET
        ) == (0, 1)


def test_curve_excludes_same_day_compounded_observations():
    from database.pln_curve import calculate_nodes

    with demo_rates() as connection:
        connection.execute(
            'INSERT INTO "RATE_OBSERVATIONS" VALUES (?, ?, ?)',
            ("POLSTR_COMPOUNDED_6M_PLN", TARGET.isoformat(), 0.15),
        )
        nodes, quality = calculate_nodes(connection, as_of=TARGET)
        assert quality == "BACKWARD_LOOKING_PROXY"
        six_month = next(node for node in nodes if node.tenor == "6M")
        assert six_month.zero_rate == pytest.approx(0.04)
        assert six_month.input_date == date(2026, 12, 8)


def test_no_invented_financing_curve_when_only_same_day_fixing_exists():
    with sqlite3.connect(":memory:") as connection:
        connection.execute(
            'CREATE TABLE "RATE_OBSERVATIONS" ("SERIES_ID" TEXT, "DATE" DATE, "RATE" REAL)'
        )
        connection.execute(
            'INSERT INTO "RATE_OBSERVATIONS" VALUES (?, ?, ?)',
            ("POLSTR_ON_PLN", TARGET.isoformat(), 0.035),
        )
        with pytest.raises(ValueError, match="missing unique 1Y discount node"):
            store_financing_history(connection=connection, start=TARGET, target=TARGET)


def test_financing_runs_existing_rates_stage_promote_and_stores_curves(monkeypatch, tmp_path):
    from run import prepare_daedalus as prep

    executions = []
    stored = []

    class Repo:
        connection = object()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    def execute_jobs(**kwargs):
        executions.append(kwargs)
        return 0

    def store_financing_history(**kwargs):
        stored.append(kwargs)

    monkeypatch.setattr(prep, "store_financing_history", store_financing_history)
    status, problems = prepare_financing(
        start=date(2026, 10, 1),
        target=TARGET,
        project_root=tmp_path,
        settings={"database": {"driver": "duckdb"}},
        open_repository=lambda settings: Repo(),
        execute_jobs=execute_jobs,
        backfill_job=lambda *args: args,
        verbose=False,
        worker_timeout=180,
    )
    assert status == 0 and not problems
    assert len(executions) == 1
    assert executions[0]["jobs"][0][:3] == ("RATES", date(2026, 10, 1), TARGET)
    assert set(executions[0]["jobs"][0][3]) == set(financing_series())
    assert executions[0]["release_db_during_fetch"] is False
    assert stored[0]["target"] == TARGET


def test_financing_missing_target_fails_even_after_successful_stage(monkeypatch, tmp_path):
    from run import prepare_daedalus as prep

    def absent(**_kwargs):
        raise ValueError("PLN financing: no stored POLSTR curve")

    monkeypatch.setattr(prep, "store_financing_history", absent)

    class Repo:
        connection = object()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    status, problems = prepare_financing(
        start=date(2026, 10, 1),
        target=TARGET,
        project_root=Path(tmp_path),
        settings={},
        open_repository=lambda settings: Repo(),
        execute_jobs=lambda **kwargs: 0,
        backfill_job=lambda *args: args,
        verbose=False,
        worker_timeout=180,
    )
    assert status == 0
    assert len(problems) == 1
    assert "no stored POLSTR curve" in problems[0]


def test_reference_only_financing_still_uses_registered_rates_catalog():
    assert financing_series()
    assert "newconnect" in SCENARIOS
    with demo_rates() as connection:
        assert curve_readiness(connection, as_of=TARGET)
