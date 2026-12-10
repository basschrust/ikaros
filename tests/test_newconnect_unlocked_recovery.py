"""Offline regression tests for NC unlocked staging and sparse-history readiness."""

from __future__ import annotations

from datetime import date, timedelta
from types import ModuleType, SimpleNamespace
import sys

import pytest

from run.prepare_daedalus import newconnect_readiness, report_newconnect
from ingestion import candidate_stage_unlocked as unlocked
from database import daedalus_readiness
from ingestion.candidate_stage_job import StageReport


@pytest.fixture(autouse=True)
def stub_readiness(monkeypatch):
    # Patch the real module attribute; never replace modules in sys.modules.
    monkeypatch.setattr(daedalus_readiness, "price_dates", lambda **kwargs: set())


def test_newconnect_sparse_history_is_allowed(monkeypatch, capsys):
    readiness = daedalus_readiness

    target = date(2026, 12, 9)
    mapping = {
        "GOOD.WA": {target - timedelta(days=i) for i in range(32)},
        "GAPPY.WA": {target - timedelta(days=2 * i) for i in range(50)},
        "SHORT.WA": {target - timedelta(days=i) for i in range(8)},
        "OLD.WA": {target - timedelta(days=30 + i) for i in range(40)},
        "ABSENT.WA": set(),
    }

    def dates(*, connection, dataset, symbol, target):
        assert dataset == "GPW"
        return mapping[symbol]

    monkeypatch.setattr(readiness, "price_dates", dates)
    errors, excluded = newconnect_readiness(
        connection=object(), symbols=tuple(mapping), target=target
    )
    assert errors == []
    assert len(excluded) == 3
    assert report_newconnect(problems=errors, excluded=excluded, status=3) == 0
    output = capsys.readouterr().out
    assert "2/5 eligible" in output
    assert "WARNING" in output
    assert "LOCAL NEWCONNECT CHECK PASSED" in output


def test_newconnect_requires_latest_real_close(monkeypatch):
    readiness = daedalus_readiness

    target = date(2026, 12, 9)
    monkeypatch.setattr(
        readiness,
        "price_dates",
        lambda **kwargs: {target - timedelta(days=i) for i in range(1, 33)},
    )
    errors, excluded = newconnect_readiness(
        connection=object(), symbols=("ONLY.WA",), target=target
    )
    assert not excluded
    assert len(errors) == 1
    assert "requested cutoff" in errors[0]
    assert report_newconnect(problems=errors, excluded=excluded, status=0) == 1


def test_newconnect_empty_registry_is_not_ready():
    errors, excluded = newconnect_readiness(
        connection=object(), symbols=(), target=date(2026, 12, 9)
    )
    assert errors and not excluded
    assert report_newconnect(problems=errors, excluded=excluded, status=0) == 1


def test_unlocked_newconnect_stages_only_nc_with_no_network_lock(monkeypatch):
    # Keep the real StageReport and the imported staging module intact.
    # Patching sys.modules here used to leak a fake StageReport into FX tests.

    opened = {"count": 0, "active": False, "writes": []}

    class Repo:
        connection = object()

        def __enter__(self):
            assert not opened["active"]
            opened["active"] = True
            opened["count"] += 1
            return self

        def __exit__(self, *args):
            opened["active"] = False

    def mappings(conn, *, venue, symbols):
        assert venue == "NC"
        assert symbols == ["GMV.WA"]
        assert opened["active"]
        return [
            SimpleNamespace(
                asset_id=3,
                canonical_symbol="GMV.WA",
                provider_symbol="GMV.WA",
                provider_code="YFINANCE",
                valid_from=date(2025, 1, 1),
                valid_to=None,
            )
        ]

    def history(symbol, start, end):
        assert not opened["active"]  # network call must not hold DuckDB writer lock
        return [SimpleNamespace(day=date(2026, 12, 9))]

    def stored(conn, candidates, *, backend):
        assert opened["active"]
        assert backend == "duckdb"
        opened["writes"].extend(candidates)
        return len(candidates)

    catalog = ModuleType("database.candidate_catalog")
    catalog.active_foreign_mappings = mappings
    pipeline = ModuleType("database.gpw_price_pipeline")
    pipeline.load_mappings = lambda *a, **k: (_ for _ in ()).throw(
        AssertionError("GPW-only mappings must not be used for NC")
    )
    pipeline.make_candidate = lambda mapping, candle, positive_volume: (
        mapping.canonical_symbol,
        candle.day,
        positive_volume,
    )
    queries = ModuleType("database.candidate_stage_queries")
    queries.store_equity_candidates = stored
    feeds = ModuleType("ingestion.gpw_provider_feeds")
    feeds.default_feeds = lambda: {"YFINANCE": SimpleNamespace(history=history)}
    for mod in (catalog, pipeline, queries, feeds):
        monkeypatch.setitem(sys.modules, mod.__name__, mod)

    result = unlocked.stage_without_long_lock(
        open_repository=Repo,
        dataset="NC",
        symbols=["GMV.WA"],
        start=date(2026, 12, 7),
        end=date(2026, 12, 9),
        backend="duckdb",
        write=True,
    )
    assert unlocked.StageReport is StageReport
    assert result == StageReport(1, 1, 1, ())
    assert opened["count"] == 2
    assert opened["writes"] == [("GMV.WA", date(2026, 12, 9), True)]


def test_unlocked_unknown_dataset_is_rejected():
    with pytest.raises(ValueError, match="does not support"):
        unlocked.stage_without_long_lock(
            open_repository=lambda: None,
            dataset="OTHER",
            symbols=None,
            start=date(2026, 12, 7),
            end=date(2026, 12, 9),
            backend="duckdb",
            write=False,
        )
