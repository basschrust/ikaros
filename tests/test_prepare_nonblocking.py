"""Offline checks for DB handoff and bounded, cancellable quiet workers."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from dataclasses import dataclass
from types import ModuleType, SimpleNamespace
import os
import sys
import time


from run.backfill_local import (
    BackfillJob,
    _supervised_worker,
    _short_worker_problem,
    execute_jobs,
)


def test_compat_routing_and_release_flag(tmp_path: Path) -> None:
    seen: list[list[str]] = []

    def runner(cmd, **kwargs):
        seen.append(cmd)
        return SimpleNamespace(returncode=0)

    jobs = [BackfillJob("FX", date(2026, 11, 30), date(2026, 11, 30), ("EURPLN=X",))]
    result = execute_jobs(
        jobs=jobs,
        project_root=tmp_path,
        write=True,
        fail_fast=False,
        quiet=False,
        release_db_during_fetch=True,
        runner=runner,
    )
    assert result == 0
    assert "--release-db-during-fetch" in seen[0]
    assert "--release-db-during-fetch" not in seen[1]
    assert seen[0][-1] == "--write"


def test_supervised_worker_writes_bytes_not_capture(tmp_path: Path) -> None:
    trace = tmp_path / "prepare.log"
    rc = _supervised_worker(
        command=[sys.executable, "-c", "import sys;sys.stdout.buffer.write(b'hello\\n')"],
        project_root=tmp_path,
        environment=os.environ.copy(),
        details_path=trace,
        label="STAGE TEST",
        timeout_seconds=10,
        heartbeat_seconds=1,
    )
    assert rc == 0
    assert b"hello\n" in trace.read_bytes()


def test_supervised_worker_timeout_kills_worker(tmp_path: Path) -> None:
    trace = tmp_path / "prepare_timeout.log"
    started = time.monotonic()
    result = _supervised_worker(
        command=[sys.executable, "-c", "import time;time.sleep(30)"],
        project_root=tmp_path,
        environment=os.environ.copy(),
        details_path=trace,
        label="STAGE TOO SLOW",
        timeout_seconds=1,
        heartbeat_seconds=1,
    )
    assert result == 124
    assert time.monotonic() - started < 8


def test_errors_stay_compact():
    assert (
        _short_worker_problem("Traceback (most recent call last):\nSOURCE FX YFINANCE unavailable")
        == "SOURCE FX YFINANCE unavailable"
    )


def test_fetch_market_does_not_hold_database(monkeypatch):
    @dataclass(frozen=True)
    class Report:
        instruments: int
        observations: int
        newly_stored: int
        errors: tuple[str, ...]

    # The real modules expose these same signatures. The fakes intentionally
    # reject reading external providers while any repository is still open.
    def fake(name, **objects):
        mod = ModuleType(name)
        for k, v in objects.items():
            setattr(mod, k, v)
        monkeypatch.setitem(sys.modules, name, mod)
        return mod

    fake("ingestion.candidate_stage_job", StageReport=Report)
    from ingestion import candidate_stage_unlocked as stage

    monkeypatch.setattr(stage, "StageReport", Report)

    active = [0]
    added = []

    class Repository:
        connection = object()

        def __enter__(self):
            assert active[0] == 0
            active[0] += 1
            return self

        def __exit__(self, *_a):
            active[0] -= 1

    mapping = SimpleNamespace(
        provider_code="BIZNESRADAR",
        provider_symbol="FW20Z2620",
        valid_from=date(2025, 1, 1),
        valid_to=None,
    )

    def lookup(_c, _kind, **_kw):
        assert active[0] == 1
        return {"FW20Z2620": [mapping]}

    def fetch(_symbol, _first, _last):
        assert active[0] == 0
        return [
            SimpleNamespace(
                day=date(2026, 11, 30),
                open=Decimal("4"),
                high=Decimal("5"),
                low=Decimal("3"),
                close=Decimal("4"),
                volume=100,
            )
        ]

    def store(_c, *, candidate, **_kw):
        assert active[0] == 1
        added.append(candidate)
        return True

    fake(
        "database.market_quote_pipeline",
        load_mappings=lookup,
        make_candidate=lambda *_a: "candidate",
    )
    fake("database.candidate_stage_queries", store_market_candidate=store)
    fake(
        "ingestion.market_quote_feeds",
        default_feeds=lambda _kind: {"BIZNESRADAR": SimpleNamespace(history=fetch)},
    )
    got = stage.stage_without_long_lock(
        open_repository=Repository,
        dataset="DERIVATIVES",
        symbols=["FW20Z2620"],
        start=date(2026, 11, 30),
        end=date(2026, 11, 30),
        backend="duckdb",
        write=True,
    )
    assert got.instruments == 1 and got.observations == 1 and got.newly_stored == 1
    assert added == ["candidate"]
    assert active[0] == 0


def test_fetch_fx_releases_database_and_commits_afterward(monkeypatch):
    import pandas as pd
    from ingestion import candidate_stage_unlocked as stage_module

    active = [0]
    commits = []

    class Repo:
        connection = object()

        def __enter__(self):
            assert active[0] == 0
            active[0] += 1
            return self

        def __exit__(self, *_a):
            active[0] -= 1

    def fake(name, **objects):
        mod = ModuleType(name)
        for k, v in objects.items():
            setattr(mod, k, v)
        monkeypatch.setitem(sys.modules, name, mod)

    fake("database.candidate_catalog", fx_pairs=lambda _c, **kw: {"EURPLN=X": 42})
    fake("ikaros_app.update", YAHOO_FX={"EURPLN=X"})

    def download(_symbol, **kw):
        assert active[0] == 0
        return pd.DataFrame(
            [
                {
                    "date": date(2026, 11, 30),
                    "open": 4.2,
                    "high": 4.3,
                    "low": 4.1,
                    "close": 4.25,
                    "volume": None,
                },
            ]
        )

    fake("run.ingest_fx_rates", fetch_fx_history=download)
    fake(
        "database.candidate_observations",
        Observation=lambda *args, **kwargs: SimpleNamespace(args=args, kwargs=kwargs),
        stage=lambda conn, observations, **kw: (
            commits.append((active[0], observations)) or (len(observations), len(observations))
        ),
    )
    report = stage_module.stage_without_long_lock(
        open_repository=Repo,
        dataset="FX",
        symbols=["EURPLN=X"],
        start=date(2026, 11, 30),
        end=date(2026, 11, 30),
        backend="duckdb",
        write=True,
    )
    assert report.observations == report.newly_stored == 1
    assert commits[0][0] == 1 and active[0] == 0
    assert commits[0][1][0].args[1] == "EURPLN=X"
