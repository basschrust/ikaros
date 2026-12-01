"""CLI-level regression checks: no SQL/network/real database required."""

from __future__ import annotations

from datetime import date
import logging
import os
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

from ikaros_app.update_reporting import append_events, read_events


def _fake_database(monkeypatch, tmp_path: Path) -> None:
    config = ModuleType("config.config")
    config.PROJECT_ROOT = tmp_path
    config.load_config = lambda _name: {"database": {"driver": "duckdb"}}
    factory = ModuleType("database.repositories.factory")

    class Repo:
        connection = object()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    factory.repository_from_config = lambda _cfg: Repo()
    monkeypatch.setitem(sys.modules, "config.config", config)
    monkeypatch.setitem(sys.modules, "database.repositories.factory", factory)


def test_direct_stage_summarizes_errors_once(monkeypatch, tmp_path, capsys) -> None:
    from run import stage_candidates

    _fake_database(monkeypatch, tmp_path)
    source = ModuleType("ingestion.candidate_stage_job")

    def fake_stage(_connection, **_kwargs):
        logging.getLogger("ingestion.candidate_stage_job").warning(
            "SOURCE FAILURE OW20X BIZNESRADAR: timed out"
        )
        return SimpleNamespace(
            instruments=3,
            observations=1,
            newly_stored=1,
            errors=(
                "OW20X BIZNESRADAR: Expected exactly one historical OHLCV table; found 0",
                "OW20Y BIZNESRADAR: Expected exactly one historical OHLCV table; found 0",
                "OW20Z BIZNESRADAR: HTTPSConnectionPool ... ConnectTimeoutError at 0xABC123",
            ),
        )

    source.run_stage = fake_stage
    monkeypatch.setitem(sys.modules, "ingestion.candidate_stage_job", source)
    monkeypatch.delenv("IKAROS_DAILY_REPORT", raising=False)
    assert (
        stage_candidates.main(
            ["--dataset", "DERIVATIVES", "--start", "2026-11-27", "--end", "2026-11-27", "--write"]
        )
        == 0
    )
    out = capsys.readouterr()
    assert "source_errors=3" in out.out
    assert "2 missing/unrecognized OHLCV table" in out.out
    assert "1 connection timeout" in out.out
    assert "0xABC123" not in out.out + out.err
    logs = list((tmp_path / "output" / "ingestion_logs").glob("*.jsonl"))
    assert len(logs) == 1
    assert len(read_events(logs[0])) == 4


def test_daily_worker_emits_no_error_spam_but_writes_report(monkeypatch, tmp_path, capsys) -> None:
    from run import stage_candidates

    _fake_database(monkeypatch, tmp_path)
    source = ModuleType("ingestion.candidate_stage_job")
    source.run_stage = lambda _c, **_kw: SimpleNamespace(
        instruments=30,
        observations=2,
        newly_stored=1,
        errors=("OW20A BIZNESRADAR: ConnectTimeoutError(...)",),
    )
    monkeypatch.setitem(sys.modules, "ingestion.candidate_stage_job", source)
    logfile = tmp_path / "daily.jsonl"
    monkeypatch.setenv("IKAROS_DAILY_REPORT", str(logfile))
    assert (
        stage_candidates.main(
            ["--dataset", "DERIVATIVES", "--start", "2026-11-27", "--end", "2026-11-27", "--write"]
        )
        == 0
    )
    assert capsys.readouterr().out == ""
    assert len(read_events(logfile)) == 2


def test_promotion_daily_worker_preserves_outcome(monkeypatch, tmp_path, capsys) -> None:
    from run import promote_candidates

    _fake_database(monkeypatch, tmp_path)
    promotion = ModuleType("database.candidate_promotion")
    promotion.promote_dataset = lambda *_a, **_kw: SimpleNamespace(
        considered=4,
        promoted=1,
        identical=2,
        conflicts=1,
        invalid=0,
    )
    monkeypatch.setitem(sys.modules, "database.candidate_promotion", promotion)
    logfile = tmp_path / "daily.jsonl"
    monkeypatch.setenv("IKAROS_DAILY_REPORT", str(logfile))
    assert (
        promote_candidates.main(
            ["--dataset", "DERIVATIVES", "--start", "2026-11-27", "--end", "2026-11-27", "--write"]
        )
        == 1
    )
    assert capsys.readouterr().out == ""
    assert read_events(logfile)[0]["conflicts"] == 1


def test_daily_parent_keeps_worker_arguments_exit_codes_and_env(
    monkeypatch, tmp_path, caplog
) -> None:
    from run import update_all

    _fake_database(monkeypatch, tmp_path)
    repair = ModuleType("ikaros_app.gap_repair")
    repair.gap_repair_jobs = lambda *_a, **_kw: ([], {})
    repair.missing_sessions = lambda *_a, **_kw: {}
    monkeypatch.setitem(sys.modules, "ikaros_app.gap_repair", repair)
    monkeypatch.setattr(update_all, "yesterday_warsaw", lambda: date(2026, 12, 1))
    monkeypatch.setattr(
        update_all, "fetch_inventory", lambda _c, _d: [SimpleNamespace(symbol="PZU.WA")]
    )
    from ikaros_app.update import Job

    fakejob = Job("GPW", ("PZU.WA",), date(2026, 11, 27), date(2026, 11, 27), ())
    monkeypatch.setattr(
        update_all,
        "build_plan",
        lambda *_a, **_k: SimpleNamespace(jobs=[fakejob], skipped=[], target=date(2026, 11, 27)),
    )
    calls = []

    def worker(cmd):
        calls.append(cmd)
        path = Path(os.environ["IKAROS_DAILY_REPORT"])
        if cmd[2] == "run.stage_candidates":
            append_events(
                path,
                [
                    {
                        "kind": "staged",
                        "dataset": "GPW",
                        "instruments": 1,
                        "observed": 1,
                        "new_candidates": 1,
                        "source_errors": 0,
                    },
                ],
            )
        else:
            append_events(
                path,
                [
                    {
                        "kind": "promoted",
                        "dataset": "GPW",
                        "considered": 1,
                        "inserted": 1,
                        "existing": 0,
                        "conflicts": 0,
                        "invalid": 0,
                    },
                ],
            )
        return 0

    monkeypatch.setattr(update_all.subprocess, "call", worker)
    monkeypatch.delenv("IKAROS_DAILY_REPORT", raising=False)
    with caplog.at_level(logging.INFO):
        assert update_all.main(["--through", "2026-11-27", "--datasets", "GPW", "--write"]) == 0
    assert [cmd[2] for cmd in calls] == ["run.stage_candidates", "run.promote_candidates"]
    assert all(cmd[-1] == "--write" for cmd in calls)
    assert "RESULT GPW" in caplog.text
    assert "published=1" in caplog.text
    assert "IKAROS_DAILY_REPORT" not in os.environ
