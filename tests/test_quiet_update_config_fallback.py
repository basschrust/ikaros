"""The quiet CLI must work with minimal config stubs used in integration tests.

No network connections or databases are needed.
"""

from __future__ import annotations

from datetime import date
import os
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

from ikaros_app.update_reporting import append_events, read_events


def _config_without_root(monkeypatch) -> None:
    package = ModuleType("config")
    package.__path__ = []
    config = ModuleType("config.config")
    # Deliberately omit PROJECT_ROOT: this is how gap-repair tests stub config.
    config.load_config = lambda _name: {"database": {"driver": "snowflake"}}
    factory = ModuleType("database.repositories.factory")

    class Repo:
        connection = object()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    factory.repository_from_config = lambda _cfg: Repo()
    monkeypatch.setitem(sys.modules, "config", package)
    monkeypatch.setitem(sys.modules, "config.config", config)
    monkeypatch.setitem(sys.modules, "database.repositories.factory", factory)


def test_daily_update_config_stub_without_project_root(monkeypatch, tmp_path: Path) -> None:
    from ikaros_app.update import Job
    from run import update_all

    _config_without_root(monkeypatch)
    repairs = ModuleType("ikaros_app.gap_repair")
    repairs.gap_repair_jobs = lambda *_a, **_kw: ([], {})
    repairs.missing_sessions = lambda *_a, **_kw: {}
    monkeypatch.setitem(sys.modules, "ikaros_app.gap_repair", repairs)
    monkeypatch.setattr(update_all, "yesterday_warsaw", lambda: date(2026, 11, 19))
    monkeypatch.setattr(
        update_all, "fetch_inventory", lambda *_args: [SimpleNamespace(symbol="PZU.WA")]
    )
    sample = Job("GPW", ("PZU.WA",), date(2026, 11, 18), date(2026, 11, 18), ())
    monkeypatch.setattr(
        update_all,
        "build_plan",
        lambda *_a, **_kw: SimpleNamespace(jobs=[sample], skipped=[]),
    )

    roots = []

    def fake_report_path(*, project_root: Path, target: str) -> Path:
        roots.append(project_root)
        return tmp_path / f"report_{target}.jsonl"

    monkeypatch.setattr(update_all, "report_path", fake_report_path)

    def worker(command: list[str]) -> int:
        path = Path(os.environ["IKAROS_DAILY_REPORT"])
        if command[2] == "run.stage_candidates":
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
                    }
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
                    }
                ],
            )
        return 0

    monkeypatch.setattr(update_all.subprocess, "call", worker)
    assert update_all.main(["--datasets", "GPW", "--through", "2026-11-18", "--write"]) == 0
    assert roots == [Path(update_all.__file__).resolve().parents[1]]
    assert len(read_events(tmp_path / "report_2026-11-18.jsonl")) == 2


def test_stage_candidates_config_stub_without_project_root(monkeypatch, tmp_path: Path) -> None:
    from run import stage_candidates

    _config_without_root(monkeypatch)
    ingestion = ModuleType("ingestion.candidate_stage_job")
    ingestion.run_stage = lambda *_args, **_kw: SimpleNamespace(
        instruments=1,
        observations=1,
        newly_stored=1,
        errors=(),
    )
    monkeypatch.setitem(sys.modules, "ingestion.candidate_stage_job", ingestion)
    monkeypatch.delenv("IKAROS_DAILY_REPORT", raising=False)
    roots = []

    def fake_report_path(*, project_root: Path, target: str) -> Path:
        roots.append(project_root)
        return tmp_path / f"report_{target}.jsonl"

    monkeypatch.setattr(stage_candidates, "report_path", fake_report_path)
    assert (
        stage_candidates.main(
            [
                "--dataset",
                "DERIVATIVES",
                "--symbols",
                "FW20Z2620",
                "--start",
                "2026-11-18",
                "--end",
                "2026-11-18",
                "--write",
            ]
        )
        == 0
    )
    assert roots == [Path(stage_candidates.__file__).resolve().parents[1]]
    assert read_events(tmp_path / "report_2026-11-18.jsonl")[0]["new_candidates"] == 1
