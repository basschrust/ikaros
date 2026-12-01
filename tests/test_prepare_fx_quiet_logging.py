"""Offline regression tests for quiet Ikaros preparation and FX source failures."""

from __future__ import annotations

from datetime import date
import logging
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest


def test_openbb_empty_data_becomes_short_source_error_without_vendor_chatter(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from openbb_core.provider.utils.errors import EmptyDataError
    from run import ingest_fx_rates

    def no_data(**_kwargs: object) -> object:
        print("1 Failed download: ['EURPLN=X']: possibly delisted")
        logging.getLogger("yfinance").error("Cookie/crumb fetch failed (DNSError)")
        raise EmptyDataError()

    monkeypatch.delenv("IKAROS_VERBOSE", raising=False)
    monkeypatch.setattr(
        ingest_fx_rates,
        "obb",
        SimpleNamespace(currency=SimpleNamespace(price=SimpleNamespace(historical=no_data))),
    )
    with pytest.raises(RuntimeError, match="no FX quotes from Yahoo/OpenBB"):
        ingest_fx_rates.fetch_fx_history("EURPLN=X", start_date="2026-11-26", end_date="2026-12-01")
    captured = capsys.readouterr()
    assert "possibly delisted" not in captured.out + captured.err
    assert "Cookie/crumb" not in captured.out + captured.err


def test_empty_fx_dataframe_is_reported_as_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    from run import ingest_fx_rates

    monkeypatch.setattr(
        ingest_fx_rates,
        "obb",
        SimpleNamespace(
            currency=SimpleNamespace(
                price=SimpleNamespace(
                    historical=lambda **_kwargs: SimpleNamespace(
                        to_dataframe=lambda: pd.DataFrame()
                    )
                )
            )
        ),
    )
    with pytest.raises(RuntimeError, match="empty data frame"):
        ingest_fx_rates.fetch_fx_history("EURPLN=X", start_date="2026-11-26")


def test_unexpected_provider_programming_exception_not_mislabeled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from run import ingest_fx_rates

    def broken(**_kwargs: object) -> object:
        raise ValueError("unexpected parsing bug")

    monkeypatch.setattr(
        ingest_fx_rates,
        "obb",
        SimpleNamespace(currency=SimpleNamespace(price=SimpleNamespace(historical=broken))),
    )
    with pytest.raises(ValueError, match="unexpected parsing bug"):
        ingest_fx_rates.fetch_fx_history("EURPLN=X")


def test_quiet_prepare_captures_worker_trace_and_preserves_nonzero_exit(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from run.backfill_local import BackfillJob, execute_jobs

    messages: list[list[str]] = []

    def fake_runner(command: list[str], **kwargs: object) -> SimpleNamespace:
        messages.append(command)
        assert kwargs["stdout"] == subprocess.PIPE
        assert kwargs["stderr"] == subprocess.STDOUT
        if command[2] == "run.stage_candidates":
            return SimpleNamespace(
                returncode=1,
                stdout=(
                    "Traceback (most recent call last):\n"
                    "...trace internals...\n"
                    "SOURCE FX / YFINANCE: no daily FX bars for EURPLN=X\n"
                ),
            )
        pytest.fail("Never promote after a failed stage")

    job = BackfillJob("FX", date(2026, 11, 26), date(2026, 11, 30), ("EURPLN=X",))
    with caplog.at_level(logging.INFO):
        outcome = execute_jobs(
            jobs=[job],
            project_root=tmp_path,
            write=True,
            fail_fast=False,
            quiet=True,
            runner=fake_runner,
        )
    assert outcome == 1
    assert len(messages) == 1
    assert "SOURCE FX / YFINANCE" in caplog.text
    assert "Traceback (most recent" not in caplog.text
    traces = list((tmp_path / "output" / "ingestion_logs").glob("prepare_*.log"))
    assert len(traces) == 1
    assert "Traceback (most recent" in traces[0].read_text(encoding="utf-8")


def test_verbose_prepare_retains_worker_streaming_contract(tmp_path: Path) -> None:
    from run.backfill_local import BackfillJob, execute_jobs

    def fake_runner(_command: list[str], **kwargs: object) -> SimpleNamespace:
        assert "stdout" not in kwargs and "stderr" not in kwargs
        return SimpleNamespace(returncode=0)

    job = BackfillJob("FX", date(2026, 11, 30), date(2026, 11, 30), ("EURPLN=X",))
    assert (
        execute_jobs(
            jobs=[job],
            project_root=tmp_path,
            write=True,
            fail_fast=True,
            quiet=False,
            runner=fake_runner,
        )
        == 0
    )
