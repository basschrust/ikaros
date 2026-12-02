"""Pure deterministic tests for concise source-failure reporting."""

from pathlib import Path

from ikaros_app.update_reporting import (
    append_events,
    classify_failure,
    parse_failure,
    read_events,
    summarize_daily,
    summarize_failures,
)


def test_common_biznesradar_failure_categories() -> None:
    assert (
        classify_failure("Expected exactly one historical OHLCV table; found 0") == "NO_OHLCV_TABLE"
    )
    assert (
        classify_failure("HTTPSConnectionPool ... ConnectTimeoutError (connect timeout=25)")
        == "CONNECTION_TIMEOUT"
    )
    assert classify_failure("ConnectionResetError(10054, remote peer)") == "CONNECTION_RESET"
    assert classify_failure("HTTP status 429 Too Many Requests") == "HTTP_429"
    assert classify_failure("Unknown upstream error") == "OTHER"


def test_failure_grouping_is_compact_and_retains_symbol_samples() -> None:
    errors = [
        "OW20A BIZNESRADAR: Expected exactly one historical OHLCV table; found 0",
        "OW20B BIZNESRADAR: Expected exactly one historical OHLCV table; found 0",
        "OW20C BIZNESRADAR: Expected exactly one historical OHLCV table; found 0",
        "OW20D BIZNESRADAR: Expected exactly one historical OHLCV table; found 0",
        "FW20Z2620 BOSSA: HTTP status 429 Too Many Requests",
    ]
    events = [
        parse_failure(x, dataset="DERIVATIVES", start="2026-11-27", end="2026-11-27")
        for x in errors
    ]
    lines = summarize_failures(events)
    assert len(lines) == 2
    assert "4 missing/unrecognized OHLCV table" in lines[0]
    assert "OW20A, OW20B, OW20C, +1 others" in lines[0]
    assert "not confirmed no-trades" in lines[0]
    assert "1 HTTP 429" in lines[1]


def test_jsonl_log_contains_full_exception_but_summary_does_not(tmp_path: Path) -> None:
    error = "OW20U274400 BIZNESRADAR: HTTPSConnectionPool (... at 0x16d481bc740) timed out"
    event = parse_failure(error, dataset="DERIVATIVES", start="2026-11-27", end="2026-11-27")
    file = tmp_path / "sub" / "report.jsonl"
    append_events(file, [event])
    got = read_events(file)
    assert got == [event]
    assert "0x16d481bc740" in file.read_text()
    assert "0x16d481bc740" not in " ".join(summarize_failures(got))


def test_daily_summary_is_clear_about_partial_sources_and_conflicts() -> None:
    items = [
        {
            "kind": "staged",
            "dataset": "DERIVATIVES",
            "instruments": 30,
            "observed": 5,
            "new_candidates": 1,
            "source_errors": 24,
        },
        {
            "kind": "staged",
            "dataset": "DERIVATIVES",
            "instruments": 30,
            "observed": 3,
            "new_candidates": 3,
            "source_errors": 2,
        },
        {
            "kind": "promoted",
            "dataset": "DERIVATIVES",
            "considered": 8,
            "inserted": 4,
            "existing": 3,
            "conflicts": 1,
            "invalid": 0,
        },
    ]
    assert summarize_daily(items) == [
        "DERIVATIVES: jobs=2 instruments=60 observed=8 staged_new=4 "
        "published=4 existing=3 conflicts=1 invalid=0 source_errors=26 "
        "[PARTIAL/SOURCE ISSUES, PROMOTION ISSUES]"
    ]


def test_nbp_failure_parsed_without_invented_symbol() -> None:
    event = parse_failure(
        "NBP 2026-11-27..2026-11-27: network failure",
        dataset="FX",
        start="2026-11-27",
        end="2026-11-27",
    )
    assert event["provider"] == "NBP"
    assert event["symbol"] == "2026-11-27..2026-11-27"
