"""Concise operational reporting for Ikaros candidate-first daily updates.

This module does not access a database or make network requests. Worker processes
append JSONL sequentially; full source errors are retained for diagnosis.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Iterable


# Names used in operational messages; never classify missing HTML as no trades.
REASONS = {
    "NO_OHLCV_TABLE": "missing/unrecognized OHLCV table (not confirmed no-trades)",
    "CONNECTION_TIMEOUT": "connection timeout",
    "CONNECTION_RESET": "connection reset by remote host",
    "HTTP_429": "HTTP 429 (rate limited)",
    "HTTP_403": "HTTP 403 (access denied)",
    "HTTP_5XX": "HTTP server error",
    "ACCESS_CHALLENGE": "CAPTCHA/browser challenge",
    "EMPTY_RESPONSE": "empty source response",
    "SOURCE_UNAVAILABLE": "source unavailable",
    "OTHER": "other source error",
}


def classify_failure(description: str) -> str:
    """Classify messages without dropping their full diagnostic text."""
    s = description.casefold()
    if "expected exactly one historical ohlcv table; found 0" in s or (
        "ohlcv" in s and ("table missing" in s or "table not found" in s)
    ):
        return "NO_OHLCV_TABLE"
    if "429" in s and ("http" in s or "status" in s or "too many requests" in s):
        return "HTTP_429"
    if "403" in s and ("http" in s or "status" in s or "forbidden" in s):
        return "HTTP_403"
    if re.search(r"\b5\d\d\b", s) and ("http" in s or "status" in s):
        return "HTTP_5XX"
    if any(
        w in s for w in ("connectionreseterror", "connection reset", "connection aborted", "10054")
    ):
        return "CONNECTION_RESET"
    if any(w in s for w in ("connecttimeout", "readtimeout", "timed out", "timeout", "timedout")):
        return "CONNECTION_TIMEOUT"
    if any(w in s for w in ("captcha", "checking your browser", "access challenge")):
        return "ACCESS_CHALLENGE"
    if "empty historical page" in s or "empty source response" in s:
        return "EMPTY_RESPONSE"
    if "connection refused" in s or "name resolution" in s or "dns" in s:
        return "SOURCE_UNAVAILABLE"
    return "OTHER"


def parse_failure(error: str, *, dataset: str, start: str, end: str) -> dict[str, Any]:
    """Parse existing StageReport.errors string formats across datasets."""
    header, separator, detail = error.partition(": ")
    if not separator:
        header, detail = "UNKNOWN", error
    pieces = header.split()
    if len(pieces) >= 2:
        if pieces[0] == "NBP":
            provider, symbol = "NBP", " ".join(pieces[1:])
        else:
            provider, symbol = pieces[-1], " ".join(pieces[:-1])
    else:
        provider, symbol = (pieces[0] if pieces else "UNKNOWN"), "-"
    return {
        "kind": "source_failure",
        "dataset": dataset,
        "start": start,
        "end": end,
        "symbol": symbol,
        "provider": provider.upper(),
        "reason": classify_failure(detail),
        "message": detail[:8000],
    }


def report_path(*, project_root: Path, target: str) -> Path:
    """Generate a unique path without creating directories during a dry run."""
    import os

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    return (
        project_root / "output" / "ingestion_logs" / f"update_{target}_{stamp}_{os.getpid()}.jsonl"
    )


def append_events(path: Path, events: Iterable[dict[str, Any]]) -> None:
    """Append worker results; daily updater runs workers sequentially."""
    rows = list(events)
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


def read_events(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    with path.open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def summarize_failures(events: Iterable[dict[str, Any]], *, max_examples: int = 3) -> list[str]:
    groups: dict[tuple[str, str, str], list[str]] = defaultdict(list)
    for event in events:
        if event.get("kind") != "source_failure":
            continue
        key = (
            str(event.get("dataset", "?")),
            str(event.get("provider", "?")),
            str(event.get("reason", "OTHER")),
        )
        groups[key].append(str(event.get("symbol", "?")))
    lines = []
    for (dataset, provider, reason), symbols in sorted(
        groups.items(), key=lambda item: (-len(item[1]), item[0])
    ):
        unique = list(dict.fromkeys(symbols))
        examples = ", ".join(unique[:max_examples])
        tail = f", +{len(unique) - max_examples} others" if len(unique) > max_examples else ""
        lines.append(
            f"{dataset} / {provider}: {len(symbols)} {REASONS.get(reason, reason)}; "
            f"e.g. {examples}{tail}"
        )
    return lines


def summarize_daily(events: Iterable[dict[str, Any]]) -> list[str]:
    records = list(events)
    by_dataset: dict[str, Counter[str]] = defaultdict(Counter)
    for rec in records:
        kind = rec.get("kind")
        if kind not in {"staged", "promoted"}:
            continue
        dataset = str(rec["dataset"])
        stats = by_dataset[dataset]
        if kind == "staged":
            stats["jobs"] += 1
            for key in ("instruments", "observed", "new_candidates", "source_errors"):
                stats[key] += int(rec.get(key, 0))
        elif kind == "promoted":
            for key in ("considered", "inserted", "existing", "conflicts", "invalid"):
                stats[key] += int(rec.get(key, 0))
    lines = []
    for dataset, s in sorted(by_dataset.items()):
        status = "PARTIAL/SOURCE ISSUES" if s["source_errors"] else "NO SOURCE ERRORS REPORTED"
        if s["conflicts"] or s["invalid"]:
            status += ", PROMOTION ISSUES"
        lines.append(
            f"{dataset}: jobs={s['jobs']} instruments={s['instruments']} "
            f"observed={s['observed']} staged_new={s['new_candidates']} "
            f"published={s['inserted']} existing={s['existing']} "
            f"conflicts={s['conflicts']} invalid={s['invalid']} "
            f"source_errors={s['source_errors']} [{status}]"
        )
    return lines
