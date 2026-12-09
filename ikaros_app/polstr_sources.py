"""Official GPW Benchmark POLSTR observations, through candidate-first ingestion.

All 1M/3M/6M compounded benchmarks look BACKWARD and must never be treated
as forward OIS quotes. Public GPW pages can change; parsing fails closed.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation
from io import BytesIO
import re
from typing import Any

from bs4 import BeautifulSoup

from ikaros_app.rates import RateObservation, RateSeries

GPWB = "https://gpwbenchmark.pl"
STATS = GPWB + "/wartosci_i_statystyki"
DELAYED = GPWB + "/dane_opoznione"
PDF_TEMPLATE = GPWB + "/pub/BENCHMARK/files/Dane/PDF/POLSTR_{year}.pdf"

# Alphabetic source codes deliberately express the existing rate promoter's
# priority (the promoter chooses the first source code among valid candidates).
SOURCE_STATS = "GPWB_POLSTR_A_STATS"
SOURCE_DELAYED = "GPWB_POLSTR_B_DELAYED"
SOURCE_PDF = "GPWB_POLSTR_C_PDF"
SOURCES = (SOURCE_STATS, SOURCE_DELAYED, SOURCE_PDF)
FAMILY = "GPWB_POLSTR"

SERIES = {
    "polstr": ("POLSTR_ON_PLN", "ON", "OVERNIGHT_REFERENCE"),
    "polstr_1m": ("POLSTR_COMPOUNDED_1M_PLN", "1M", "COMPOUNDED_BACKWARD"),
    "polstr_3m": ("POLSTR_COMPOUNDED_3M_PLN", "3M", "COMPOUNDED_BACKWARD"),
    "polstr_6m": ("POLSTR_COMPOUNDED_6M_PLN", "6M", "COMPOUNDED_BACKWARD"),
}
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_PDF_ROW = re.compile(
    r"(?m)^\s*(\d{4}-\d{2}-\d{2})\s+"
    r"(-?\d+[.,]\d+|[-–])\s+(-?\d+[.,]\d+|[-–])\s+"
    r"(-?\d+[.,]\d+|[-–])\s+(-?\d+[.,]\d+|[-–])"
    r"(?:\s+(?:\d+[.,]\d+|[-–]))?\s*$"
)


def configured_series() -> dict[str, RateSeries]:
    return {
        sid: RateSeries(
            sid,
            FAMILY,
            "PLN",
            kind,
            tenor,
            name,
            "PUBLISHED_OVERNIGHT" if name == "polstr" else "BACKWARD_COMPOUNDED",
            "ACT/365",
        )
        for name, (sid, tenor, kind) in SERIES.items()
    }


def _decimal(value: str) -> float | None:
    value = value.strip().replace("\xa0", "").replace(" ", "")
    if value in ("", "-", "–"):
        return None
    try:
        rate = Decimal(value.replace(",", "."))
    except InvalidOperation as exc:
        raise ValueError(f"Invalid GPW Benchmark rate: {value!r}") from exc
    if not rate.is_finite() or not (Decimal("-20") < rate < Decimal("100")):
        raise ValueError(f"Out-of-range POLSTR percentage {value!r}")
    return float(rate / 100)


def _record(out: dict, day: str, values: dict[str, str]) -> None:
    if not _DATE.fullmatch(day):
        return
    stamp = date.fromisoformat(day)
    row = out.setdefault(stamp, {})
    for key, raw in values.items():
        if key not in SERIES:
            continue
        v = _decimal(raw)
        if v is not None:
            if key in row and abs(row[key] - v) > 1e-10:
                raise ValueError(f"Conflicting POLSTR {key} {day} in one source")
            row[key] = v


def parse_delayed(html: str) -> dict[date, dict[str, float]]:
    """GPW delayed table: date, ON, 1M, 3M, 6M, CI, spacer, WIRON..."""
    soup = BeautifulSoup(html, "html.parser")
    root = soup.find(id="dataDelayed") or soup
    out: dict[date, dict[str, float]] = {}
    for tr in root.find_all("tr"):
        cols = [c.get_text(" ", strip=True) for c in tr.find_all("td")]
        if len(cols) < 6 or not _DATE.fullmatch(cols[0]):
            continue
        _record(out, cols[0], dict(zip(SERIES, cols[1:5])))
    if not out:
        raise ValueError("POLSTR delayed page: no recognizable date/benchmark rows")
    return out


def parse_stats(html: str) -> dict[date, dict[str, float]]:
    """Parse *only* POLSTR sections of GPW's transposed latest-values page."""
    soup = BeautifulSoup(html, "html.parser")
    out: dict[date, dict[str, float]] = {}
    for table in soup.find_all("table"):
        title_th = table.find("th")
        title = title_th.get_text(" ", strip=True).upper() if title_th else ""
        if not title.startswith("POLSTR"):
            continue
        dates: list[str] = []
        for tr in table.find_all("tr"):
            cols = [c.get_text(" ", strip=True) for c in tr.find_all("td")]
            if len(cols) < 2:
                continue
            label, vals = cols[0], cols[1:]
            if label.startswith("Data wska"):
                dates = [x for x in vals if _DATE.fullmatch(x)]
            elif dates:
                key = None
                if title.strip() == "POLSTR" and label == "Wartość w %":
                    key = "polstr"
                elif "SKŁADAN" in title.upper() or "SKLADAN" in title.upper():
                    key = {"1M w %": "polstr_1m", "3M w %": "polstr_3m", "6M w %": "polstr_6m"}.get(
                        label
                    )
                if key:
                    for d, v in zip(dates, vals):
                        _record(out, d, {key: v})
    if not out:
        raise ValueError("POLSTR latest page: no POLSTR benchmark tables")
    return out


def parse_pdf(data: bytes) -> dict[date, dict[str, float]]:
    """Read official annual GPW PDF tables with existing pypdf dependency."""
    from pypdf import PdfReader

    out: dict[date, dict[str, float]] = {}
    try:
        for page in PdfReader(BytesIO(data)).pages:
            text = page.extract_text(extraction_mode="layout") or ""
            for match in _PDF_ROW.finditer(text):
                _record(out, match[1], dict(zip(SERIES, match.groups()[1:5])))
    except Exception as exc:
        raise ValueError("Unable to parse official annual POLSTR PDF") from exc
    if not out:
        raise ValueError("Official POLSTR PDF has no parseable historical rows")
    return out


def _history(rows: dict[date, dict[str, float]], start: date, end: date) -> list[RateObservation]:
    values = []
    for day, fields in sorted(rows.items()):
        if start <= day <= end:
            for key, rate in sorted(fields.items()):
                values.append(RateObservation(SERIES[key][0], day, rate))
    return values


class POLSTRStatsProvider:
    source = SOURCE_STATS

    def history(self, session: Any, start: date, end: date) -> list[RateObservation]:
        response = session.get(STATS, timeout=45)
        response.raise_for_status()
        return _history(parse_stats(response.text), start, end)


class POLSTRDelayedProvider:
    source = SOURCE_DELAYED

    def history(self, session: Any, start: date, end: date) -> list[RateObservation]:
        response = session.get(DELAYED, timeout=60)
        response.raise_for_status()
        return _history(parse_delayed(response.text), start, end)


class POLSTRAnnualProvider:
    source = SOURCE_PDF

    def history(self, session: Any, start: date, end: date) -> list[RateObservation]:
        rows: dict[date, dict[str, float]] = {}
        # GPW annual PDF is published for completed years. Current year is
        # covered by the delayed/latest web pages.
        for year in range(max(2021, start.year), min(date.today().year, end.year + 1)):
            response = session.get(PDF_TEMPLATE.format(year=year), timeout=60)
            if response.status_code == 404:
                continue
            response.raise_for_status()
            for day, fields in parse_pdf(response.content).items():
                rows[day] = fields
        return _history(rows, start, end)
