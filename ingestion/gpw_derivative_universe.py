"""Discover GPW-listed derivatives from the official GPW monthly statistics bulletin.

The bulletin contains the full named *futures* and *index options* tables, not
only contracts with a daily trade. ISINs are copied, never constructed.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from io import BytesIO
from pathlib import Path
import re

import requests

BASE_URL = "https://www.gpw.pl/pub/GPW/statystyki/statystyki_miesieczne"
USER_AGENT = "Ikaros/0.1 (reference data for market simulation)"
MAX_PDF_BYTES = 20_000_000
# The GPW bulletin is monthly, so a previous-month issue may be the newest.
MAX_LOOKBACK_MONTHS = 5
ISIN_RE = re.compile(r"^([A-Z]{2})([A-Z0-9]{9})(\d)$")
ROW_RE = re.compile(
    r"(?<![A-Z0-9])(?P<isin>PL[A-Z0-9]{10})\s+"
    r"(?P<symbol>[FO][A-Z0-9]{4,19})\s+"
    r"(?P<expiry>20\d\d[-./]\d\d[-./]\d\d)"
    r"(?:\s+(?P<side>K|S)(?=\s|$))?",
    re.IGNORECASE,
)
OPTION_STRIKE = re.compile(r"^OW20[A-Z]\d{2}(\d{3,5})$")


@dataclass(frozen=True)
class ListedContract:
    contract_id: str
    isin: str
    kind: str
    expiry: date
    option_side: str | None
    strike: int | None
    source_url: str


def valid_isin(value: str) -> bool:
    """ISO 6166 check digit, including alphabetic issuer/NSIN characters."""
    value = value.strip().upper()
    if not ISIN_RE.fullmatch(value):
        return False
    digits = "".join(str(ord(x) - 55) if x.isalpha() else x for x in value)
    total = 0
    for pos, digit in enumerate(reversed(digits)):
        number = int(digit) * (2 if pos % 2 else 1)
        total += number // 10 + number % 10
    return total % 10 == 0


def _repair_pdf_ocr(isin: str) -> str:
    """Some PDF text layers replace zero with capital O in PL0G... ISINs.

    This is permitted only for the documented GPW identifier prefix, and only
    when the resulting ISO check digit is valid. Otherwise reject the row.
    """
    isin = isin.upper()
    if valid_isin(isin):
        return isin
    if isin.startswith("PLOGF"):
        corrected = "PL0GF" + isin[5:]
        if valid_isin(corrected):
            return corrected
    # The PDF's option ISIN text layer renders PL0GO as PLOG0.
    if isin.startswith("PLOG0"):
        corrected = "PL0GO" + isin[5:]
        if valid_isin(corrected):
            return corrected
    return isin


def parse_bulletin_pages(pages: list[str], *, source_url: str) -> list[ListedContract]:
    """Read page text while respecting table-section headings.

    Restrict collection to futures and index-option sections, so the bulletin's
    equity/bond/ETF ISINs cannot accidentally enter the derivative registry.
    """
    result: dict[str, ListedContract] = {}
    for page in pages:
        # Distinguish sections by headings in page order. Table headers are
        # repeated across pages; carry no state between independent pages.
        text = page.replace("\u00a0", " ").replace("–", "-")
        headings = list(
            re.finditer(
                r"(?:Kontrakty terminowe|Futures contracts|Opcje indeksowe|Index option|"
                r"Akcje \(|Shares \(|Obligacje \(|Bonds \()",
                text,
                flags=re.IGNORECASE,
            )
        )
        # Some text extractors duplicate bilingual headings. A symbol prefix
        # still distinguishes the correct derivative family.
        for match in ROW_RE.finditer(text):
            preceding = [h for h in headings if h.start() < match.start()]
            heading = preceding[-1].group(0).lower() if preceding else ""
            code = match.group("symbol").upper()
            kind = "OPTION" if code.startswith("O") else "FUTURE"
            # If section headings can be identified, reject other tables.
            if heading and (
                "shares" in heading
                or "akcje (" in heading
                or "bonds" in heading
                or "obligacje" in heading
            ):
                continue
            if kind == "OPTION" and not code.startswith("OW20"):
                # GPW index option codes are explicitly checked. Unknown
                # option families require a reviewed parser, not a guess.
                continue
            isin = _repair_pdf_ocr(match.group("isin"))
            if not valid_isin(isin):
                continue
            try:
                expiry = date.fromisoformat(
                    match.group("expiry").replace(".", "-").replace("/", "-")
                )
            except ValueError:
                continue
            side_raw = match.group("side")
            side = {"K": "CALL", "S": "PUT"}.get(side_raw.upper()) if side_raw else None
            strike_match = OPTION_STRIKE.fullmatch(code) if kind == "OPTION" else None
            strike = int(strike_match.group(1)) if strike_match else None
            item = ListedContract(code, isin, kind, expiry, side, strike, source_url)
            previous = result.get(code)
            if previous is not None and (previous.isin, previous.expiry, previous.kind) != (
                isin,
                expiry,
                kind,
            ):
                raise ValueError(f"GPW bulletin contains conflicting definitions of {code}")
            if previous is not None and (previous.option_side is None and side is not None):
                result[code] = item
            elif previous is None:
                result[code] = item
    futures = sum(i.kind == "FUTURE" for i in result.values())
    options = sum(i.kind == "OPTION" for i in result.values())
    if futures < 30 or options < 30:
        raise ValueError(
            f"GPW bulletin extraction incomplete: futures={futures}, options={options}. "
            "Check PDF text layout; no contracts were registered."
        )
    return sorted(result.values(), key=lambda i: (i.kind, i.contract_id))


def extract_pdf_pages(content: bytes) -> list[str]:
    try:
        from pypdf import PdfReader
    except ImportError as exc:
        raise RuntimeError(
            "GPW derivative PDF parsing needs pypdf: python -m pip install pypdf"
        ) from exc
    try:
        document = PdfReader(BytesIO(content))
        if len(document.pages) < 20:
            raise ValueError("GPW bulletin has too few pages to contain derivative tables")
        return [page.extract_text(extraction_mode="layout") or "" for page in document.pages]
    except (ValueError, KeyError) as exc:
        raise ValueError(f"Cannot parse GPW monthly bulletin PDF: {exc}") from exc


def _candidate_months(as_of: date) -> list[str]:
    year, month = as_of.year, as_of.month
    months = []
    for _ in range(MAX_LOOKBACK_MONTHS):
        month -= 1
        if month == 0:
            month, year = 12, year - 1
        months.append(f"{year}{month:02d}")
    return months


def download_bulletin(
    *, as_of: date, project_root: Path, session: requests.Session | None = None
) -> tuple[bytes, str, str]:
    """Obtain the most recent complete monthly bulletin, cache by issue month.

    An existing cache is accepted only after it has been parsed and validated
    by ``load_contracts``. The newest possible issue is attempted first.
    """
    out = project_root / "output" / "reference"
    out.mkdir(parents=True, exist_ok=True)
    request = session or requests.Session()
    failures = []
    for month in _candidate_months(as_of):
        url = f"{BASE_URL}/{month}_GPW.pdf"
        cache = out / f"gpw_derivatives_{month}.pdf"
        if cache.is_file():
            blob = cache.read_bytes()
            if blob.startswith(b"%PDF-"):
                try:
                    parse_bulletin_pages(extract_pdf_pages(blob), source_url=url)
                    return blob, url, month
                except (RuntimeError, ValueError):
                    failures.append(f"{month}: cached PDF invalid")
        try:
            response = request.get(url, headers={"User-Agent": USER_AGENT}, timeout=40)
            if response.status_code in (403, 404):
                failures.append(f"{month}: HTTP {response.status_code}")
                continue
            response.raise_for_status()
            data = response.content
            if len(data) > MAX_PDF_BYTES or not data.startswith(b"%PDF-"):
                raise ValueError("response is not an allowed GPW PDF")
            parse_bulletin_pages(extract_pdf_pages(data), source_url=url)
            cache.write_bytes(data)
            return data, url, month
        except (requests.RequestException, ValueError, RuntimeError) as exc:
            failures.append(f"{month}: {str(exc)[:150]}")
    raise RuntimeError("No verified GPW derivative bulletin available; " + "; ".join(failures))


def load_contracts(
    *, as_of: date, project_root: Path, session: requests.Session | None = None
) -> tuple[list[ListedContract], str]:
    payload, source, month = download_bulletin(
        as_of=as_of, project_root=project_root, session=session
    )
    items = parse_bulletin_pages(extract_pdf_pages(payload), source_url=source)
    return items, month
