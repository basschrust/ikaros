"""Reference-only ISIN discovery. No prices or instrument registration here.

Official exchange pages are queried at runtime; no ticker/ISIN is inferred.
KDPW's contract-specific notices require pypdf (optional).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import re
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

STOCK_URLS = {
    "GPW": "https://www.gpw.pl/spolki?limit=1000&offset=0",
    "NC": "https://newconnect.pl/spolki?limit=1000&offset=0",
}
KDPW_NOTICE_URL = "https://www.kdpw.pl/pl/komunikaty-isin.html"
HEADERS = {"User-Agent": "Ikaros/0.1 (public reference-data research)"}
MAX_HTML = 8 * 1024 * 1024
MAX_PDF = 18 * 1024 * 1024
ISIN_PATTERN = re.compile(r"[A-Z]{2}[A-Z0-9]{9}[0-9]")
STOCK_PATTERN = re.compile(
    r'href=["\'](?:[^"\']*/)?spolka\?isin=([A-Z0-9]{12})["\']>\s*'
    r'<strong\s+class=["\']name["\']>\s*(.*?)\s*'
    r'<span\s+class=["\']grey["\']>\(([^)]*)\)</span>',
    re.I | re.S,
)


@dataclass(frozen=True)
class Identity:
    domain: str  # SECURITIES or DERIVATIVE_CONTRACTS
    venue: str
    symbol: str
    isin: str
    source_url: str
    source_date: date


class SourceFailure(ValueError):
    pass


def _get(session: requests.Session, url: str, *, max_bytes: int) -> bytes:
    if urlsplit(url).scheme != "https":
        raise SourceFailure(f"Non-HTTPS reference source refused: {url}")
    response = session.get(url, headers=HEADERS, timeout=(10, 40))
    response.raise_for_status()
    if len(response.content) > max_bytes:
        raise SourceFailure(f"Reference source is larger than limit: {url}")
    return response.content


def parse_stock_listing(html: str, *, venue: str, source_url: str, as_of: date) -> list[Identity]:
    """GPW's listed-company markup: link to spolka?isin, company name and (ticker).

    This is an undocumented exchange HTML format. Unexpected structure fails
    loudly rather than returning an empty, apparently successful universe.
    """
    from ingestion.tick_size_sources import valid_isin

    if venue not in {"GPW", "NC"}:
        raise ValueError(f"Unsupported equity venue {venue}")
    found: dict[str, str] = {}
    for isin, _name, code in STOCK_PATTERN.findall(html):
        isin = isin.upper()
        code = code.strip().upper()
        # Never construct a ticker from issuer name. Exchange ticker only.
        if not re.fullmatch(r"[A-Z0-9]{1,14}", code):
            continue
        if not valid_isin(isin):
            raise SourceFailure(f"Invalid exchange ISIN {isin} for {venue}/{code}")
        previous = found.setdefault(code, isin)
        if previous != isin:
            raise SourceFailure(f"Ambiguous exchange ISIN for {venue}/{code}")
    if not found:
        raise SourceFailure(
            f"No GPW-style company/ISIN rows at {source_url}; source layout changed"
        )
    return [
        Identity("SECURITIES", venue, f"{ticker}.WA", isin, source_url, as_of)
        for ticker, isin in sorted(found.items())
    ]


def download_stock_listings(
    *,
    session: requests.Session | None = None,
    as_of: date | None = None,
    venues: tuple[str, ...] = ("GPW", "NC"),
) -> tuple[list[Identity], list[str]]:
    session = session or requests.Session()
    as_of = as_of or date.today()
    collected: list[Identity] = []
    warnings: list[str] = []
    for venue in venues:
        url = STOCK_URLS[venue]
        try:
            html = _get(session, url, max_bytes=MAX_HTML).decode("utf-8-sig", "replace")
            collected.extend(parse_stock_listing(html, venue=venue, source_url=url, as_of=as_of))
        except (requests.RequestException, UnicodeError, SourceFailure) as exc:
            warnings.append(f"{venue}: {exc}")
    return collected, warnings


def parse_kdpw_text(text: str, *, source_url: str, as_of: date) -> list[Identity]:
    """Read exact contract-code/ISIN adjacency from KDPW notice table lines.

    KDPW notices include title and expiry columns. A detected pair is only a
    *candidate*; database reconciliation requires the exact CONTRACT_ID.
    """
    from ingestion.tick_size_sources import valid_isin

    results: dict[str, str] = {}
    for line in text.splitlines():
        parts = re.split(r"\s+", line.strip().upper())
        for i, value in enumerate(parts):
            if not valid_isin(value):
                continue
            # Contract code must be directly adjacent, not guessed from underlyings.
            adjacent = [parts[k] for k in (i - 1, i + 1) if 0 <= k < len(parts)]
            candidates = [
                s
                for s in adjacent
                if re.fullmatch(r"(?=.*[0-9])[A-Z]{1,5}[A-Z0-9]{4,23}", s)
                and not ISIN_PATTERN.fullmatch(s)
            ]
            if len(candidates) != 1:
                continue
            code = candidates[0]
            if code in results and results[code] != value:
                raise SourceFailure(f"Conflicting KDPW ISIN for {code}")
            results[code] = value
    return [
        Identity("DERIVATIVE_CONTRACTS", "GPW", code, isin, source_url, as_of)
        for code, isin in sorted(results.items())
    ]


def discover_kdpw_pdf_links(html: str) -> list[str]:
    root = "https://www.kdpw.pl"
    soup = BeautifulSoup(html, "html.parser")
    links: list[str] = []
    for anchor in soup.select("a[href]"):
        href = urljoin(root, str(anchor.get("href")))
        host = urlsplit(href).hostname
        if host not in {"www.kdpw.pl", "kdpw.pl"}:
            continue
        if not urlsplit(href).path.lower().endswith(".pdf"):
            continue
        context = (anchor.get_text(" ", strip=True) + " " + href).lower()
        # Current notices use generic titles ("nadania kodow ISIN").
        # Read all ISIN notices, but only reconcile codes matching an existing
        # DERIVATIVE_CONTRACTS.CONTRACT_ID; bond/equity rows cannot be inserted.
        if any(key in context for key in ("isin", "komunikat", "kontrakt", "opcj")):
            if href not in links:
                links.append(href)
    return links


def download_kdpw_contracts(
    *,
    session: requests.Session | None = None,
    as_of: date | None = None,
    pdf_urls: tuple[str, ...] | None = None,
) -> tuple[list[Identity], list[str]]:
    session = session or requests.Session()
    as_of = as_of or date.today()
    try:
        from pypdf import PdfReader
        from pypdf.errors import PdfReadError
    except ImportError:
        return [], ["KDPW notice extraction unavailable: install optional dependency pypdf "]
    import io

    warnings = []
    if pdf_urls is None:
        try:
            index = _get(session, KDPW_NOTICE_URL, max_bytes=MAX_HTML).decode("utf-8", "replace")
            pdf_urls = tuple(discover_kdpw_pdf_links(index))
        except (requests.RequestException, SourceFailure) as exc:
            return [], [f"KDPW notice index unavailable: {exc}"]
    found: list[Identity] = []
    if not pdf_urls:
        warnings.append(
            "KDPW: no derivative-specific notice links in index; provide --isin-kdpw-pdf"
        )
    for url in pdf_urls:
        if urlsplit(url).hostname not in {"kdpw.pl", "www.kdpw.pl"}:
            warnings.append(f"KDPW PDF must be on kdpw.pl: {url}")
            continue
        try:
            body = _get(session, url, max_bytes=MAX_PDF)
            if not body.startswith(b"%PDF"):
                raise SourceFailure("download is not a PDF")
            pdf = PdfReader(io.BytesIO(body), strict=False)
            document = "\n".join(page.extract_text() or "" for page in pdf.pages)
            found.extend(parse_kdpw_text(document, source_url=url, as_of=as_of))
        except (requests.RequestException, SourceFailure, ValueError, OSError, PdfReadError) as exc:
            warnings.append(f"KDPW PDF {url}: {exc}")
    return found, warnings


NC_CLASSIFICATION_MIRROR = (
    "https://strefainwestorow.pl/wiadomosci/20260928/"
    "gpw-komunikat-o-wyodrebnieniu-segmentow-rynku-newconnect"
)
NC_CLASSIFICATION_ORIGINAL = (
    "https://newconnect.pl/pub/NEWCONNECT/uchwaly/2026/SEGMENTACJA_NC_09_2026.pdf"
)


def parse_nc_announcement(html: str, *, source_url: str, as_of: date) -> list[Identity]:
    """Extract NC classification columns (Lp, ISIN, name, full name, ticker).

    This is a transcribed official GPW announcement, not a live membership
    registry; date is recorded and current listings must still match Ikaros.
    """
    from ingestion.tick_size_sources import valid_isin

    soup = BeautifulSoup(html, "html.parser")
    mapped = {}
    for tr in soup.find_all("tr"):
        cells = [
            x.get_text(" ", strip=True).upper() for x in tr.find_all(["td", "th"], recursive=False)
        ]
        if len(cells) < 5:
            continue
        for i, cell in enumerate(cells):
            if not valid_isin(cell):
                continue
            code = cells[-1].strip().upper()
            if not re.fullmatch(r"[A-Z0-9]{1,14}", code):
                continue
            previous = mapped.setdefault(code, cell)
            if previous != cell:
                raise SourceFailure(f"Conflicting NC classification for {code}")
    if not mapped:
        raise SourceFailure("No structured ticker/ISIN rows in NC announcement mirror")
    return [
        Identity("SECURITIES", "NC", f"{code}.WA", isin, source_url, as_of)
        for code, isin in sorted(mapped.items())
    ]


def download_nc_classification(
    *, session: requests.Session | None = None, as_of: date | None = None
) -> tuple[list[Identity], list[str]]:
    session = session or requests.Session()
    as_of = as_of or date.today()
    try:
        page = _get(session, NC_CLASSIFICATION_MIRROR, max_bytes=MAX_HTML).decode(
            "utf-8", "replace"
        )
        return parse_nc_announcement(
            page, source_url=NC_CLASSIFICATION_MIRROR, as_of=date(2026, 9, 28)
        ), []
    except (requests.RequestException, UnicodeError, SourceFailure) as exc:
        return [], [f"NC historical classification backup unavailable: {exc}"]
