"""Retrieve/parse the official ESMA FITRS equity ADNT evidence.

This is strictly a reference-data adapter, separate from OHLCV price feeds.
Only the ADNT of the most relevant market is accepted for RTS 11.
"""

from __future__ import annotations

import csv
import hashlib
import io
import re
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import urlparse
from xml.etree import ElementTree as ET
from zipfile import ZipFile, BadZipFile

import requests

ESMA_INDEX = "https://registers.esma.europa.eu/solr/esma_registers_fitrs_files/select"
ESMA_ARCHIVE_HOSTS = {"fitrs.esma.europa.eu", "registers.esma.europa.eu"}
MAX_DOWNLOAD_BYTES = 90 * 1024 * 1024
MAX_XML_BYTES = 250 * 1024 * 1024


@dataclass(frozen=True)
class Observation:
    isin: str
    adnt: Decimal
    source_url: str
    source_date: date
    sha256: str


def valid_isin(isin: str) -> bool:
    """ISO 6166 identifier length/character/check-digit validation."""
    if not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}[0-9]", isin):
        return False
    digits = "".join(str(int(char, 36)) for char in isin)
    checksum = 0
    for index, character in enumerate(reversed(digits)):
        value = int(character) * (2 if index % 2 else 1)
        checksum += value // 10 + value % 10
    return checksum % 10 == 0


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _child(node: ET.Element, *path: str) -> ET.Element | None:
    current = node
    for part in path:
        found = next((e for e in current if _local(e.tag) == part), None)
        if found is None:
            return None
        current = found
    return current


def parse_fitrs_xml(
    blob: bytes, *, source_url: str, source_date: date, sha256: str
) -> list[Observation]:
    """Use explicit ISO20022 equity fields; never substitute market-wide ADNT.

    Supports namespace-qualified files; unknown schema raises rather than guessing.
    """
    records: dict[str, Observation] = {}
    count = 0
    for event, elem in ET.iterparse(io.BytesIO(blob), events=("end",)):
        if _local(elem.tag) != "EqtyTrnsprncyData":
            continue
        count += 1
        id_element = _child(elem, "Id")
        isin = (id_element.text or "").strip().upper() if id_element is not None else ""
        relevant = _child(elem, "RlvntMkt", "AvrgDalyNbOfTxs")
        # 2026 ESMA auth.044.001.03 and earlier schema may use a variant.
        if relevant is None:
            relevant = _child(elem, "RlvntMkt", "AvrgDalyNbOfTx")
        if not valid_isin(isin) or relevant is None or relevant.text is None:
            elem.clear()
            continue
        try:
            adnt = Decimal(relevant.text.strip())
        except (InvalidOperation, ValueError):
            raise ValueError(f"Invalid relevant-market ADNT for {isin}") from None
        if not adnt.is_finite() or adnt < 0:
            raise ValueError(f"Invalid relevant-market ADNT for {isin}")
        observation = Observation(isin, adnt, source_url, source_date, sha256)
        old = records.get(isin)
        if old is not None and old.adnt != observation.adnt:
            raise ValueError(f"Conflicting ADNT for {isin} in one source document")
        records[isin] = observation
        elem.clear()
    if count == 0:
        raise ValueError("Not an ESMA FITRS equity calculation XML file")
    return list(records.values())


def parse_equity_zip(data: bytes, *, url: str, source_date: date) -> list[Observation]:
    sha = hashlib.sha256(data).hexdigest()
    try:
        with ZipFile(io.BytesIO(data)) as archive:
            members = [x for x in archive.infolist() if x.filename.lower().endswith(".xml")]
            if not members:
                raise ValueError("Archive contains no XML source")
            values = []
            for info in members:
                if info.file_size > MAX_XML_BYTES or ".." in Path(info.filename).parts:
                    raise ValueError("Unsafe or oversized FITRS archive member")
                values.extend(
                    parse_fitrs_xml(
                        archive.read(info), source_url=url, source_date=source_date, sha256=sha
                    )
                )
    except BadZipFile as exc:
        raise ValueError("Invalid FITRS ZIP") from exc
    if not values:
        raise ValueError("FITRS file has no equity records with relevant-market ADNT")
    return values


def _download(session: requests.Session, url: str) -> bytes:
    parts = urlparse(url)
    if parts.scheme != "https" or parts.hostname not in ESMA_ARCHIVE_HOSTS:
        raise ValueError(f"Untrusted FITRS archive host: {parts.hostname}")
    with session.get(url, timeout=(10, 90), stream=True) as resp:
        resp.raise_for_status()
        chunks = []
        length = 0
        for chunk in resp.iter_content(64 * 1024):
            length += len(chunk)
            if length > MAX_DOWNLOAD_BYTES:
                raise ValueError("FITRS download exceeds size limit")
            chunks.append(chunk)
        return b"".join(chunks)


def discover_equity_archives(session: requests.Session, *, target: date) -> list[str]:
    """Find newest complete ESMA FULECR_E snapshot published ON OR BEFORE target.

    Weekly full snapshots need not be published within target's calendar month.
    Search the preceding 90 days, page through all results, and pick a fully
    present archive group. Never assume that target is the publication date.
    """
    since = target - timedelta(days=90)
    params = {
        "q": "*:*",
        "fq": (
            '(instrument_type:"Equity Instruments") AND (file_type:"Full") AND '
            f"(creation_date:[{since.isoformat()}T00:00:00Z TO {target.isoformat()}T23:59:59Z])"
        ),
        "wt": "json",
        "rows": 500,
        "start": 0,
    }
    buckets: dict[str, dict[int, tuple[int, str]]] = {}
    regex = re.compile(r"^FULECR_(\d{8})_E_(\d+)of(\d+)\.zip$", re.I)
    max_pages = 30
    for _page in range(max_pages):
        response = session.get(ESMA_INDEX, params=params, timeout=(10, 35))
        response.raise_for_status()
        payload = response.json().get("response", {})
        docs = payload.get("docs", [])
        for item in docs:
            name = item.get("file_name", item.get("fileName", ""))
            if isinstance(name, list):
                name = name[0] if len(name) == 1 else ""
            match = regex.fullmatch(str(name))
            if not match:
                continue
            stamp, part, total = match.groups()
            published = date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:]))
            if published > target:
                continue
            link = item.get("download_link", item.get("downloadUrl", ""))
            if isinstance(link, list):
                link = link[0] if len(link) == 1 else ""
            if not isinstance(link, str):
                continue
            parsed = urlparse(link)
            if parsed.hostname not in ESMA_ARCHIVE_HOSTS or parsed.scheme not in ("http", "https"):
                continue
            # ESMA's catalogue sometimes contains http download URLs.
            # Fetch over HTTPS only, from the same whitelisted host.
            if parsed.scheme == "http":
                link = parsed._replace(scheme="https").geturl()
            index, parts = int(part), int(total)
            if not 1 <= index <= parts <= 100:
                continue
            bucket = buckets.setdefault(stamp, {})
            if index in bucket and bucket[index] != (parts, link):
                raise ValueError(f"Contradictory ESMA archive index entries: {name}")
            bucket[index] = (parts, link)
        params["start"] += len(docs)
        if params["start"] >= int(payload.get("numFound", len(docs))) or not docs:
            break
    else:
        raise ValueError("ESMA archive index exceeds pagination safety limit")
    for stamp in sorted(buckets, reverse=True):
        group = buckets[stamp]
        total = next(iter(group.values()))[0]
        if set(group) == set(range(1, total + 1)) and all(x[0] == total for x in group.values()):
            return [group[i][1] for i in range(1, total + 1)]
    raise ValueError(
        f"No complete ESMA equity snapshot found on or before {target} within 90 days. "
        "The FITRS index may be inaccessible or have changed; "
        "check ESMA FITRS publication results and use verified --tick-source-url files."
    )


def validate_complete_archive_group(urls: list[str]) -> None:
    """Reject partial/mixed ESMA FULECR_E sets, including explicitly provided URLs."""
    filenames = [urlparse(url).path.rsplit("/", 1)[-1] for url in urls]
    matchers = [
        re.fullmatch(r"FULECR_(\d{8})_E_(\d+)of(\d+)\.zip", name, re.I) for name in filenames
    ]
    if not matchers or any(match is None for match in matchers):
        raise ValueError("Expected only official FULECR_E ZIP names")
    groups = {match.group(1) for match in matchers if match}
    totals = {int(match.group(3)) for match in matchers if match}
    parts = [int(match.group(2)) for match in matchers if match]
    if len(groups) != 1 or len(totals) != 1 or len(parts) != len(set(parts)):
        raise ValueError("Mixed or duplicate FITRS equity archive group")
    if set(parts) != set(range(1, next(iter(totals)) + 1)):
        raise ValueError("Incomplete FITRS equity archive group")


def download_observations(
    *, as_of: date, urls: list[str] | None = None, cache_dir: Path, source_date: date
) -> list[Observation]:
    """Download FITRS ZIPs with on-disk caching, idempotently.

    Does not write any prices, and a failed fetch leaves existing DB records unchanged.
    """
    cache_dir.mkdir(parents=True, exist_ok=True)
    results = []
    with requests.Session() as session:
        session.headers.update({"User-Agent": "Ikaros reference-data client/1.0"})
        links = urls if urls is not None else discover_equity_archives(session, target=as_of)
        validate_complete_archive_group(links)
        for url in links:
            name = urlparse(url).path.rsplit("/", 1)[-1]
            if not re.fullmatch(r"FULECR_\d{8}_E_\d+of\d+\.zip", name, re.I):
                raise ValueError(f"Unexpected FITRS equity archive name: {name}")
            destination = cache_dir / name
            data = destination.read_bytes() if destination.is_file() else _download(session, url)
            # The archive filename, not the discovery date, is its publication timestamp.
            published = date.fromisoformat(f"{name[7:11]}-{name[11:13]}-{name[13:15]}")
            if published > as_of:
                raise ValueError(f"FITRS archive dated after selected as-of day: {name}")
            parsed = parse_equity_zip(data, url=url, source_date=published)
            if not destination.is_file():
                destination.write_bytes(data)
            results.extend(parsed)
    grouped = {}
    for item in results:
        if item.isin in grouped and grouped[item.isin].adnt != item.adnt:
            raise ValueError(f"Conflicting FITRS records across archives for {item.isin}")
        grouped[item.isin] = item
    return list(grouped.values())


def read_isin_map(path: Path) -> dict[str, tuple[str, str]]:
    """Reviewed identity bridge: ISIN -> (canonical_symbol, venue). No fuzzy ticker matching."""
    result = {}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        required = {"isin", "symbol", "venue"}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError(f"ISIN mapping requires columns {sorted(required)}")
        for row in reader:
            isin = row["isin"].strip().upper()
            symbol = row["symbol"].strip()
            venue = row["venue"].strip().upper()
            if not valid_isin(isin) or not symbol or venue not in {"GPW", "NC"}:
                raise ValueError(f"Invalid reviewed ISIN mapping: {row}")
            if isin in result and result[isin] != (symbol, venue):
                raise ValueError(f"Conflicting reviewed ISIN mapping: {isin}")
            result[isin] = (symbol, venue)
    return result
