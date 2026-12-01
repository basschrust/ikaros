"""Offline BOŚ EOD parsing tests; fixtures are synthetic, NOT market evidence."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile

import pytest

from providers.derivatives.bossa_eod import load_archive


HEADER = "<TICKER>,<DTYYYYMMDD>,<OPEN>,<HIGH>,<LOW>,<CLOSE>,<VOL>\n"


def _archive(path: Path, text: str, *, member: str = "mstfut.prn") -> Path:
    with ZipFile(path, "w") as archive:
        archive.writestr(member, text)
    return path


def test_exact_contracts_decimal_volume_and_day(tmp_path: Path) -> None:
    path = _archive(
        tmp_path / "quotes.zip",
        HEADER
        + "FW20Z2620,20261127,100,103.50,99,102.25,200\n"
        + "FW20H2720,20261127,105,107,103,106,11\n"
        + "WIG20,20261127,100,102,99,101,300\n",
    )
    found = load_archive(path)
    assert set(found) == {"FW20Z2620", "FW20H2720"}
    q = found["FW20Z2620"][date(2026, 11, 27)]
    assert q.close == Decimal("102.25")
    assert q.volume == 200 and isinstance(q.volume, int)
    pytest.importorskip("ingestion.gpw_provider_feeds")
    from ingestion.market_quote_feeds import BossaEODDerivativeFeed

    rows = BossaEODDerivativeFeed(path).history("FW20Z2620", date(2026, 11, 27), date(2026, 11, 27))
    assert len(rows) == 1 and rows[0].day == q.day
    assert rows[0].settlement is None and rows[0].open_interest is None


def test_no_zero_volume_synthetic_bar(tmp_path: Path) -> None:
    path = _archive(
        tmp_path / "quotes.zip",
        HEADER
        + "FW20Z2620,20261126,100,101,99,100,10\n"
        + "FW20Z2620,20261127,100,100,100,100,0\n",
    )
    found = load_archive(path)
    assert date(2026, 11, 27) not in found["FW20Z2620"]


def test_optional_settlement_open_interest_exact_only(tmp_path: Path) -> None:
    path = tmp_path / "quote.csv"
    path.write_text(
        "<TICKER>,<DTYYYYMMDD>,<OPEN>,<HIGH>,<LOW>,<CLOSE>,<VOL>,<OPENINT>,<SETTLEMENT>\n"
        "FW20M2720,20261127,120,125,118,123,55,1200,122.5\n",
        encoding="utf-8",
    )
    row = load_archive(path)["FW20M2720"][date(2026, 11, 27)]
    assert (row.volume, row.open_interest, row.settlement) == (55, 1200, Decimal("122.5"))


def test_conflicting_duplicates_are_rejected(tmp_path: Path) -> None:
    path = _archive(
        tmp_path / "quotes.zip",
        HEADER
        + "FW20Z2620,20261127,100,103,99,101,10\n"
        + "FW20Z2620,20261127,100,104,99,102,10\n",
    )
    with pytest.raises(ValueError, match="Conflicting BOŚ records"):
        load_archive(path)


@pytest.mark.parametrize(
    "row,error",
    [
        ("FW20Z2620,20261127,100,90,99,101,10", "Inconsistent OHLC"),
        ("FW20Z2620,20261127,100,103,99,101,1.5", "Invalid integer"),
        ("FW20Z2620,20261127,100,103,99,101,nan", "Non-finite"),
        ("FW20Z2620,20261327,100,103,99,101,5", "Unsupported EOD date"),
        ("FW20Z2620,20261127,100,103,99,101", "Incorrect column count"),
    ],
)
def test_reject_invalid_data(tmp_path: Path, row: str, error: str) -> None:
    path = _archive(tmp_path / "quotes.zip", HEADER + row + "\n")
    with pytest.raises(ValueError, match=error):
        load_archive(path)


def test_reject_non_eod_or_wrong_header(tmp_path: Path) -> None:
    path = _archive(tmp_path / "quotes.zip", "<TICKER>,<DATE>,<CLOSE>\nFW20Z2620,20261127,101\n")
    with pytest.raises(ValueError, match="Not a BOŚ EOD"):
        load_archive(path)


def test_semicolon_format_and_period_guard(tmp_path: Path) -> None:
    path = tmp_path / "quotes.prn"
    path.write_text(
        "<TICKER>;<PER>;<DATE>;<OPEN>;<HIGH>;<LOW>;<CLOSE>;<VOL>\n"
        "FW20Z2620;D;2026-11-27;100;103;99;101;5\n"
        "FW20Z2620;M;2026-11-30;100;103;99;101;5\n",
        encoding="utf-8",
    )
    found = load_archive(path)
    assert list(found["FW20Z2620"]) == [date(2026, 11, 27)]
