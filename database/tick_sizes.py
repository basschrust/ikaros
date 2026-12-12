"""RTS 11 equity tick ladder and effective-dated security assignments.

This is reference data only: never round historical OHLC or manufacture exchange prices.
DuckDB uses the same ASSET_ID that the Ikaros/Daedalus handoff exposes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any, Iterable

REGIME = "EU_RTS11"
# The official RTS 11 Annex. Each row is a lower-inclusive price boundary.
# Bands correspond to ADNT: [0,10), [10,80), [80,600), [600,2000), [2000,9000), [9000,+inf).
_ROWS = (
    ("0", "0.0005", "0.0002", "0.0001", "0.0001", "0.0001", "0.0001"),
    ("0.1", "0.001", "0.0005", "0.0002", "0.0001", "0.0001", "0.0001"),
    ("0.2", "0.002", "0.001", "0.0005", "0.0002", "0.0001", "0.0001"),
    ("0.5", "0.005", "0.002", "0.001", "0.0005", "0.0002", "0.0001"),
    ("1", "0.01", "0.005", "0.002", "0.001", "0.0005", "0.0002"),
    ("2", "0.02", "0.01", "0.005", "0.002", "0.001", "0.0005"),
    ("5", "0.05", "0.02", "0.01", "0.005", "0.002", "0.001"),
    ("10", "0.1", "0.05", "0.02", "0.01", "0.005", "0.002"),
    ("20", "0.2", "0.1", "0.05", "0.02", "0.01", "0.005"),
    ("50", "0.5", "0.2", "0.1", "0.05", "0.02", "0.01"),
    ("100", "1", "0.5", "0.2", "0.1", "0.05", "0.02"),
    ("200", "2", "1", "0.5", "0.2", "0.1", "0.05"),
    ("500", "5", "2", "1", "0.5", "0.2", "0.1"),
    ("1000", "10", "5", "2", "1", "0.5", "0.2"),
    ("2000", "20", "10", "5", "2", "1", "0.5"),
    ("5000", "50", "20", "10", "5", "2", "1"),
    ("10000", "100", "50", "20", "10", "5", "2"),
    ("20000", "200", "100", "50", "20", "10", "5"),
    ("50000", "500", "200", "100", "50", "20", "10"),
)
ANNEX_URL = "https://eur-lex.europa.eu/eli/reg_del/2017/588/oj"


def band_for_adnt(adnt: Decimal | int | str) -> int:
    x = Decimal(str(adnt))
    if not x.is_finite() or x < 0:
        raise ValueError(f"Invalid ADNT: {adnt}")
    return 1 + sum(x >= Decimal(str(limit)) for limit in (10, 80, 600, 2000, 9000))


def tick_for_price(price: Decimal | str, band: int) -> Decimal:
    if band not in range(1, 7):
        raise ValueError(f"Invalid liquidity band: {band}")
    p = Decimal(str(price))
    if not p.is_finite() or p < 0:
        raise ValueError(f"Invalid price: {price}")
    for row in reversed(_ROWS):
        if p >= Decimal(row[0]):
            return Decimal(row[band])
    raise AssertionError("No matching price interval")


def rules() -> list[tuple[str, int, Decimal, Decimal | None, Decimal, str]]:
    result = []
    for i, row in enumerate(_ROWS):
        low = Decimal(row[0])
        high = Decimal(_ROWS[i + 1][0]) if i + 1 < len(_ROWS) else None
        for band in range(1, 7):
            result.append((REGIME, band, low, high, Decimal(row[band]), ANNEX_URL))
    assert len(result) == 114
    return result


def ensure_tables(conn: Any) -> None:
    """Idempotent additive DuckDB reference tables. Never modify PRICES."""
    conn.execute("""CREATE TABLE IF NOT EXISTS "TICK_SIZE_RULES" (
        "REGIME" VARCHAR NOT NULL, "LIQUIDITY_BAND" INTEGER NOT NULL,
        "PRICE_FROM" DECIMAL(24,8) NOT NULL, "PRICE_TO" DECIMAL(24,8),
        "TICK_SIZE" DECIMAL(24,8) NOT NULL, "SOURCE_URL" VARCHAR NOT NULL,
        PRIMARY KEY ("REGIME", "LIQUIDITY_BAND", "PRICE_FROM"),
        CHECK ("TICK_SIZE" > 0), CHECK ("PRICE_FROM" >= 0),
        CHECK ("PRICE_TO" IS NULL OR "PRICE_TO" > "PRICE_FROM")
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS "SECURITY_TICK_BANDS" (
        "ASSET_ID" BIGINT NOT NULL, "VENUE" VARCHAR NOT NULL,
        "ISIN" VARCHAR NOT NULL, "REGIME" VARCHAR NOT NULL,
        "LIQUIDITY_BAND" INTEGER NOT NULL, "ADNT" DECIMAL(24,8) NOT NULL,
        "VALID_FROM" DATE NOT NULL, "VALID_TO" DATE,
        "SOURCE_DATE" DATE NOT NULL, "SOURCE_URL" VARCHAR NOT NULL,
        "SOURCE_SHA256" VARCHAR NOT NULL,
        PRIMARY KEY ("ASSET_ID", "VENUE", "VALID_FROM"),
        CHECK ("LIQUIDITY_BAND" BETWEEN 1 AND 6),
        CHECK ("ADNT" >= 0),
        CHECK ("VALID_TO" IS NULL OR "VALID_TO" >= "VALID_FROM")
    )""")
    # Idempotency + drift detection: a later software update may not silently overwrite rules.
    for regime, band, low, high, tick, url in rules():
        old = conn.execute(
            """SELECT "PRICE_TO", "TICK_SIZE" FROM "TICK_SIZE_RULES"
            WHERE "REGIME"=? AND "LIQUIDITY_BAND"=? AND "PRICE_FROM"=?""",
            (regime, band, low),
        ).fetchone()
        if old is None:
            conn.execute(
                """INSERT INTO "TICK_SIZE_RULES" VALUES (?,?,?,?,?,?)""",
                (regime, band, low, high, tick, url),
            )
        elif (Decimal(str(old[0])) if old[0] is not None else None) != high or Decimal(
            str(old[1])
        ) != tick:
            raise ValueError(f"RTS 11 stored rule differs: band {band}, lower price {low}")


@dataclass(frozen=True)
class Assignment:
    asset_id: int
    venue: str
    isin: str
    adnt: Decimal
    valid_from: date
    valid_to: date | None
    source_date: date
    source_url: str
    source_sha256: str

    @property
    def band(self) -> int:
        return band_for_adnt(self.adnt)


def validate_assignments(conn: Any, entries: Iterable[Assignment]) -> list[Assignment]:
    items = list(entries)
    if len({(a.asset_id, a.venue) for a in items}) != len(items):
        raise ValueError("Duplicate asset/venue in one source snapshot")
    for a in items:
        if not a.isin or len(a.isin) != 12 or not a.source_url or len(a.source_sha256) != 64:
            raise ValueError(f"Incomplete identity/provenance: {a.asset_id}")
        if a.venue not in {"GPW", "NC"} or a.valid_to and a.valid_to < a.valid_from:
            raise ValueError(f"Invalid venue/validity range: {a.asset_id}")
        if not a.adnt.is_finite() or a.adnt < 0:
            raise ValueError(f"Invalid ADNT for asset {a.asset_id}")
        row = conn.execute(
            'SELECT "VENUE", "INSTRUMENT_CLASS" FROM "SECURITIES" WHERE "ASSET_ID"=?', (a.asset_id,)
        ).fetchone()
        if (
            row is None
            or str(row[0]).upper() != a.venue
            or str(row[1]).lower() not in {"stock", "equity"}
        ):
            raise ValueError(f"Unknown security/venue: {a.asset_id} {a.venue}")
    return items


def store_assignments(conn: Any, entries: Iterable[Assignment], *, write: bool) -> int:
    """Idempotent SCD2 ingestion: changed band closes previous open interval.

    Out-of-order corrections and overlapping validity windows fail closed.
    """
    if write:
        ensure_tables(conn)
    items = validate_assignments(conn, entries)
    actions = []
    for a in items:
        existing = conn.execute(
            'SELECT "ISIN", "REGIME", "LIQUIDITY_BAND", "ADNT", '
            '"VALID_FROM", "VALID_TO", "SOURCE_DATE", "SOURCE_URL", "SOURCE_SHA256" '
            'FROM "SECURITY_TICK_BANDS" WHERE "ASSET_ID"=? AND "VENUE"=? ORDER BY "VALID_FROM"',
            (a.asset_id, a.venue),
        ).fetchall()
        if any(isin != a.isin for isin, *_ in existing):
            raise ValueError(f"ISIN conflict for asset {a.asset_id}")
        same = [r for r in existing if r[4] == a.valid_from]
        if same:
            r = same[0]
            if (
                r[2] != a.band
                or Decimal(str(r[3])) != a.adnt
                or r[5] != a.valid_to
                or r[7] != a.source_url
                or r[8] != a.source_sha256
            ):
                raise ValueError(f"Conflicting stored assignment for {a.asset_id} {a.valid_from}")
            continue
        earlier = [r for r in existing if r[4] < a.valid_from]
        if any(r[4] > a.valid_from for r in existing):
            raise ValueError(f"Out-of-order history for {a.asset_id}: manual review required")
        previous = earlier[-1] if earlier else None
        if previous is not None:
            if previous[5] is not None and previous[5] >= a.valid_from:
                raise ValueError(f"Overlapping historical assignment for {a.asset_id}")
            if (
                previous[2] == a.band
                and Decimal(str(previous[3])) == a.adnt
                and previous[5] is None
            ):
                continue
        actions.append((a, previous))
    if write and actions:
        from datetime import timedelta

        conn.execute("BEGIN TRANSACTION")
        try:
            for a, previous in actions:
                if previous is not None and previous[5] is None:
                    conn.execute(
                        'UPDATE "SECURITY_TICK_BANDS" SET "VALID_TO"=? WHERE '
                        '"ASSET_ID"=? AND "VENUE"=? AND "VALID_FROM"=? AND "VALID_TO" IS NULL',
                        (a.valid_from - timedelta(days=1), a.asset_id, a.venue, previous[4]),
                    )
                conn.execute(
                    'INSERT INTO "SECURITY_TICK_BANDS" VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                    (
                        a.asset_id,
                        a.venue,
                        a.isin,
                        REGIME,
                        a.band,
                        a.adnt,
                        a.valid_from,
                        a.valid_to,
                        a.source_date,
                        a.source_url,
                        a.source_sha256,
                    ),
                )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
    return len(actions)


def lookup(conn: Any, *, asset_id: int, venue: str, day: date, price: Decimal) -> Decimal:
    """Resolve the stored ladder for a security, price and historical date."""
    if not price.is_finite() or price < 0:
        raise ValueError(f"Invalid order price: {price}")
    matches = conn.execute(
        'SELECT r."TICK_SIZE" FROM "SECURITY_TICK_BANDS" a '
        'JOIN "TICK_SIZE_RULES" r ON r."REGIME"=a."REGIME" AND r."LIQUIDITY_BAND"=a."LIQUIDITY_BAND" '
        'WHERE a."ASSET_ID"=? AND a."VENUE"=? AND a."VALID_FROM"<=? '
        'AND (a."VALID_TO" IS NULL OR a."VALID_TO">=?) '
        'AND r."PRICE_FROM"<=? AND (r."PRICE_TO" IS NULL OR r."PRICE_TO">?)',
        (asset_id, venue, day, day, price, price),
    ).fetchall()
    if len(matches) != 1:
        raise ValueError(
            f"Missing/ambiguous tick band or price rule: {asset_id} {venue} {day} {price}"
        )
    return Decimal(str(matches[0][0]))
