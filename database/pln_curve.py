"""Historical PLN POLSTR-anchored *proxy* curves for Daedalus.

Official compounded POLSTR rates are backward-looking, NOT OIS quotes. This
module cannot claim forward-market calibration. It preserves immutable dated
curve snapshots and their published source dates, with no simulation look-ahead.
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import date, timedelta
from math import exp, log
from typing import Any

from ikaros_app.polstr_sources import SERIES

CURVE_ID = "PLN_POLSTR_BACKWARD_PROXY"
TERMS = ("ON", "1W", "1M", "3M", "6M", "1Y")
SERIES_BY_TERM = {tenor: sid for _, (sid, tenor, _) in SERIES.items()}


@dataclass(frozen=True)
class Node:
    tenor: str
    maturity: date
    days: int
    zero_rate: float
    discount_factor: float
    input_series: str
    input_date: date


def add_months(day: date, months: int) -> date:
    total = day.year * 12 + day.month - 1 + months
    year, month = divmod(total, 12)
    month += 1
    return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def maturities(as_of: date) -> dict[str, date]:
    return {
        "ON": as_of + timedelta(days=1),
        "1W": as_of + timedelta(days=7),
        "1M": add_months(as_of, 1),
        "3M": add_months(as_of, 3),
        "6M": add_months(as_of, 6),
        "1Y": add_months(as_of, 12),
    }


def create_schema(conn: Any) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS "PLN_YIELD_CURVES" (
        "CURVE_ID" VARCHAR NOT NULL, "AS_OF" DATE NOT NULL,
        "CURRENCY" VARCHAR NOT NULL, "METHOD" VARCHAR NOT NULL,
        "QUALITY" VARCHAR NOT NULL, "CREATED_AT" TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY ("CURVE_ID", "AS_OF")
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS "PLN_YIELD_CURVE_NODES" (
        "CURVE_ID" VARCHAR NOT NULL, "AS_OF" DATE NOT NULL,
        "TENOR" VARCHAR NOT NULL, "MATURITY_DATE" DATE NOT NULL,
        "YEAR_FRACTION" DECIMAL(18,10) NOT NULL,
        "ZERO_RATE" DECIMAL(24,12) NOT NULL,
        "DISCOUNT_FACTOR" DECIMAL(24,16) NOT NULL,
        "INPUT_SERIES_ID" VARCHAR NOT NULL, "INPUT_DATE" DATE NOT NULL,
        PRIMARY KEY ("CURVE_ID", "AS_OF", "TENOR")
    )""")


def _latest(conn: Any, sid: str, as_of: date, max_age_days: int) -> tuple[date, float] | None:
    # Official POLSTR fixings and compounded benchmark figures for index day t
    # are published after t; no observation stamped t is usable at EoD t.
    latest_allowed = as_of - timedelta(days=1)
    rows = conn.execute(
        """SELECT "DATE", "RATE"
        FROM "RATE_OBSERVATIONS" WHERE "SERIES_ID"=?
        AND "DATE"<=? ORDER BY "DATE" DESC LIMIT 1""",
        (sid, latest_allowed),
    ).fetchall()
    if not rows:
        return None
    stamp, rate = rows[0]
    stamp = stamp if isinstance(stamp, date) else date.fromisoformat(str(stamp)[:10])
    if (as_of - stamp).days > max_age_days:
        return None
    value = float(rate)
    if not -0.2 < value < 1:
        raise ValueError(f"Invalid PLN rate {sid} {stamp}: {value}")
    return stamp, value


def calculate_nodes(conn: Any, *, as_of: date, max_age_days: int = 7) -> tuple[list[Node], str]:
    """Use observed ON and backward compound rates only as an *indicative* shape.

    If the term-rate family is incomplete, construct a flat ON proxy; never
    mix partial backward compounds into an apparently calibrated curve.
    """
    if max_age_days < 0:
        raise ValueError("Negative maximum observation age")
    overnight = _latest(conn, SERIES_BY_TERM["ON"], as_of, max_age_days)
    if overnight is None:
        raise ValueError(f"No recent official POLSTR overnight fixing on/before {as_of}")
    historical = {
        tenor: _latest(conn, SERIES_BY_TERM[tenor], as_of, max_age_days)
        for tenor in ("1M", "3M", "6M")
    }
    complete = all(v is not None for v in historical.values())
    quality = "BACKWARD_LOOKING_PROXY" if complete else "FLAT_ON_PROXY"
    on_day, on_value = overnight
    anchors: dict[str, tuple[date, float, str]] = {"ON": (on_day, on_value, SERIES_BY_TERM["ON"])}
    if complete:
        for tenor, item in historical.items():
            assert item is not None
            anchors[tenor] = (item[0], item[1], SERIES_BY_TERM[tenor])
    else:
        for tenor in ("1M", "3M", "6M"):
            anchors[tenor] = (on_day, on_value, SERIES_BY_TERM["ON"])
    mats = maturities(as_of)
    week_weight = (mats["1W"] - mats["ON"]).days / (mats["1M"] - mats["ON"]).days
    week_rate = on_value + week_weight * (anchors["1M"][1] - on_value)
    anchors["1W"] = (on_day, week_rate, SERIES_BY_TERM["ON"])
    # Explicitly extrapolated to 1Y: NOT a published 1Y POLSTR/OIS quote.
    anchors["1Y"] = anchors["6M"]
    result = []
    for tenor in TERMS:
        maturity = mats[tenor]
        days = (maturity - as_of).days
        input_date, zero_rate, source = anchors[tenor]
        df = exp(-zero_rate * days / 365.0)
        if df <= 0 or df > 2:
            raise ValueError(f"Unusable discount factor for {tenor}: {df}")
        result.append(Node(tenor, maturity, days, zero_rate, df, source, input_date))
    return result, quality


def store_curve(conn: Any, *, as_of: date, max_age_days: int = 7) -> tuple[int, str]:
    """Store once; retries are idempotent and conflicting revisions fail closed."""
    create_schema(conn)
    nodes, quality = calculate_nodes(conn, as_of=as_of, max_age_days=max_age_days)
    present = conn.execute(
        'SELECT "QUALITY" FROM "PLN_YIELD_CURVES" WHERE "CURVE_ID"=? AND "AS_OF"=?',
        (CURVE_ID, as_of),
    ).fetchall()
    if present:
        old = conn.execute(
            'SELECT "TENOR", "ZERO_RATE", "INPUT_DATE" '
            'FROM "PLN_YIELD_CURVE_NODES" '
            'WHERE "CURVE_ID"=? AND "AS_OF"=? ORDER BY "TENOR"',
            (CURVE_ID, as_of),
        ).fetchall()
        expected = sorted((n.tenor, n.zero_rate, n.input_date) for n in nodes)
        if (
            present[0][0] != quality
            or len(old) != len(expected)
            or any(
                a[0] != b[0] or abs(float(a[1]) - b[1]) > 1e-10 or str(a[2])[:10] != str(b[2])[:10]
                for a, b in zip(old, expected)
            )
        ):
            raise ValueError(f"Existing curve {as_of} differs; manual revision required")
        return 0, quality
    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute(
            'INSERT INTO "PLN_YIELD_CURVES" '
            '("CURVE_ID", "AS_OF", "CURRENCY", "METHOD", "QUALITY") '
            "VALUES (?,?,?,?,?)",
            (CURVE_ID, as_of, "PLN", "EXP_ZERO_ACT365_BACKWARD_PROXY", quality),
        )
        for n in nodes:
            conn.execute(
                'INSERT INTO "PLN_YIELD_CURVE_NODES" '
                '("CURVE_ID", "AS_OF", "TENOR", "MATURITY_DATE",'
                '"YEAR_FRACTION", "ZERO_RATE", "DISCOUNT_FACTOR",'
                '"INPUT_SERIES_ID", "INPUT_DATE") VALUES (?,?,?,?,?,?,?,?,?)',
                (
                    CURVE_ID,
                    as_of,
                    n.tenor,
                    n.maturity,
                    n.days / 365.0,
                    n.zero_rate,
                    n.discount_factor,
                    n.input_series,
                    n.input_date,
                ),
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return len(nodes), quality


def curve_readiness(conn: Any, *, as_of: date) -> list[str]:
    """Ensure the requested date has a real, year-long stored PLN proxy curve."""
    try:
        rows = conn.execute(
            'SELECT c."QUALITY", n."MATURITY_DATE", n."DISCOUNT_FACTOR" '
            'FROM "PLN_YIELD_CURVES" c '
            'JOIN "PLN_YIELD_CURVE_NODES" n '
            'ON c."CURVE_ID"=n."CURVE_ID" AND c."AS_OF"=n."AS_OF" '
            'WHERE c."CURVE_ID"=? AND c."AS_OF"=? AND n."TENOR"=?',
            (CURVE_ID, as_of, "1Y"),
        ).fetchall()
    except Exception:
        return [f"PLN financing: no stored POLSTR curve at {as_of}"]
    if len(rows) != 1:
        return [f"PLN financing: missing unique 1Y discount node at {as_of}"]
    quality, maturity, discount = rows[0]
    maturity_day = (
        maturity if isinstance(maturity, date) else date.fromisoformat(str(maturity)[:10])
    )
    if maturity_day < add_months(as_of, 12) or not 0 < float(discount) <= 2:
        return [f"PLN financing: unusable 1Y discount node at {as_of}"]
    print(f"PLN financing: {as_of}, 1Y={maturity_day}, quality={quality} (indicative proxy)")
    return []


def discount_factor(
    conn: Any, *, as_of: date, maturity: date, max_snapshot_age_days: int = 7
) -> float:
    """Read the most recent *historical* snapshot, log-DF interpolate to expiry."""
    if maturity < as_of:
        raise ValueError("Maturity precedes valuation date")
    if maturity == as_of:
        return 1.0
    rows = conn.execute(
        'SELECT "AS_OF" FROM "PLN_YIELD_CURVES" '
        'WHERE "CURVE_ID"=? AND "AS_OF"<=? '
        'ORDER BY "AS_OF" DESC LIMIT 1',
        (CURVE_ID, as_of),
    ).fetchall()
    if not rows:
        raise ValueError("Missing historical PLN curve")
    curve_day = rows[0][0]
    if not isinstance(curve_day, date):
        curve_day = date.fromisoformat(str(curve_day)[:10])
    if (as_of - curve_day).days > max_snapshot_age_days:
        raise ValueError("Stale historical PLN curve")
    points = conn.execute(
        'SELECT "MATURITY_DATE", "DISCOUNT_FACTOR" '
        'FROM "PLN_YIELD_CURVE_NODES" '
        'WHERE "CURVE_ID"=? AND "AS_OF"=? '
        'ORDER BY "MATURITY_DATE"',
        (CURVE_ID, curve_day),
    ).fetchall()
    if not points:
        raise ValueError("Missing PLN curve nodes")
    last_date = points[-1][0]
    last_date = (
        last_date if isinstance(last_date, date) else date.fromisoformat(str(last_date)[:10])
    )
    if maturity > last_date:
        raise ValueError("Maturity beyond calibrated/proxied curve horizon (1Y)")
    # Prior snapshot is shifted to today's valuation horizon only for bounded
    # staleness. Production use should build daily snapshots at each EoD.
    dates = [curve_day] + [
        r[0] if isinstance(r[0], date) else date.fromisoformat(str(r[0])[:10]) for r in points
    ]
    dfs = [1.0] + [float(r[1]) for r in points]
    for i in range(1, len(dates)):
        if maturity <= dates[i]:
            w = (maturity - dates[i - 1]).days / (dates[i] - dates[i - 1]).days
            return exp((1 - w) * log(dfs[i - 1]) + w * log(dfs[i]))
    raise AssertionError("Unreachable curve interval")
