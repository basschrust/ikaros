"""Offline POLSTR source, ranking and PLN curve tests (no network or Snowflake)."""

from datetime import date
import sqlite3
import sys
import types

import pytest

# Provide only the two immutable observations used by the source parser when
# running this file outside a full checkout; inside Ikaros use real classes.
try:
    from ikaros_app.rates import RateObservation, RateSeries
except ImportError:
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class RateObservation:
        series_id: str
        day: date
        rate: float

    @dataclass(frozen=True)
    class RateSeries:
        series_id: str
        source: str
        currency: str
        curve_type: str
        tenor: str
        source_key: str
        compounding: str
        day_count: str | None

    stub = types.ModuleType("ikaros_app.rates")
    stub.RateObservation = RateObservation
    stub.RateSeries = RateSeries
    sys.modules["ikaros_app.rates"] = stub

from ikaros_app.polstr_sources import (
    SERIES,
    configured_series,
    parse_delayed,
    parse_stats,
    POLSTRStatsProvider,
    POLSTRDelayedProvider,
)
from database.pln_curve import (
    calculate_nodes,
    store_curve,
    discount_factor,
    maturities,
)


def _html_stats():
    return """
    <table><tr><th>WIRON</th></tr><tr><td>Data wskaźnika</td><td>2026-12-08</td></tr>
    <tr><td>Wartość w %</td><td>9,99</td></tr></table>
    <table><tr><th>POLSTR</th></tr><tr><td>Data wskaźnika</td>
    <td>2026-12-08</td><td>2026-12-07</td></tr>
    <tr><td>Wartość w %</td><td>3,559</td><td>3,569</td></tr></table>
    <table><tr><th>POLSTR Stopy Składane</th></tr>
    <tr><td>Data wskaźnika</td><td>2026-12-08</td><td>2026-12-07</td></tr>
    <tr><td>1M w %</td><td>3,60567</td><td>3,60650</td></tr>
    <tr><td>3M w %</td><td>3,53950</td><td>3,53858</td></tr>
    <tr><td>6M w %</td><td>3,57596</td><td>3,57598</td></tr></table>"""


def _html_delayed():
    return """<table id="dataDelayed"><tr><td>2026-12-08</td>
    <td>3,550</td><td>3,60500</td><td>3,53900</td><td>3,57500</td>
    <td>128,64</td><td></td><td>2,999</td></tr></table>"""


def _conn():
    db = sqlite3.connect(":memory:", isolation_level=None)
    db.execute("""CREATE TABLE "RATE_OBSERVATIONS" (
        "SERIES_ID" TEXT, "DATE" DATE, "RATE" DECIMAL, "SOURCE" TEXT)""")
    return db


def _seed(db, *, day="2026-12-08", rates=(0.03559, 0.0360567, 0.0353950, 0.0357596)):
    for key, rate in zip(SERIES, rates):
        db.execute(
            'INSERT INTO "RATE_OBSERVATIONS" VALUES (?,?,?,?)',
            (SERIES[key][0], day, rate, "GPWB_POLSTR_A_STATS"),
        )


def test_catalog_contains_four_distinct_polstr_reference_series():
    catalog = configured_series()
    assert len(catalog) == 4
    assert {v.tenor for v in catalog.values()} == {"ON", "1M", "3M", "6M"}
    assert all(v.currency == "PLN" for v in catalog.values())
    assert all(v.curve_type == "COMPOUNDED_BACKWARD" for v in catalog.values() if v.tenor != "ON")


def test_stats_parser_ignores_wiron_and_preserves_rates():
    result = parse_stats(_html_stats())
    assert result[date(2026, 12, 8)]["polstr"] == pytest.approx(0.03559)
    assert result[date(2026, 12, 8)]["polstr_6m"] == pytest.approx(0.0357596)
    assert date(2026, 12, 7) in result
    assert max(x["polstr"] for x in result.values()) < 0.04


def test_delayed_parser_and_conflicts_are_distinct_candidates():
    delayed = parse_delayed(_html_delayed())
    stats = parse_stats(_html_stats())
    assert delayed[date(2026, 12, 8)]["polstr"] != stats[date(2026, 12, 8)]["polstr"]
    assert POLSTRStatsProvider.source < POLSTRDelayedProvider.source


def test_delayed_parser_missing_is_fail_closed():
    with pytest.raises(ValueError, match="no recognizable"):
        parse_delayed("<html>no rates</html>")


def test_stats_parser_missing_is_fail_closed():
    with pytest.raises(ValueError, match="no POLSTR"):
        parse_stats("<table><tr><th>WIRON</th></tr></table>")


def test_no_leakage_from_future_observations():
    db = _conn()
    _seed(db, day="2026-12-09")
    with pytest.raises(ValueError, match="No recent"):
        calculate_nodes(db, as_of=date(2026, 12, 8))


def test_curve_shapes_from_stored_published_fixings():
    db = _conn()
    _seed(db)
    nodes, quality = calculate_nodes(db, as_of=date(2026, 12, 9))
    assert quality == "BACKWARD_LOOKING_PROXY"
    assert [n.tenor for n in nodes] == ["ON", "1W", "1M", "3M", "6M", "1Y"]
    assert all(0 < n.discount_factor < 1 for n in nodes)
    assert all(n.input_date <= date(2026, 12, 9) for n in nodes)
    assert nodes[-1].zero_rate == nodes[-2].zero_rate
    assert nodes[0].zero_rate == pytest.approx(0.03559)


def test_stale_data_rejected():
    db = _conn()
    _seed(db, day="2026-10-01")
    with pytest.raises(ValueError, match="No recent"):
        calculate_nodes(db, as_of=date(2026, 12, 9))


def test_flat_fallback_when_compounded_missing():
    db = _conn()
    _seed(db, rates=(0.035, 0.035, 0.035, 0.035))
    db.execute('DELETE FROM "RATE_OBSERVATIONS" WHERE "SERIES_ID"<>?', (SERIES["polstr"][0],))
    nodes, quality = calculate_nodes(db, as_of=date(2026, 12, 9))
    assert quality == "FLAT_ON_PROXY"
    assert all(abs(n.zero_rate - 0.035) < 1e-10 for n in nodes)


def test_maturities_include_calendar_1year_and_end_of_month():
    dates = maturities(date(2026, 1, 31))
    assert dates["1M"] == date(2026, 2, 28)
    assert dates["1Y"] == date(2027, 1, 31)


def test_snapshot_is_idempotent_and_revisions_refused():
    db = _conn()
    _seed(db)
    as_of = date(2026, 12, 9)
    assert store_curve(db, as_of=as_of)[0] == 6
    assert store_curve(db, as_of=as_of)[0] == 0
    db.execute(
        'UPDATE "RATE_OBSERVATIONS" SET "RATE"=0.07 WHERE "SERIES_ID"=?', (SERIES["polstr"][0],)
    )
    with pytest.raises(ValueError, match="differs"):
        store_curve(db, as_of=as_of)


def test_discount_factor_interpolation_and_horizon_bounds():
    db = _conn()
    _seed(db)
    as_of = date(2026, 12, 9)
    store_curve(db, as_of=as_of)
    assert discount_factor(db, as_of=as_of, maturity=as_of) == 1
    assert 0.96 < discount_factor(db, as_of=as_of, maturity=date(2027, 6, 9)) < 1
    with pytest.raises(ValueError, match="beyond"):
        discount_factor(db, as_of=as_of, maturity=date(2028, 1, 1))


def test_published_rate_is_not_interpreted_as_forward_swap_quote():
    db = _conn()
    _seed(db)
    nodes, quality = calculate_nodes(db, as_of=date(2026, 12, 9))
    assert "PROXY" in quality
    assert nodes[-1].input_series == SERIES["polstr_6m"][0]


def test_default_chart_names_are_safe(tmp_path, monkeypatch):
    from run.plot_yield_curves import _plot_pln

    db = _conn()
    _seed(db)
    paths = _plot_pln(
        conn=db,
        as_of=date(2026, 12, 9),
        output_dir=tmp_path,
        show=False,
        max_age_days=7,
        build=True,
    )
    assert len(paths) == 1 and paths[0].is_file()
    assert paths[0].suffix == ".png"


def test_overnight_fixing_dated_today_is_not_available_today():
    db = _conn()
    _seed(db, day="2026-12-09")
    with pytest.raises(ValueError, match="No recent"):
        calculate_nodes(db, as_of=date(2026, 12, 9))


def test_curve_cannot_use_asof_future_snapshot():
    db = _conn()
    _seed(db)
    store_curve(db, as_of=date(2026, 12, 9))
    with pytest.raises(ValueError, match="Missing historical"):
        discount_factor(db, as_of=date(2026, 12, 8), maturity=date(2026, 12, 15))
