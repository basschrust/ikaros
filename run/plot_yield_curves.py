"""Plot official government yields or Ikaros's historical PLN POLSTR proxy.

Examples (local DuckDB after POLSTR RATE staging/promotion):
  python -m run.plot_yield_curves --date 2026-12-08 --currencies PLN --build-pln --show

Other currencies preserve the pre-existing Snowflake government-yield plots.
"""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path


def _plot_pln(
    *, conn, as_of: date, output_dir: Path, show: bool, max_age_days: int, build: bool
) -> list[Path]:
    from database.pln_curve import CURVE_ID, create_schema, store_curve

    if build:
        count, quality = store_curve(conn, as_of=as_of, max_age_days=max_age_days)
        print(f"PLN curve: {quality}, new nodes={count} (proxy, not OIS market quotes)")
    else:
        create_schema(conn)
    rows = conn.execute(
        '''SELECT "TENOR", "YEAR_FRACTION", "ZERO_RATE", "INPUT_DATE"
        FROM "PLN_YIELD_CURVE_NODES" WHERE "CURVE_ID"=? AND "AS_OF"=?
        ORDER BY "YEAR_FRACTION"''',
        (CURVE_ID, as_of),
    ).fetchall()
    if not rows:
        raise ValueError(f"No PLN curve for {as_of}; use --build-pln after ingesting POLSTR")
    import matplotlib.pyplot as plt

    output_dir.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(9, 5.5))
    years = [float(r[1]) for r in rows]
    rates = [float(r[2]) * 100 for r in rows]
    ax.plot(years, rates, marker="o")
    for (tenor, _, _, _), x, y in zip(rows, years, rates):
        ax.annotate(tenor, (x, y), xytext=(0, 7), textcoords="offset points", ha="center")
    ax.set_xlabel("Years to maturity (ACT/365)")
    ax.set_ylabel("Indicative PLN zero rate (%)")
    ax.set_title(f"PLN POLSTR-anchored backward-looking PROXY | {as_of}")
    ax.grid(alpha=0.25)
    fig.text(
        0.02,
        0.02,
        "NOT market OIS: 1M/3M/6M are backward-compounded; 1Y is extrapolated",
        fontsize=8,
    )
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    path = output_dir / f"pln_polstr_proxy_{as_of:%Y%m%d}.png"
    fig.savefig(path, dpi=160)
    if show:
        plt.show()
    plt.close(fig)
    return [path]


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", type=date.fromisoformat, default=date.today())
    p.add_argument("--currencies", nargs="+", help="PLN locally; other currencies via Snowflake")
    p.add_argument("--output-dir", type=Path, default=Path("output/yield_curves"))
    p.add_argument("--max-age-days", type=int, default=7)
    p.add_argument("--monthly-max-age-days", type=int, default=75)
    p.add_argument("--build-pln", action="store_true", help="Construct and persist PLN proxy curve")
    p.add_argument(
        "--history-start",
        type=date.fromisoformat,
        help="Also persist dated PLN snapshots from this date to --date",
    )
    p.add_argument("--show", action="store_true")
    args = p.parse_args(argv)

    from config.config import load_config
    from database.repositories.factory import repository_from_config
    from ikaros_app.operations import load_environment

    load_environment()
    config = load_config("database.yaml")
    backend = config.get("database", {}).get("driver", "").lower()
    requested = [
        s.upper() for s in (args.currencies or ["CHF", "CZK", "EUR", "GBP", "HUF", "PLN", "USD"])
    ]
    if requested == ["PLN"] and backend == "duckdb":
        with repository_from_config(config) as repo:
            if args.history_start:
                if not args.build_pln or args.history_start > args.date:
                    p.error("--history-start needs --build-pln and start <= --date")
                from database.pln_curve import store_curve, SERIES_BY_TERM

                obs = repo.connection.execute(
                    'SELECT DISTINCT CAST("DATE" AS DATE) FROM "RATE_OBSERVATIONS" '
                    'WHERE "SERIES_ID"=? AND "DATE">=? AND "DATE"<=? ORDER BY 1',
                    (SERIES_BY_TERM["1M"], args.history_start, args.date),
                ).fetchall()
                for (day,) in obs:
                    new, quality = store_curve(
                        repo.connection, as_of=day, max_age_days=args.max_age_days
                    )
                    if new:
                        print(f"PLN snapshot {day}: {quality}")
                print(f"PLN historical snapshots processed: {len(obs)}")
            paths = _plot_pln(
                conn=repo.connection,
                as_of=args.date,
                output_dir=args.output_dir,
                show=args.show,
                max_age_days=args.max_age_days,
                build=args.build_pln,
            )
    else:
        if args.build_pln:
            p.error("--build-pln requires --currencies PLN with local DuckDB")
        if backend != "snowflake":
            p.error("For local DuckDB currently only --currencies PLN is supported")
        # Preserve the existing Snowflake flow, imported only when needed.
        from ikaros_app.yield_curve_plot import fetch_points, grouped_points, plot_groups

        with repository_from_config(config) as repo:
            points = fetch_points(repo.connection, args.date, args.currencies)
        groups, warnings = grouped_points(
            points, args.date, args.max_age_days, args.monthly_max_age_days
        )
        for warning in warnings:
            print(warning)
        if not groups:
            p.error("No eligible government yields for requested date and currencies")
        paths = plot_groups(groups, args.date, args.output_dir, show=args.show)
    for path in paths:
        print(f"SAVED {path}")


if __name__ == "__main__":
    main()
