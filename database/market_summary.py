"""Read-only market coverage across Ikaros's configured DuckDB or Snowflake backend.

All SQL for the summary belongs here. Never use repository_from_config for
reporting: repository constructors initialize schemas and can execute DDL.
"""

from __future__ import annotations

import os
import re
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterator, Mapping


@dataclass(frozen=True)
class DomainCoverage:
    domain: str
    instruments: int
    rows: int
    first: date | None
    last: date | None
    available: bool = True


@dataclass(frozen=True)
class FutureCoverage:
    symbol: str
    expiry: date
    multiplier: int | None
    closes: int
    last: date | None


@dataclass(frozen=True)
class MarketCoverage:
    target: date
    domains: tuple[DomainCoverage, ...]
    wig20_index_last: date | None
    member_count: int | None
    member_prices_on_target: int | None
    futures: tuple[FutureCoverage, ...]
    live_options: int | None
    options_with_four_closes: int | None
    fx_latest: tuple[tuple[str, date | None], ...]


def _date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _bind(backend: str) -> str:
    if backend == "duckdb":
        return "?"
    if backend == "snowflake":
        return "%s"
    raise ValueError(f"Unsupported Ikaros backend: {backend!r}")


def _rows(
    connection: Any, *, backend: str, sql: str, values: tuple[Any, ...] = ()
) -> list[tuple[Any, ...]]:
    """Use each backend's native parameter binding; never interpolate values."""
    _bind(backend)
    if backend == "duckdb":
        return list(connection.execute(sql, values).fetchall())
    with closing(connection.cursor()) as cursor:
        cursor.execute(sql, values)
        return list(cursor.fetchall())


def _one(
    connection: Any, *, backend: str, sql: str, values: tuple[Any, ...] = ()
) -> tuple[Any, ...]:
    rows = _rows(connection, backend=backend, sql=sql, values=values)
    if len(rows) != 1:
        raise RuntimeError(f"Expected a single market coverage result, received {len(rows)}")
    return rows[0]


def _tables(connection: Any, *, backend: str) -> frozenset[str]:
    # CURRENT_SCHEMA() is set by the selected backend's connection, not guessed.
    rows = _rows(
        connection,
        backend=backend,
        sql="SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=CURRENT_SCHEMA()",
    )
    return frozenset(str(name).upper() for (name,) in rows)


def _domain(
    connection: Any,
    *,
    backend: str,
    label: str,
    table: str,
    identifier: str,
    target: date,
    available: frozenset[str],
    kind: str | None = None,
) -> DomainCoverage:
    # table and identifier come exclusively from fixed internal call sites.
    if table not in available or (kind is not None and "DERIVATIVE_CONTRACTS" not in available):
        return DomainCoverage(label, 0, 0, None, None, available=False)
    b = _bind(backend)
    if kind is None:
        sql = (
            f'SELECT COUNT(*),COUNT(DISTINCT "{identifier}"),MIN("DATE"),MAX("DATE") '
            f'FROM "{table}" WHERE "DATE"<={b}'
        )
        values: tuple[Any, ...] = (target.isoformat(),)
    else:
        sql = (
            f'SELECT COUNT(*),COUNT(DISTINCT p."{identifier}"),MIN(p."DATE"),MAX(p."DATE") '
            f'FROM "{table}" p JOIN "DERIVATIVE_CONTRACTS" c '
            'ON c."CONTRACT_ID"=p."CONTRACT_ID" '
            f'WHERE p."DATE"<={b} AND c."INSTRUMENT_TYPE"={b}'
        )
        values = (target.isoformat(), kind)
    count, distinct, first, last = _one(connection, backend=backend, sql=sql, values=values)
    return DomainCoverage(label, int(distinct), int(count), _date(first), _date(last))


def collect(*, connection: Any, backend: str, target: date) -> MarketCoverage:
    """Inspect accepted observations through the selected date, without writes."""
    available = _tables(connection, backend=backend)
    b = _bind(backend)
    domains = (
        _domain(
            connection,
            backend=backend,
            label="Equities",
            table="PRICES",
            identifier="SYMBOL",
            target=target,
            available=available,
        ),
        _domain(
            connection,
            backend=backend,
            label="Indices",
            table="INDEX_PRICES",
            identifier="INDEX_SYMBOL",
            target=target,
            available=available,
        ),
        _domain(
            connection,
            backend=backend,
            label="FX",
            table="FX_RATES",
            identifier="SYMBOL",
            target=target,
            available=available,
        ),
        _domain(
            connection,
            backend=backend,
            label="Futures",
            table="DERIVATIVE_PRICES",
            identifier="CONTRACT_ID",
            target=target,
            available=available,
            kind="FUTURE",
        ),
        _domain(
            connection,
            backend=backend,
            label="Options",
            table="DERIVATIVE_PRICES",
            identifier="CONTRACT_ID",
            target=target,
            available=available,
            kind="OPTION",
        ),
        _domain(
            connection,
            backend=backend,
            label="Rates",
            table="RATE_OBSERVATIONS",
            identifier="SERIES_ID",
            target=target,
            available=available,
        ),
    )
    wig20_index_last = None
    if "INDEX_PRICES" in available:
        wig20_index_last = _date(
            _one(
                connection,
                backend=backend,
                sql=f'SELECT MAX("DATE") FROM "INDEX_PRICES" WHERE "INDEX_SYMBOL"={b} AND "DATE"<={b} AND "CLOSE">0',
                values=("WIG20", target.isoformat()),
            )[0]
        )
    member_count: int | None = None
    member_prices_on_target: int | None = None
    if "INDEX_CONSTITUENTS" in available:
        member_count = int(
            _one(
                connection,
                backend=backend,
                sql=f'SELECT COUNT(DISTINCT "SECURITY_SYMBOL") FROM "INDEX_CONSTITUENTS" '
                f'WHERE "INDEX_SYMBOL"={b} AND "VALID_FROM"<={b} '
                f'AND ("VALID_TO" IS NULL OR "VALID_TO">={b})',
                values=("WIG20", target.isoformat(), target.isoformat()),
            )[0]
        )
        if "PRICES" in available:
            member_prices_on_target = int(
                _one(
                    connection,
                    backend=backend,
                    sql=f'SELECT COUNT(DISTINCT p."SYMBOL") FROM "PRICES" p '
                    'JOIN "INDEX_CONSTITUENTS" c ON c."SECURITY_SYMBOL"=p."SYMBOL" '
                    f'WHERE c."INDEX_SYMBOL"={b} AND c."VALID_FROM"<={b} '
                    f'AND (c."VALID_TO" IS NULL OR c."VALID_TO">={b}) '
                    f'AND p."DATE"={b} AND p."CLOSE">0',
                    values=("WIG20", target.isoformat(), target.isoformat(), target.isoformat()),
                )[0]
            )

    futures: list[FutureCoverage] = []
    live_options: int | None = None
    options_with_four_closes: int | None = None
    if "DERIVATIVE_CONTRACTS" in available:
        contracts = _rows(
            connection,
            backend=backend,
            sql=f'SELECT "CONTRACT_ID","EXPIRY_DATE","MULTIPLIER" '
            'FROM "DERIVATIVE_CONTRACTS" '
            f'WHERE "UNDERLYING_SYMBOL"={b} AND "INSTRUMENT_TYPE"={b} '
            f'AND "EXPIRY_DATE">={b} ORDER BY "EXPIRY_DATE","CONTRACT_ID"',
            values=("WIG20", "FUTURE", target.isoformat()),
        )
        for symbol, expiry, multiplier in contracts[:3]:
            count, last = (0, None)
            if "DERIVATIVE_PRICES" in available:
                count, last = _one(
                    connection,
                    backend=backend,
                    sql=f'SELECT COUNT(DISTINCT "DATE"),MAX("DATE") '
                    f'FROM "DERIVATIVE_PRICES" WHERE "CONTRACT_ID"={b} '
                    f'AND "DATE"<={b} AND "CLOSE">0',
                    values=(str(symbol), target.isoformat()),
                )
            expiry_day = _date(expiry)
            if expiry_day is None:
                raise ValueError(f"Contract {symbol} missing expiry")
            futures.append(
                FutureCoverage(
                    str(symbol),
                    expiry_day,
                    int(multiplier) if multiplier is not None else None,
                    int(count),
                    _date(last),
                )
            )
        if "DERIVATIVE_PRICES" in available:
            option_rows = _rows(
                connection,
                backend=backend,
                sql=f'SELECT c."CONTRACT_ID",c."MULTIPLIER",c."STRIKE",c."OPTION_SIDE",'
                'COUNT(DISTINCT p."DATE") '
                'FROM "DERIVATIVE_CONTRACTS" c LEFT JOIN "DERIVATIVE_PRICES" p '
                f'ON p."CONTRACT_ID"=c."CONTRACT_ID" AND p."DATE"<={b} AND p."CLOSE">0 '
                f'WHERE c."UNDERLYING_SYMBOL"={b} AND c."INSTRUMENT_TYPE"={b} '
                f'AND c."EXPIRY_DATE">={b} '
                'GROUP BY c."CONTRACT_ID",c."MULTIPLIER",c."STRIKE",c."OPTION_SIDE"',
                values=(target.isoformat(), "WIG20", "OPTION", target.isoformat()),
            )
            live_options = len(option_rows)
            options_with_four_closes = sum(
                multiplier is not None
                and int(multiplier) == 10
                and strike is not None
                and side in ("CALL", "PUT")
                and int(sessions) >= 4
                for _symbol, multiplier, strike, side, sessions in option_rows
            )
        else:
            live_options = int(
                _one(
                    connection,
                    backend=backend,
                    sql=f'SELECT COUNT(*) FROM "DERIVATIVE_CONTRACTS" '
                    f'WHERE "UNDERLYING_SYMBOL"={b} AND "INSTRUMENT_TYPE"={b} '
                    f'AND "EXPIRY_DATE">={b}',
                    values=("WIG20", "OPTION", target.isoformat()),
                )[0]
            )

    fx_latest: list[tuple[str, date | None]] = []
    if "FX_RATES" in available:
        for symbol in ("EURPLN=X", "USDPLN=X"):
            latest = _one(
                connection,
                backend=backend,
                sql=f'SELECT MAX("DATE") FROM "FX_RATES" '
                f'WHERE "SYMBOL"={b} AND "DATE"<={b} AND "CLOSE">0',
                values=(symbol, target.isoformat()),
            )[0]
            fx_latest.append((symbol, _date(latest)))

    return MarketCoverage(
        target=target,
        domains=domains,
        wig20_index_last=wig20_index_last,
        member_count=member_count,
        member_prices_on_target=member_prices_on_target,
        futures=tuple(futures),
        live_options=live_options,
        options_with_four_closes=options_with_four_closes,
        fx_latest=tuple(fx_latest),
    )


def format_summary(summary: MarketCoverage, *, source: str) -> str:
    """Compact human-readable snapshot. Rows reflect accepted data, not candidates."""

    def day(value: date | None) -> str:
        return value.isoformat() if value is not None else "—"

    def number(value: int | None) -> str:
        return "n/a" if value is None else str(value)

    lines = [
        f"Ikaros market-data summary through {summary.target}",
        f"Backend: {source} (read-only)",
        "",
        f"{'Domain':<12} {'Series':>7} {'Rows':>10} {'First':>12} {'Latest':>12}",
    ]
    for row in summary.domains:
        if not row.available:
            lines.append(f"{row.domain:<12} {'TABLE MISSING':>7}")
        else:
            lines.append(
                f"{row.domain:<12} {row.instruments:>7} {row.rows:>10,} "
                f"{day(row.first):>12} {day(row.last):>12}"
            )
    lines.extend(
        [
            "",
            "WIG20 input checkpoints (not a complete simulation validation):",
            f"  Index last close: {day(summary.wig20_index_last)}",
            f"  Members: {number(summary.member_count)}/20; "
            f"member closes on target: {number(summary.member_prices_on_target)}/20",
            "  Nearest three futures:",
        ]
    )
    for row in summary.futures:
        status = "OK" if row.last == summary.target and row.multiplier == 20 else "MISSING/INVALID"
        lines.append(
            f"    {row.symbol}: last={day(row.last)}, expiry={row.expiry}, "
            f"multiplier={number(row.multiplier)}, {status}"
        )
    if len(summary.futures) < 3:
        lines.append(f"    Registered live futures: {len(summary.futures)}/3")
    lines.append(
        f"  Options with >=4 closes: {number(summary.options_with_four_closes)} "
        f"/ {number(summary.live_options)} live"
    )
    for symbol, last in summary.fx_latest:
        lines.append(f"  FX {symbol}: last={day(last)}")
    if not summary.fx_latest:
        lines.append("  FX: table missing")

    missing = []
    if summary.wig20_index_last != summary.target:
        missing.append("WIG20 index last close")
    if summary.member_count != 20 or summary.member_prices_on_target != 20:
        missing.append("20 constituent closes")
    if len(summary.futures) < 3 or any(
        row.last != summary.target or row.multiplier != 20 for row in summary.futures
    ):
        missing.append("three nearest futures closes/specifications")
    if not summary.options_with_four_closes:
        missing.append("options historical closes")
    if len(summary.fx_latest) != 2 or any(day is None for _sym, day in summary.fx_latest):
        missing.append("required FX history")
    lines.append(
        "\nLatest-session checkpoints: "
        + (
            "CHECK REQUIRED — " + ", ".join(missing)
            if missing
            else "present (historical depth still unchecked)"
        )
    )
    lines.append("For a strict local WIG20 check: python -m run.prepare_daedalus --check-only")
    lines.append("Daedalus performs its own simulation-specific validation.")
    return "\n".join(lines)


def resolve_duckdb_path(
    *, project_root: Path, configured_dir: str | None, yaml_dir: str | None
) -> Path:
    """Match repository factory's path preference: YAML output_dir before .env."""
    directory = yaml_dir or configured_dir
    if not directory:
        raise ValueError(
            "DuckDB selected, but no database directory configured. "
            "Set IKAROS_MARKET_DATA_DIR in Ikaros/.env"
        )
    path = Path(directory).expanduser()
    if not path.is_absolute():
        path = project_root / path
    return (path / "ikaros.duckdb").resolve()


@contextmanager
def open_selected_backend(
    *, config: Mapping[str, Any], project_root: Path
) -> Iterator[tuple[Any, str, str]]:
    """Open the configured backend without running schema initialization/DDL."""
    settings = config.get("database", {})
    backend = str(settings.get("driver", "duckdb")).strip().lower()
    if backend == "duckdb":
        path = resolve_duckdb_path(
            project_root=project_root,
            configured_dir=os.getenv("IKAROS_MARKET_DATA_DIR"),
            yaml_dir=settings.get("duckdb", {}).get("output_dir"),
        )
        if not path.is_file():
            raise FileNotFoundError(f"Ikaros DuckDB does not exist: {path}")
        import duckdb

        with duckdb.connect(str(path), read_only=True) as connection:
            yield connection, backend, f"DuckDB — {path}"
    elif backend == "snowflake":
        from database.authenticated_snowflake import connection_arguments
        import snowflake.connector

        params = dict(settings.get("snowflake", {}))
        args = connection_arguments(**params)
        schema = str(params.get("schema", "MARKET_DATA")).strip().upper()
        database = str(params.get("database", "DAEDALUS")).strip().upper()
        if not re.fullmatch(r"[A-Z_][A-Z_0-9]*", schema):
            raise ValueError("Invalid Snowflake schema identifier")
        args["schema"] = schema  # Session selection, not CREATE/USE SCHEMA DDL.
        with snowflake.connector.connect(**args) as connection:
            yield connection, backend, f"Snowflake — {database}.{schema}"
    else:
        raise ValueError(f"Unsupported IKAROS_DB_DRIVER={backend!r}; expected duckdb or snowflake")
