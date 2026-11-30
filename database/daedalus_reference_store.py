"""Database operations for reviewed WIG20 constituent and contract imports."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

from database.daedalus_reference import ensure_reference_schema


def _db_rows(connection: Any, query: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    return list(connection.execute(query, params).fetchall())


def store_weights(*, connection: Any, as_of: date, items: list[dict[str, Any]]) -> int:
    missing = sorted(
        {x["symbol"] for x in items}
        - {
            str(row[0]).upper()
            for row in _db_rows(
                connection, 'SELECT "SYMBOL" FROM "SECURITIES" WHERE "VENUE"=?', ("GPW",)
            )
        }
    )
    if missing:
        raise ValueError(
            f"Unregistered GPW securities: {missing}; review symbol mapping, seed SECURITIES first"
        )
    existing = _db_rows(
        connection,
        'SELECT "SECURITY_SYMBOL", "WEIGHT", "SOURCE" FROM "INDEX_CONSTITUENTS" '
        'WHERE "INDEX_SYMBOL"=? AND "VALID_FROM"=?',
        ("WIG20", as_of),
    )
    if existing:
        actual = {(str(s), Decimal(str(w)), str(src)) for s, w, src in existing}
        wanted = {(x["symbol"], x["weight"], x["source"]) for x in items}
        if actual != wanted:
            raise ValueError(f"Conflicting existing WIG20 snapshot at {as_of}; not overwriting")
        return 0
    upcoming = _db_rows(
        connection,
        'SELECT MIN("VALID_FROM") FROM "INDEX_CONSTITUENTS" '
        'WHERE "INDEX_SYMBOL"=? AND "VALID_FROM">?',
        ("WIG20", as_of),
    )[0][0]
    end = upcoming - timedelta(days=1) if upcoming else None
    connection.execute(
        'UPDATE "INDEX_CONSTITUENTS" SET "VALID_TO"=? '
        'WHERE "INDEX_SYMBOL"=? AND "VALID_FROM"<? '
        'AND ("VALID_TO" IS NULL OR "VALID_TO">=?)',
        (as_of - timedelta(days=1), "WIG20", as_of, as_of),
    )
    for item in items:
        connection.execute(
            'INSERT INTO "INDEX_CONSTITUENTS" '
            '("INDEX_SYMBOL","SECURITY_SYMBOL","WEIGHT","VALID_FROM","VALID_TO","SOURCE") '
            "VALUES (?,?,?,?,?,?)",
            ("WIG20", item["symbol"], item["weight"], as_of, end, item["source"]),
        )
    return len(items)


def store_contracts(*, connection: Any, items: list[dict[str, Any]]) -> int:
    fields = (
        "SYMBOL",
        "VENUE",
        "INSTRUMENT_TYPE",
        "UNDERLYING_SYMBOL",
        "EXPIRY_DATE",
        "CURRENCY",
        "MULTIPLIER",
        "STRIKE",
        "OPTION_SIDE",
        "SOURCE",
    )
    new = 0
    for item in items:
        cid = item["contract_id"]
        values = [item[field.lower()] for field in fields]
        current = _db_rows(
            connection,
            "SELECT "
            + ",".join(f'"{name}"' for name in fields)
            + ' FROM "DERIVATIVE_CONTRACTS" WHERE "CONTRACT_ID"=?',
            (cid,),
        )
        if len(current) > 1:
            raise ValueError(f"Duplicate contract {cid} already stored")
        if not current:
            connection.execute(
                'INSERT INTO "DERIVATIVE_CONTRACTS" ("CONTRACT_ID",'
                + ",".join(f'"{name}"' for name in fields)
                + ") VALUES ("
                + ",".join("?" for _ in range(len(fields) + 1))
                + ")",
                (cid, *values),
            )
            new += 1
            continue
        to_fill: dict[str, Any] = {}
        for name, old, target in zip(fields, current[0], values):
            if old is None or old == "":
                if target is not None:
                    to_fill[name] = target
                continue
            if target is None:
                # Existing reviewed metadata is more complete than this CSV.
                continue
            if isinstance(target, Decimal):
                same = Decimal(str(old)) == target
            elif isinstance(target, date):
                same = str(old)[:10] == target.isoformat()
            elif name == "SOURCE":
                # The old attribution can remain when adding a second citation.
                same = True
            else:
                same = str(old).upper() == str(target).upper()
            if not same:
                raise ValueError(f"Conflicting {cid}.{name}: existing={old!r}, reviewed={target!r}")
        if to_fill:
            statement = ", ".join(f'"{name}"=?' for name in to_fill)
            connection.execute(
                f'UPDATE "DERIVATIVE_CONTRACTS" SET {statement} WHERE "CONTRACT_ID"=?',
                (*to_fill.values(), cid),
            )
            new += 1
    return new


def apply_reference_inputs(
    *,
    connection: Any,
    as_of: date | None,
    weights: list[dict[str, Any]] | None,
    contracts: list[dict[str, Any]] | None,
) -> tuple[int, int, int]:
    """All SQL and transaction control for the reviewed reference-data CLI."""
    if (weights is None) != (as_of is None):
        raise ValueError("An effective date must accompany WIG20 weights")
    ensure_reference_schema(connection)
    try:
        connection.execute("BEGIN")
        weight_count = (
            store_weights(connection=connection, as_of=as_of, items=weights)
            if weights is not None and as_of is not None
            else 0
        )
        contract_count = (
            store_contracts(connection=connection, items=contracts) if contracts is not None else 0
        )
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    aliases = 0
    if contracts is not None:
        from database.market_quote_seed import seed_mappings

        # Seed aliases in their own existing transaction, as before.
        aliases = seed_mappings(connection, backend="duckdb", write=True)
    return weight_count, contract_count, aliases
