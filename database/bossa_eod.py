"""Register BOŚ as an independent provider of exact GPW futures EOD quotes.

Only metadata is written here; authoritative DERIVATIVE_PRICES is never touched.
The caller stages candidate observations and runs the existing promoter later.
"""

from __future__ import annotations

from contextlib import closing
from datetime import date
from typing import Any, Sequence

PROVIDER_CODE = "BOSSA"
PROVIDER_NAME = "DM BOS Bossa EOD"
PROVIDER_PRIORITY = 20
VALID_FROM = date(1990, 1, 1)


def register_futures(
    connection: Any, *, symbols: Sequence[str], backend: str, write: bool
) -> tuple[int, int]:
    """Return (new providers, new mappings); permit GPW FUTURE symbols only.

    This is idempotent and uses one transaction on write. To avoid metadata
    contamination, a supplied symbol must already be a GPW futures contract.
    Caller must serialize writers (Snowflake PKs are informational only).
    """
    if backend not in {"duckdb", "snowflake"}:
        raise ValueError(f"Unsupported DB backend: {backend}")
    requested = tuple(sorted(set(symbols)))
    if not requested:
        raise ValueError("Select at least one BOŚ futures contract")
    placeholder = "?" if backend == "duckdb" else "%s"
    with closing(connection.cursor()) as cursor:
        # Fail before any mutation on unknown/wrong instrument identities.
        contract_rows: dict[str, tuple[str, str | None]] = {}
        cursor.execute(
            'SELECT "CONTRACT_ID", "INSTRUMENT_TYPE", "VENUE" FROM "DERIVATIVE_CONTRACTS"'
        )
        for sym, kind, venue in cursor.fetchall():
            sym = str(sym)
            if sym in requested:
                if sym in contract_rows:
                    raise ValueError(f"Duplicate registered futures contract {sym}")
                contract_rows[sym] = (str(kind).upper(), str(venue).upper() if venue else None)
        for sym in requested:
            if sym not in contract_rows:
                raise ValueError(f"BOŚ futures contract not registered: {sym}")
            if contract_rows[sym] != ("FUTURE", "GPW"):
                raise ValueError(
                    f"BOŚ source requires a verified GPW FUTURE: {sym} {contract_rows[sym]}"
                )
        cursor.execute('SELECT "PROVIDER_ID", "PROVIDER_CODE", "IS_ACTIVE" FROM "PROVIDERS"')
        providers = [
            (int(pid), str(code).upper(), active) for pid, code, active in cursor.fetchall()
        ]
        bossa = [p for p in providers if p[1] == PROVIDER_CODE]
        if len(bossa) > 1:
            raise ValueError("Duplicate BOSSA provider registrations")
        if bossa and not bossa[0][2]:
            raise ValueError("BOSSA provider is inactive; review provider registry before enabling")
        provider_id = bossa[0][0] if bossa else max((p[0] for p in providers), default=0) + 1
        cursor.execute(
            'SELECT "CONTRACT_ID", "PROVIDER_ID", "PROVIDER_SYMBOL", "IS_ACTIVE", '
            '"VALID_FROM", "VALID_TO" FROM "DERIVATIVE_PROVIDER_SYMBOLS"'
        )
        existing: dict[str, list[tuple[str, bool, object, object]]] = {}
        for sym, pid, alias, active, valid_from, valid_to in cursor.fetchall():
            if int(pid) == provider_id and str(sym) in requested:
                existing.setdefault(str(sym), []).append(
                    (str(alias), bool(active), valid_from, valid_to)
                )
        absent = []
        for sym in requested:
            mappings = existing.get(sym, [])
            if not mappings:
                absent.append(sym)
            elif len(mappings) != 1 or mappings[0][0] != sym or not mappings[0][1]:
                raise ValueError(f"Conflicting BOŚ provider mapping: {sym} {mappings}")
            elif mappings[0][3] is not None:
                raise ValueError(f"Closed BOŚ provider mapping requires review: {sym}")
        if not write:
            return int(not bossa), len(absent)
        cursor.execute("BEGIN")
        try:
            if not bossa:
                cursor.execute(
                    'INSERT INTO "PROVIDERS" ("PROVIDER_ID", "PROVIDER_CODE", "NAME", '
                    '"PRIORITY", "IS_ACTIVE") VALUES (' + ",".join([placeholder] * 5) + ")",
                    (provider_id, PROVIDER_CODE, PROVIDER_NAME, PROVIDER_PRIORITY, True),
                )
            seq = "DERIVATIVE_PROVIDER_SYMBOLS_ID_SEQ"
            nextval = f"nextval('{seq}')" if backend == "duckdb" else f'"{seq}".NEXTVAL'
            for sym in absent:
                cursor.execute(
                    'INSERT INTO "DERIVATIVE_PROVIDER_SYMBOLS" '
                    '("PROVIDER_SYMBOL_ID", "CONTRACT_ID", "PROVIDER_ID", '
                    '"PROVIDER_SYMBOL", "VALID_FROM", "IS_ACTIVE") VALUES ('
                    + nextval
                    + ","
                    + ",".join([placeholder] * 5)
                    + ")",
                    (sym, provider_id, sym, VALID_FROM.isoformat(), True),
                )
            cursor.execute("COMMIT")
        except Exception:
            cursor.execute("ROLLBACK")
            raise
        return int(not bossa), len(absent)
