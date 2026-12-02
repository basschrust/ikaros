"""SQL storage for the Ikaros Ingestion Control (IIC) batch state machine.

The caller owns retry/lease eligibility. This adapter owns SQL, cursor handling
and backend details. One IIC writer at a time (Snowflake UNIQUE is not enforced).
"""

from __future__ import annotations

from contextlib import closing
from typing import Any, Protocol


class BatchKeyLike(Protocol):
    dataset: str
    symbol: str
    provider: str
    start: Any
    end: Any


DDL = """CREATE TABLE IF NOT EXISTS "IIC_BATCHES" (
    "BATCH_ID" VARCHAR NOT NULL,
    "DATASET" VARCHAR NOT NULL,
    "SYMBOL" VARCHAR NOT NULL,
    "PROVIDER" VARCHAR NOT NULL,
    "START_DATE" DATE NOT NULL,
    "END_DATE" DATE NOT NULL,
    "STATUS" VARCHAR NOT NULL,
    "ATTEMPTS" NUMBER(38,0) NOT NULL DEFAULT 0,
    "FETCHED_ROWS" NUMBER(38,0),
    "CANDIDATE_ROWS" NUMBER(38,0),
    "ERROR_MESSAGE" VARCHAR,
    "STARTED_AT" TIMESTAMP_NTZ,
    "FINISHED_AT" TIMESTAMP_NTZ,
    "UPDATED_AT" TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)"""

KEY_WHERE = (
    '"DATASET" = %s AND "SYMBOL" = %s AND "PROVIDER" = %s '
    'AND "START_DATE" = TO_DATE(%s) AND "END_DATE" = TO_DATE(%s)'
)


def _params(key: BatchKeyLike) -> tuple[str, str, str, str, str]:
    return (key.dataset, key.symbol, key.provider, key.start.isoformat(), key.end.isoformat())


class IICStore:
    def __init__(self, connection: Any) -> None:
        self.connection = connection

    def prepare(self) -> None:
        with closing(self.connection.cursor()) as cur:
            cur.execute(DDL)

    def read_raw(self, key: BatchKeyLike) -> tuple | None:
        with closing(self.connection.cursor()) as cur:
            cur.execute(
                'SELECT "BATCH_ID", "STATUS", "STARTED_AT", "ATTEMPTS" '
                'FROM "IIC_BATCHES" WHERE ' + KEY_WHERE,
                _params(key),
            )
            records = cur.fetchall()
        if len(records) > 1:
            raise RuntimeError(f"Duplicate IIC state rows for {key}")
        return records[0] if records else None

    def insert_running(self, *, batch_id: str, key: BatchKeyLike) -> None:
        with closing(self.connection.cursor()) as cur:
            cur.execute(
                'INSERT INTO "IIC_BATCHES" '
                '("BATCH_ID", "DATASET", "SYMBOL", "PROVIDER", "START_DATE", '
                '"END_DATE", "STATUS", "ATTEMPTS", "STARTED_AT", "UPDATED_AT") '
                "VALUES (%s, %s, %s, %s, TO_DATE(%s), TO_DATE(%s), "
                "'RUNNING', 1, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP())",
                (batch_id, *_params(key)),
            )

    def restart_running(self, *, batch_id: str) -> None:
        with closing(self.connection.cursor()) as cur:
            cur.execute(
                'UPDATE "IIC_BATCHES" SET "STATUS" = %s, '
                '"ATTEMPTS" = "ATTEMPTS" + 1, '
                '"STARTED_AT" = CURRENT_TIMESTAMP(), "FINISHED_AT" = NULL, '
                '"FETCHED_ROWS" = NULL, "CANDIDATE_ROWS" = NULL, '
                '"ERROR_MESSAGE" = NULL, "UPDATED_AT" = CURRENT_TIMESTAMP() '
                'WHERE "BATCH_ID" = %s',
                ("RUNNING", batch_id),
            )

    def finish(
        self,
        *,
        batch_id: str,
        status: str,
        fetched: int,
        candidate: int,
        error: str | None,
    ) -> None:
        with closing(self.connection.cursor()) as cur:
            cur.execute(
                'UPDATE "IIC_BATCHES" SET "STATUS" = %s, '
                '"FETCHED_ROWS" = %s, "CANDIDATE_ROWS" = %s, '
                '"ERROR_MESSAGE" = %s, "FINISHED_AT" = CURRENT_TIMESTAMP(), '
                '"UPDATED_AT" = CURRENT_TIMESTAMP() WHERE "BATCH_ID" = %s',
                (status, fetched, candidate, (error or "")[:4000] or None, batch_id),
            )
