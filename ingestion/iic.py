"""Ikaros Ingestion Control: batch identity, leases and retry policy.

SQL and cursor handling live in database.iic_store. Assumes one IIC writer at
a time: Snowflake standard-table UNIQUE constraints are informational.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from typing import Any
import uuid

from database.iic_store import IICStore


class Status(str, Enum):
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    NO_DATA = "NO_DATA"
    FAILED = "FAILED"


@dataclass(frozen=True)
class BatchKey:
    dataset: str
    symbol: str
    provider: str
    start: date
    end: date

    def __post_init__(self):
        if self.dataset not in {"FX", "GPW", "US", "PSE", "XETRA", "PARIS", "LSE", "BSE"}:
            raise ValueError("dataset must be FX, GPW, US, PSE, XETRA, PARIS, LSE or BSE")
        if not self.symbol or not self.provider:
            raise ValueError("symbol/provider cannot be empty")
        if self.start > self.end:
            raise ValueError("start cannot be after end")


@dataclass(frozen=True)
class BatchState:
    status: Status
    started_at: datetime | None = None
    attempts: int = 0


def should_run(
    state: BatchState | None,
    *,
    now: datetime,
    lease_minutes: int = 90,
    force: bool = False,
    retry_no_data: bool = False,
) -> tuple[bool, str]:
    if lease_minutes < 1:
        raise ValueError("lease_minutes must be positive")
    if state is None:
        return True, "NEW"
    if state.status is Status.RUNNING and state.started_at is not None:
        started = (
            state.started_at.replace(tzinfo=timezone.utc)
            if state.started_at.tzinfo is None
            else state.started_at
        )
        reference = now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now
        if reference - started < timedelta(minutes=lease_minutes):
            return False, "IN_PROGRESS"
    if state.status is Status.SUCCESS and not force:
        return False, "ALREADY_SUCCESSFUL"
    if state.status is Status.NO_DATA and not (retry_no_data or force):
        return False, "NO_DATA_CACHED"
    return True, "RETRY" if state.status in (Status.FAILED, Status.RUNNING) else "RECHECK"


class SnowflakeIIC:
    """Checkpoint API; no transaction spans provider HTTP calls."""

    def __init__(self, connection: Any):
        self.connection = connection  # compatibility for existing callers
        self._store = IICStore(connection)

    def prepare(self) -> None:
        self._store.prepare()

    def read(self, key: BatchKey) -> tuple[str, BatchState] | None:
        record = self._store.read_raw(key)
        if record is None:
            return None
        batch_id, status, started, attempts = record
        return str(batch_id), BatchState(Status(status), started, int(attempts))

    def start(
        self,
        key: BatchKey,
        *,
        force: bool = False,
        retry_no_data: bool = False,
        lease_minutes: int = 90,
    ) -> tuple[bool, str]:
        current = self.read(key)
        eligible, reason = should_run(
            current[1] if current else None,
            now=datetime.now(timezone.utc),
            lease_minutes=lease_minutes,
            force=force,
            retry_no_data=retry_no_data,
        )
        if not eligible:
            return False, reason
        if current is None:
            self._store.insert_running(batch_id=str(uuid.uuid4()), key=key)
        else:
            self._store.restart_running(batch_id=current[0])
        return True, reason

    def finish(
        self,
        key: BatchKey,
        status: Status,
        *,
        fetched: int = 0,
        candidate: int = 0,
        error: str | None = None,
    ) -> None:
        if status is Status.RUNNING:
            raise ValueError("Cannot finish with RUNNING")
        if fetched < 0 or candidate < 0:
            raise ValueError("Row counts must be nonnegative")
        found = self.read(key)
        if found is None or found[1].status is not Status.RUNNING:
            raise RuntimeError(f"Batch is not RUNNING: {key}")
        self._store.finish(
            batch_id=found[0],
            status=status.value,
            fetched=fetched,
            candidate=candidate,
            error=error,
        )
