"""Durable PromptStore with short, guarded SQLite transactions."""

# Defer evaluation of store and transaction annotations.
from __future__ import annotations

import asyncio  # Serialize database access and run blocking operations off the event loop.
import sqlite3  # Open the database, execute transactions, and decode rows.
from collections.abc import Callable  # Type the function executed inside a transaction.
from datetime import UTC, datetime  # Store and restore UTC timestamps.
from pathlib import Path  # Locate the SQLite database.
from types import TracebackType  # Describe exceptions leaving the inspection context.
from typing import Self, TypeVar  # Type the context return and the result of a transaction.

# Implement the shared store contract, records, and transition errors.
from ...jobs.prompt_job_record import PromptJobRecord  # Handle backend-neutral records.
from ...jobs.prompt_job_error import PromptJobError  # Represent a saved failure.
from ..prompt_store_filters import PromptStoreFilters  # Read storage-level filter criteria.
from ..prompt_store_page import PromptStorePage  # Return records with a continuation boundary.
from ..prompt_store import PromptStore, StoreUnavailable

_T = TypeVar("_T")
_SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS queue_sequence (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO queue_sequence(singleton, value) VALUES (1, 0);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    prompt TEXT NOT NULL,
    agent TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'PROCESSING', 'DONE', 'ERROR', 'CANCELLED')),
    response TEXT NOT NULL DEFAULT '',
    error_code TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    enqueue_sequence INTEGER NOT NULL UNIQUE
);
CREATE INDEX IF NOT EXISTS jobs_by_claim ON jobs(status, enqueue_sequence);
PRAGMA user_version = 1;
COMMIT;
"""


class SQLitePromptStore(PromptStore):
    """Open one connection per store and serialize access outside the event loop.

    Queue startup opens and recovers the database. Entering the inspection
    context only opens it, so reading stopped state does not recover jobs.
    """

    ###############
    # Constructor #
    ###############

    def __init__(self, path: Path) -> None:
        """Save the database path without opening a connection yet."""
        self._path = path
        self._connection: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()

    ###########################
    # Public Instance Methods #
    ###########################

    # Connection lifecycle and startup recovery

    async def __aenter__(self) -> Self:
        """Open the connection outside the event loop without recovering jobs."""
        async with self._lock:
            if self._connection is not None:
                raise RuntimeError("The SQLite store is already open.")
            try:
                await _in_thread(self._connect)
            except BaseException:
                await _in_thread(self._close)
                raise
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None,
    ) -> None:
        """Close the connection after any current operation releases the lock."""
        await self.close()

    async def start(self) -> None:
        """Open the queue's store and recover abandoned attempts before dispatch."""
        await self.__aenter__()
        try:
            await self.recover_interrupted()
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        """Close the connection without losing committed history."""
        async with self._lock:
            await _in_thread(self._close)

    async def recover_interrupted(self) -> None:
        """Preserve previews and mark all abandoned claims terminal in one transaction."""
        interrupted = PromptJobError.interrupted()

        def recover(db: sqlite3.Connection) -> None:
            """Apply the same saved error as live interruption without changing previews."""
            db.execute(
                """UPDATE jobs SET status = 'ERROR', error_code = ?,
                          error_message = ?, finished_at = ?
                   WHERE status = 'PROCESSING'""",
                (interrupted.label, interrupted.message, _now()),
            )

        await self._run(recover, write=True)

    ###########################
    # Job creation and lookup #
    ###########################

    async def create(self, prompt: str, *, agent: str) -> PromptJobRecord:
        """Insert a pending job and allocate its queue sequence in one transaction."""
        def create_job(db: sqlite3.Connection) -> PromptJobRecord:
            cursor = db.execute(
                """INSERT INTO jobs(prompt, agent, status, created_at, enqueue_sequence)
                   VALUES (?, ?, 'PENDING', ?, ?)""",
                (prompt, agent, _now(), _next_sequence(db)),
            )
            assert cursor.lastrowid is not None
            return _require(db, cursor.lastrowid)

        return await self._run(create_job, write=True)

    async def get(self, job_id: int) -> PromptJobRecord | None:
        """Read a committed snapshot for the given ID."""
        return await self._run(lambda db: _read(db, job_id))

    async def list_jobs(
        self, *, filters: PromptStoreFilters, limit: int, before_id: int | None = None,
    ) -> PromptStorePage:
        """Filter and page committed rows using a descending job-ID boundary."""
        if limit < 1:
            raise ValueError("The page limit must be positive.")
        clauses: list[str] = []
        params: list[str | int] = []
        if before_id is not None and before_id < 2**63:
            clauses.append("id < ?")
            params.append(_sqlite_id(before_id))
        if filters.statuses:
            placeholders = ", ".join("?" for _ in filters.statuses)
            clauses.append(f"status IN ({placeholders})")
            params.extend(sorted(filters.statuses))
        if filters.error_code is not None:
            clauses.append("error_code = ?")
            params.append(filters.error_code)
        if filters.created_from is not None:
            clauses.append("created_at >= ?")
            params.append(_timestamp(filters.created_from))
        if filters.created_before is not None:
            clauses.append("created_at < ?")
            params.append(_timestamp(filters.created_before))
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        params.append(limit + 1)

        def read_page(db: sqlite3.Connection) -> PromptStorePage:
            rows = db.execute(f"SELECT * FROM jobs{where} ORDER BY id DESC LIMIT ?", params).fetchall()
            items = tuple(_record(row) for row in rows[:limit])
            return PromptStorePage(items, items[-1].id if len(rows) > limit else None)

        return await self._run(read_page)

    #############################
    # Claims and attempt writes #
    #############################

    async def claim_next(self) -> PromptJobRecord | None:
        """Select and claim the oldest pending row in one write transaction."""
        def claim(db: sqlite3.Connection) -> PromptJobRecord | None:
            row = db.execute(
                "SELECT id FROM jobs WHERE status = 'PENDING' ORDER BY enqueue_sequence LIMIT 1",
            ).fetchone()
            if row is None:
                return None
            db.execute(
                "UPDATE jobs SET status = 'PROCESSING', started_at = ? WHERE id = ?",
                (_now(), row["id"]),
            )
            return _require(db, row["id"])

        return await self._run(claim, write=True)

    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
        """Append a chunk only if the active row still matches the attempt sequence."""
        def append(db: sqlite3.Connection) -> bool:
            return db.execute(
                """UPDATE jobs SET response = response || ?
                   WHERE id = ? AND status = 'PROCESSING' AND enqueue_sequence = ?""",
                (chunk, _sqlite_id(job_id), _sqlite_id(attempt)),
            ).rowcount == 1

        return await self._run(append, write=True)

    async def finish(
        self, job_id: int, attempt: int, *, response: str | None = None, error: PromptJobError | None = None,
    ) -> bool:
        """Commit the matching attempt's result or error and finish time."""
        if (response is None) == (error is None):
            raise ValueError("Provide either a response or an error.")

        def finish_attempt(db: sqlite3.Connection) -> bool:
            return db.execute(
                """UPDATE jobs SET status = ?, response = coalesce(?, response),
                          error_code = ?, error_message = ?, finished_at = ?
                   WHERE id = ? AND status = 'PROCESSING' AND enqueue_sequence = ?""",
                (
                    "ERROR" if error else "DONE", response, error.label if error else None,
                    error.message if error else None, _now(), _sqlite_id(job_id), _sqlite_id(attempt),
                ),
            ).rowcount == 1

        return await self._run(finish_attempt, write=True)

    ##########################
    # Cancellation and retry #
    ##########################

    async def cancel_pending(self, job_id: int) -> PromptJobRecord:
        """Check that a row is pending and cancel it in one transaction."""
        def cancel(db: sqlite3.Connection) -> PromptJobRecord:
            job = _require(db, job_id)
            if job.status != PromptJobRecord.STATUS["PENDING"]:
                raise PromptJobError.cancel_not_allowed()
            db.execute("UPDATE jobs SET status = 'CANCELLED', finished_at = ? WHERE id = ?", (_now(), job.id))
            return _require(db, job.id)

        return await self._run(cancel, write=True)

    async def retry_failed(self, job_id: int) -> PromptJobRecord:
        """Reset a failed row and allocate a new queue position without changing its ID."""
        def retry(db: sqlite3.Connection) -> PromptJobRecord:
            job = _require(db, job_id)
            if job.status != PromptJobRecord.STATUS["ERROR"]:
                raise PromptJobError.retry_not_allowed()
            db.execute(
                """UPDATE jobs SET status = 'PENDING', response = '', error_code = NULL,
                          error_message = NULL, started_at = NULL, finished_at = NULL, enqueue_sequence = ?
                   WHERE id = ?""",
                (_next_sequence(db), job.id),
            )
            return _require(db, job.id)

        return await self._run(retry, write=True)

    ############################
    # Private Instance Methods #
    ############################

    def _connect(self) -> None:
        """Open the database, configure WAL, and initialize the schema if needed."""
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self._path, timeout=0.25, isolation_level=None, check_same_thread=False)
            self._connection = db
            db.row_factory = sqlite3.Row
            if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
                if db.execute("PRAGMA journal_mode = WAL").fetchone()[0] != "wal":
                    raise StoreUnavailable("The database does not support SQLite WAL.")
            db.execute("PRAGMA synchronous = FULL")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                db.executescript(_SCHEMA)
            elif version != 1:
                raise StoreUnavailable("The SQLite schema version is not supported.")
        except (OSError, sqlite3.Error) as exc:
            raise StoreUnavailable("Cannot open the SQLite job database.") from exc

    def _close(self) -> None:
        """Close the connection and clear the reference while the store is locked."""
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    async def _run(self, operation: Callable[[sqlite3.Connection], _T], *, write: bool = False) -> _T:
        """Serialize connection access and commit writes before returning their results."""
        async with self._lock:
            connection = self._connection
            if connection is None:
                raise StoreUnavailable("The SQLite store is not open.")

            def execute() -> _T:
                try:
                    if write:
                        # Reserve the write before reading guarded state,
                        # rather than upgrading a read transaction mid-claim.
                        connection.execute("BEGIN IMMEDIATE")
                    value = operation(connection)
                    if write:
                        # Callers can now expose this state through HTTP,
                        # SSE, or the console. No runner runs inside this transaction.
                        connection.commit()
                    return value
                except BaseException as exc:
                    if connection.in_transaction:
                        connection.rollback()
                    if isinstance(exc, sqlite3.Error):
                        raise StoreUnavailable("SQLite could not complete the job operation.") from exc
                    raise

            return await _in_thread(execute)


async def _in_thread(operation: Callable[[], _T]) -> _T:
    # A cancelled request may have committed. Never release the connection's
    # lock or close the database until that thread has actually stopped.
    thread = asyncio.create_task(asyncio.to_thread(operation))
    cancelled = False
    while not thread.done():
        try:
            await asyncio.shield(thread)
        except asyncio.CancelledError:
            cancelled = True
        except Exception:
            break
    if cancelled:
        thread.exception()
        raise asyncio.CancelledError
    return thread.result()


def _timestamp(value: datetime) -> str:
    # Both stored timestamps and query bounds use fixed-width UTC strings
    # so SQLite's text comparison preserves chronological ordering.
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def _now() -> str:
    return _timestamp(datetime.now(UTC))


def _sqlite_id(value: int) -> int:
    # Oversized public paths must be treated as absent, not a failed bind.
    return value if 0 < value < 2**63 else -1


def _read(db: sqlite3.Connection, job_id: int) -> PromptJobRecord | None:
    row = db.execute("SELECT * FROM jobs WHERE id = ?", (_sqlite_id(job_id),)).fetchone()
    return _record(row) if row is not None else None


def _require(db: sqlite3.Connection, job_id: int) -> PromptJobRecord:
    job = _read(db, job_id)
    if job is None:
        raise PromptJobError.prompt_not_found()
    return job


def _next_sequence(db: sqlite3.Connection) -> int:
    db.execute("UPDATE queue_sequence SET value = value + 1 WHERE singleton = 1")
    return db.execute("SELECT value FROM queue_sequence WHERE singleton = 1").fetchone()[0]


def _record(row: sqlite3.Row) -> PromptJobRecord:
    return PromptJobRecord(
        id=row["id"], prompt=row["prompt"], agent=row["agent"], status=PromptJobRecord.STATUS[row["status"]],
        response=row["response"],
        error=PromptJobError(row["error_code"], row["error_message"]) if row["error_code"] is not None else None,
        created_at=datetime.fromisoformat(row["created_at"]),
        started_at=datetime.fromisoformat(row["started_at"]) if row["started_at"] else None,
        finished_at=datetime.fromisoformat(row["finished_at"]) if row["finished_at"] else None,
        enqueue_sequence=row["enqueue_sequence"],
    )
