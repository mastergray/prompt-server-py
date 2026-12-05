"""Shared job types and storage operations for Milestone 1A."""

from __future__ import annotations

from asyncio import Lock
from collections import deque
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from itertools import count
from typing import Protocol


class JobStatus(StrEnum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    DONE = "DONE"
    ERROR = "ERROR"
    CANCELLED = "CANCELLED"


class StoreUnavailable(RuntimeError):
    """The store cannot complete an operation."""


class JobOperationError(ValueError):
    """The requested transition is not permitted."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class JobError:
    code: str
    message: str


@dataclass(frozen=True, slots=True)
class Job:
    """An immutable snapshot, with a stable job ID and a per-attempt sequence."""

    id: int
    prompt: str
    agent: str
    status: JobStatus
    response: str
    error: JobError | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    enqueue_sequence: int


@dataclass(frozen=True, slots=True)
class JobFilters:
    statuses: frozenset[JobStatus] = field(default_factory=frozenset)
    error_code: str | None = None
    created_from: datetime | None = None
    created_before: datetime | None = None


@dataclass(frozen=True, slots=True)
class JobPage:
    items: tuple[Job, ...]
    next_before_id: int | None


class PromptStore(Protocol):
    """Own atomic job transitions without depending on HTTP or runners.

    A retry keeps the public ID, assigns a new FIFO position, and invalidates
    output and finish writes made with the old attempt sequence.
    """

    async def create(self, prompt: str, *, agent: str) -> Job: ...
    async def get(self, job_id: int) -> Job | None: ...
    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None
    ) -> JobPage: ...
    async def claim_next(self) -> Job | None: ...
    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool: ...
    async def finish(
        self,
        job_id: int,
        attempt: int,
        *,
        response: str | None = None,
        error: JobError | None = None,
    ) -> bool: ...
    async def cancel_pending(self, job_id: int) -> Job: ...
    async def retry_failed(self, job_id: int) -> Job: ...


class MemoryPromptStore(PromptStore):
    """Serialize transitions and return immutable snapshots."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._jobs: dict[int, Job] = {}
        self._pending: deque[int] = deque()
        # IDs order public history. Attempt sequences order claims and change
        # on retry, while public history keeps the job in its original place.
        self._ids = count(1)
        self._attempts = count(1)

    # Job creation and lookup

    async def create(self, prompt: str, *, agent: str) -> Job:
        async with self._lock:
            job = Job(
                id=next(self._ids), prompt=prompt, agent=agent, status=JobStatus.PENDING,
                response="", error=None, created_at=datetime.now(UTC), started_at=None,
                finished_at=None, enqueue_sequence=next(self._attempts),
            )
            self._jobs[job.id] = job
            self._pending.append(job.id)
            return job

    async def get(self, job_id: int) -> Job | None:
        async with self._lock:
            return self._jobs.get(job_id)

    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None
    ) -> JobPage:
        if limit < 1:
            raise ValueError("The page limit must be positive.")
        async with self._lock:
            items: list[Job] = []
            for job_id in reversed(self._jobs):
                if before_id is not None and job_id >= before_id:
                    continue
                job = self._jobs[job_id]
                if not _matches(job, filters):
                    continue
                if len(items) == limit:
                    return JobPage(tuple(items), items[-1].id)
                items.append(job)
            return JobPage(tuple(items), None)

    # Claims and attempt writes

    async def claim_next(self) -> Job | None:
        async with self._lock:
            if not self._pending:
                return None
            job_id = self._pending.popleft()
            job = replace(self._jobs[job_id], status=JobStatus.PROCESSING, started_at=datetime.now(UTC))
            self._jobs[job_id] = job
            return job

    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
        async with self._lock:
            job = self._active(job_id, attempt)
            if job is None:
                return False
            self._jobs[job_id] = replace(job, response=job.response + chunk)
            return True

    async def finish(
        self,
        job_id: int,
        attempt: int,
        *,
        response: str | None = None,
        error: JobError | None = None,
    ) -> bool:
        if (response is None) == (error is None):
            raise ValueError("Provide either a response or an error.")
        async with self._lock:
            job = self._active(job_id, attempt)
            if job is None:
                return False
            # Success replaces the streamed preview. Failure preserves it so
            # clients can inspect partial progress before retrying.
            self._jobs[job_id] = replace(
                job, status=JobStatus.ERROR if error else JobStatus.DONE,
                response=job.response if response is None else response, error=error,
                finished_at=datetime.now(UTC),
            )
            return True

    # Cancellation and retry

    async def cancel_pending(self, job_id: int) -> Job:
        async with self._lock:
            job = self._require(job_id)
            if job.status is not JobStatus.PENDING:
                raise JobOperationError("CANCEL_NOT_ALLOWED", "Only pending jobs can be cancelled.")
            self._pending.remove(job_id)
            cancelled = replace(job, status=JobStatus.CANCELLED, finished_at=datetime.now(UTC))
            self._jobs[job_id] = cancelled
            return cancelled

    async def retry_failed(self, job_id: int) -> Job:
        async with self._lock:
            job = self._require(job_id)
            if job.status is not JobStatus.ERROR:
                raise JobOperationError("RETRY_NOT_ALLOWED", "Only failed jobs can be retried.")
            pending = replace(
                job, status=JobStatus.PENDING, response="", error=None, started_at=None,
                finished_at=None, enqueue_sequence=next(self._attempts),
            )
            self._jobs[job_id] = pending
            self._pending.append(job_id)
            return pending

    # Lookup guards

    def _active(self, job_id: int, attempt: int) -> Job | None:
        job = self._jobs.get(job_id)
        if job is not None and job.status is JobStatus.PROCESSING and job.enqueue_sequence == attempt:
            return job
        return None

    def _require(self, job_id: int) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise JobOperationError("PROMPT_NOT_FOUND", "No job has that ID.")
        return job


def _matches(job: Job, filters: JobFilters) -> bool:
    return (
        (not filters.statuses or job.status in filters.statuses)
        and (filters.error_code is None or (job.error is not None and job.error.code == filters.error_code))
        and (filters.created_from is None or job.created_at >= filters.created_from)
        and (filters.created_before is None or job.created_at < filters.created_before)
    )
