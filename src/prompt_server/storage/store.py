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
    """The states a job can occupy from submission to a terminal outcome."""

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
        """Pair a stable client error code with its public explanation."""
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class JobError:
    """A public failure record saved on a job, not an exception."""

    code: str
    message: str

    ##################
    # Static Methods #
    ##################

    @staticmethod
    def interrupted() -> JobError:
        """Describe an attempt stopped by shutdown or found abandoned at startup."""
        return JobError("PROMPT_INTERRUPTED", "The job was interrupted.")

    @staticmethod
    def runner_failed() -> JobError:
        """Report an unsuccessful attempt without exposing private diagnostics."""
        return JobError("RUNNER_FAILED", "The runner failed.")

    @staticmethod
    def output_overflow() -> JobError:
        """Report a full output buffer with the existing runner failure code."""
        return JobError("RUNNER_FAILED", "The runner output buffer filled up.")

    @staticmethod
    def output_store_failed() -> JobError:
        """Report that a chunk could not be saved to the job's preview."""
        return JobError("STORE_FAILED", "The server could not save runner output.")

    @staticmethod
    def agent_not_registered() -> JobError:
        """Report that an attempt's stored agent has no registered handler."""
        return JobError("AGENT_NOT_REGISTERED", "The assigned agent is not registered.")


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
    """Optional status, error-code, and creation-time constraints on job lists."""

    statuses: frozenset[JobStatus] = field(default_factory=frozenset)
    error_code: str | None = None
    created_from: datetime | None = None
    created_before: datetime | None = None


@dataclass(frozen=True, slots=True)
class JobPage:
    """An ordered page of snapshots and the ID boundary for the next read."""

    items: tuple[Job, ...]
    next_before_id: int | None


class PromptStore(Protocol):
    """Own atomic job transitions without depending on HTTP or runners.

    A retry keeps the public ID, assigns a new FIFO position, and invalidates
    output and finish writes made with the old attempt sequence.
    """

    async def create(self, prompt: str, *, agent: str) -> Job:
        """Persist a new pending job with its prompt and assigned agent."""
        ...

    async def get(self, job_id: int) -> Job | None:
        """Read a job snapshot, or return None when the ID is absent."""
        ...

    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None
    ) -> JobPage:
        """Read one page of matching jobs below an optional exclusive ID boundary."""
        ...

    async def claim_next(self) -> Job | None:
        """Atomically move the oldest pending job into processing."""
        ...

    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
        """Append stdout when the specified attempt still owns the job."""
        ...

    async def finish(
        self,
        job_id: int,
        attempt: int,
        *,
        response: str | None = None,
        error: JobError | None = None,
    ) -> bool:
        """Save a terminal result or error for the specified active attempt."""
        ...

    async def cancel_pending(self, job_id: int) -> Job:
        """Mark a job cancelled only if it has not been claimed."""
        ...

    async def retry_failed(self, job_id: int) -> Job:
        """Return a failed job to the tail of the queue with a fresh attempt sequence."""
        ...


class MemoryPromptStore(PromptStore):
    """Serialize transitions and return immutable snapshots."""

    def __init__(self) -> None:
        """Initialize empty history, a FIFO queue, and their shared lock."""
        self._lock = Lock()
        self._jobs: dict[int, Job] = {}
        self._pending: deque[int] = deque()
        # IDs order public history. Attempt sequences order claims and change
        # on retry, while public history keeps the job in its original place.
        self._ids = count(1)
        self._attempts = count(1)

    ###########################
    # Job creation and lookup #
    ###########################

    async def create(self, prompt: str, *, agent: str) -> Job:
        """Add a new snapshot to history and enqueue its ID."""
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
        """Return the latest stored snapshot if the ID exists."""
        async with self._lock:
            return self._jobs.get(job_id)

    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None
    ) -> JobPage:
        """Scan matching snapshots in descending ID order under the store lock."""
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

    #############################
    # Claims and attempt writes #
    #############################

    async def claim_next(self) -> Job | None:
        """Remove the queue head and mark it processing in the same lock scope."""
        async with self._lock:
            if not self._pending:
                return None
            job_id = self._pending.popleft()
            job = replace(self._jobs[job_id], status=JobStatus.PROCESSING, started_at=datetime.now(UTC))
            self._jobs[job_id] = job
            return job

    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
        """Replace the active snapshot with one that includes the new chunk."""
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
        """Finish the matching active attempt and record its final snapshot."""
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

    ##########################
    # Cancellation and retry #
    ##########################

    async def cancel_pending(self, job_id: int) -> Job:
        """Remove a pending ID from the queue and save its cancellation."""
        async with self._lock:
            job = self._require(job_id)
            if job.status is not JobStatus.PENDING:
                raise JobOperationError("CANCEL_NOT_ALLOWED", "Only pending jobs can be cancelled.")
            self._pending.remove(job_id)
            cancelled = replace(job, status=JobStatus.CANCELLED, finished_at=datetime.now(UTC))
            self._jobs[job_id] = cancelled
            return cancelled

    async def retry_failed(self, job_id: int) -> Job:
        """Clear the failed attempt's state and enqueue the same job ID again."""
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

    #################
    # Lookup guards #
    #################

    def _active(self, job_id: int, attempt: int) -> Job | None:
        """Resolve an active attempt while the caller holds the store lock."""
        job = self._jobs.get(job_id)
        if job is not None and job.status is JobStatus.PROCESSING and job.enqueue_sequence == attempt:
            return job
        return None

    def _require(self, job_id: int) -> Job:
        """Resolve a job or raise the public not-found error."""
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
