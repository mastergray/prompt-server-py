"""Shared job records and the lifecycle and operations of a prompt store."""

# Let job factories annotate their own return type.
from __future__ import annotations

from dataclasses import dataclass, field  # Define immutable job and filter records.
from datetime import datetime  # Type stored timestamps and date filters.
from enum import StrEnum  # Preserve job status strings across storage and HTTP.
from typing import Protocol  # Allow stores to implement the interface structurally.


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

    async def start(self) -> None:
        """Make operations available and recover abandoned attempts if durable."""
        ...

    async def close(self) -> None:
        """Release active resources, allowing a later sequential startup."""
        ...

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
