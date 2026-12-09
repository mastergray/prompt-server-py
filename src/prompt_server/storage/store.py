"""Shared job records and the lifecycle and operations of a prompt store."""

# Let job factories annotate their own return type.
from __future__ import annotations

from dataclasses import dataclass, field  # Define filter and result-page records.
from datetime import datetime  # Type stored timestamps and date filters.
from types import SimpleNamespace  # Preserve attribute lookup for the legacy status import.
from typing import Protocol  # Allow stores to implement the interface structurally.

# Retain the existing storage imports for integrations using the old module.
from ..jobs.job_error import JobError as JobError
from ..jobs.prompt_job import PromptJob

Job = PromptJob
# Older Python integrations can still look up codes as JobStatus.DONE, etc.
JobStatus = SimpleNamespace(**PromptJob.STATUS)


class StoreUnavailable(RuntimeError):
    """The store cannot complete an operation."""


class JobOperationError(ValueError):
    """The requested transition is not permitted."""

    def __init__(self, code: str, message: str) -> None:
        """Pair a stable client error code with its public explanation."""
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class JobFilters:
    """Optional status, error-code, and creation-time constraints on job lists."""

    statuses: frozenset[int] = field(default_factory=frozenset)
    error_code: str | None = None
    created_from: datetime | None = None
    created_before: datetime | None = None


@dataclass(frozen=True, slots=True)
class JobPage:
    """An ordered page of snapshots and the ID boundary for the next read."""

    items: tuple[PromptJob, ...]
    next_before_id: int | None


class PromptStore(Protocol):
    """Own atomic job transitions without depending on HTTP or runners.

    A retry keeps the public ID, assigns a new FIFO position, and invalidates
    output and finish writes made with the old attempt sequence. Return
    detached job snapshots so local edits cannot change stored state.
    """

    async def start(self) -> None:
        """Make operations available and recover abandoned attempts if durable."""
        ...

    async def close(self) -> None:
        """Release active resources, allowing a later sequential startup."""
        ...

    async def create(self, prompt: str, *, agent: str) -> PromptJob:
        """Persist a new pending job with its prompt and assigned agent."""
        ...

    async def get(self, job_id: int) -> PromptJob | None:
        """Read a job snapshot, or return None when the ID is absent."""
        ...

    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None
    ) -> JobPage:
        """Read one page of matching jobs below an optional exclusive ID boundary."""
        ...

    async def claim_next(self) -> PromptJob | None:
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

    async def cancel_pending(self, job_id: int) -> PromptJob:
        """Mark a job cancelled only if it has not been claimed."""
        ...

    async def retry_failed(self, job_id: int) -> PromptJob:
        """Return a failed job to the tail of the queue with a fresh attempt sequence."""
        ...
