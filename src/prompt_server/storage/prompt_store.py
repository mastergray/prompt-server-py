"""Define atomic persistence operations for stored prompt records."""

# Defer evaluation of the storage contract annotations.
from __future__ import annotations

from typing import Protocol  # Allow stores to implement the interface structurally.

from ..jobs.prompt_job_record import PromptJobRecord  # Return normalized job data.
from ..jobs.prompt_job_error import PromptJobError  # Type persisted failures.

# Expose the backend-neutral inputs and results used by the storage contract.
from .prompt_store_filters import PromptStoreFilters  # Read storage-level filter criteria.
from .prompt_store_page import PromptStorePage  # Return records with a continuation boundary.


class StoreUnavailable(RuntimeError):
    """The store cannot complete an operation."""


class PromptStore(Protocol):
    """Own atomic job transitions without depending on HTTP or runners.

    A retry keeps the public ID, assigns a new FIFO position, and invalidates
    output and finish writes made with the old attempt sequence. Return
    detached, normalized jobs rather than backend-specific rows.
    """

    async def start(self) -> None:
        """Make operations available and recover abandoned attempts if durable."""
        ...

    async def close(self) -> None:
        """Release active resources, allowing a later sequential startup."""
        ...

    async def create(self, prompt: str, *, agent: str) -> PromptJobRecord:
        """Persist a new pending job with its prompt and assigned agent."""
        ...

    async def get(self, job_id: int) -> PromptJobRecord | None:
        """Read a job snapshot, or return None when the ID is absent."""
        ...

    async def list_jobs(
        self, *, filters: PromptStoreFilters, limit: int, before_id: int | None = None
    ) -> PromptStorePage:
        """Read one page of matching jobs below an optional exclusive ID boundary."""
        ...

    async def claim_next(self) -> PromptJobRecord | None:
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
        error: PromptJobError | None = None,
    ) -> bool:
        """Save a terminal result or error for the specified active attempt."""
        ...

    async def cancel_pending(self, job_id: int) -> PromptJobRecord:
        """Mark a job cancelled only if it has not been claimed."""
        ...

    async def retry_failed(self, job_id: int) -> PromptJobRecord:
        """Return a failed job to the tail of the queue with a fresh attempt sequence."""
        ...
