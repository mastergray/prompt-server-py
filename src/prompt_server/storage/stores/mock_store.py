"""In-memory PromptStore for local and embedded use."""

# Keep method annotations from evaluating during import.
from __future__ import annotations

from asyncio import Lock  # Serialize job transitions within one store.
from collections import deque  # Hold pending IDs in FIFO order.
from dataclasses import replace  # Replace saved records instead of mutating them.
from datetime import UTC, datetime  # Timestamp transitions in UTC.
from itertools import count  # Assign job IDs and independent attempt sequences.

# Apply the same storage contract, normalized jobs, and transition errors as SQLite.
from ...jobs.prompt_job_record import PromptJobRecord  # Handle backend-neutral records.
from ...jobs.prompt_job_error import PromptJobError  # Represent a saved failure.
from ..prompt_store_filters import PromptStoreFilters  # Read storage-level filter criteria.
from ..prompt_store_page import PromptStorePage  # Return records with a continuation boundary.
from ..prompt_store import PromptStore


class MockStore(PromptStore):
    """Keep job history and FIFO claims in memory for this store instance."""

    ###############
    # Constructor #
    ###############

    def __init__(self) -> None:
        """Initialize empty history, a FIFO queue, and their shared lock."""
        self._started = False
        self._lock = Lock()
        self._jobs: dict[int, PromptJobRecord] = {}
        self._pending: deque[int] = deque()
        # IDs order public history. Attempt sequences order claims and change
        # on retry, while public history keeps the job in its original place.
        self._ids = count(1)
        self._attempts = count(1)

    ###########################
    # Public Instance Methods #
    ###########################

    async def start(self) -> None:
        """Take ownership for one lifespan without resetting in-memory jobs."""
        if self._started:
            raise RuntimeError("The in-memory store is already started.")
        self._started = True

    async def close(self) -> None:
        """Release ownership while retaining history in this instance."""
        self._started = False

    # Job creation and lookup

    async def create(self, prompt: str, *, agent: str) -> PromptJobRecord:
        """Add a new snapshot to history and enqueue its ID."""
        async with self._lock:
            job = PromptJobRecord(
                id=next(self._ids), prompt=prompt, agent=agent, status=PromptJobRecord.STATUS["PENDING"],
                response="", error=None, created_at=datetime.now(UTC), started_at=None,
                finished_at=None, enqueue_sequence=next(self._attempts),
            )
            self._jobs[job.id] = job
            self._pending.append(job.id)
            return replace(job)

    async def get(self, job_id: int) -> PromptJobRecord | None:
        """Return the latest stored snapshot if the ID exists."""
        async with self._lock:
            job = self._jobs.get(job_id)
            return replace(job) if job is not None else None

    async def list_jobs(
        self, *, filters: PromptStoreFilters, limit: int, before_id: int | None = None
    ) -> PromptStorePage:
        """Scan matching snapshots in descending ID order under the store lock."""
        if limit < 1:
            raise ValueError("The page limit must be positive.")
        async with self._lock:
            items: list[PromptJobRecord] = []
            for job_id in reversed(self._jobs):
                if before_id is not None and job_id >= before_id:
                    continue
                job = self._jobs[job_id]
                if not _matches(job, filters):
                    continue
                if len(items) == limit:
                    return PromptStorePage(tuple(items), items[-1].id)
                items.append(replace(job))
            return PromptStorePage(tuple(items), None)

    #############################
    # Claims and attempt writes #
    #############################

    async def claim_next(self) -> PromptJobRecord | None:
        """Remove the queue head and mark it processing in the same lock scope."""
        async with self._lock:
            if not self._pending:
                return None
            job_id = self._pending.popleft()
            job = replace(self._jobs[job_id], status=PromptJobRecord.STATUS["PROCESSING"], started_at=datetime.now(UTC))
            self._jobs[job_id] = job
            return replace(job)

    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
        """Add the chunk to the matching attempt under the store lock."""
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
        error: PromptJobError | None = None,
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
                job, status=PromptJobRecord.STATUS["ERROR" if error else "DONE"],
                response=job.response if response is None else response,
                error=error, finished_at=datetime.now(UTC),
            )
            return True

    ##########################
    # Cancellation and retry #
    ##########################

    async def cancel_pending(self, job_id: int) -> PromptJobRecord:
        """Remove a pending ID from the queue and save its cancellation."""
        async with self._lock:
            job = self._require(job_id)
            if job.status != PromptJobRecord.STATUS["PENDING"]:
                raise PromptJobError.cancel_not_allowed()
            self._pending.remove(job_id)
            cancelled = replace(job, status=PromptJobRecord.STATUS["CANCELLED"], finished_at=datetime.now(UTC))
            self._jobs[job_id] = cancelled
            return replace(cancelled)

    async def retry_failed(self, job_id: int) -> PromptJobRecord:
        """Clear the failed attempt's state and enqueue the same job ID again."""
        async with self._lock:
            job = self._require(job_id)
            if job.status != PromptJobRecord.STATUS["ERROR"]:
                raise PromptJobError.retry_not_allowed()
            pending = replace(
                job, status=PromptJobRecord.STATUS["PENDING"], response="", error=None, started_at=None,
                finished_at=None, enqueue_sequence=next(self._attempts),
            )
            self._jobs[job_id] = pending
            self._pending.append(job_id)
            return replace(pending)

    ############################
    # Private Instance Methods #
    ############################

    def _active(self, job_id: int, attempt: int) -> PromptJobRecord | None:
        """Resolve an active attempt while the caller holds the store lock."""
        job = self._jobs.get(job_id)
        if job is not None and job.status == PromptJobRecord.STATUS["PROCESSING"] and job.enqueue_sequence == attempt:
            return replace(job)
        return None

    def _require(self, job_id: int) -> PromptJobRecord:
        """Resolve a job or raise the public not-found error."""
        job = self._jobs.get(job_id)
        if job is None:
            raise PromptJobError.prompt_not_found()
        return job


def _matches(job: PromptJobRecord, filters: PromptStoreFilters) -> bool:
    """Check whether a job belongs in the requested history page."""
    return (
        (not filters.statuses or job.status_label in filters.statuses)
        and (filters.error_code is None or (job.error is not None and job.error.label == filters.error_code))
        and (filters.created_from is None or job.created_at >= filters.created_from)
        and (filters.created_before is None or job.created_at < filters.created_before)
    )
