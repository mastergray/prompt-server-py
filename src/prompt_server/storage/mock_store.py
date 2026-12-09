"""In-memory PromptStore for local and embedded use."""

# Keep method annotations from evaluating during import.
from __future__ import annotations

from asyncio import Lock  # Serialize job transitions within one store.
from collections import deque  # Hold pending IDs in FIFO order.
from dataclasses import replace  # Update frozen job snapshots.
from datetime import UTC, datetime  # Timestamp transitions in UTC.
from itertools import count  # Assign job IDs and independent attempt sequences.

# Apply the same storage contract, job records, and transition errors as SQLite.
from ..jobs.prompt_job import PromptJob
from .store import JobError, JobFilters, JobOperationError, JobPage, JobStatus, PromptStore


class MockStore(PromptStore):
    """Keep job history and FIFO claims in memory for this store instance."""

    ###############
    # Constructor #
    ###############

    def __init__(self) -> None:
        """Initialize empty history, a FIFO queue, and their shared lock."""
        self._started = False
        self._lock = Lock()
        self._jobs: dict[int, PromptJob] = {}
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

    async def create(self, prompt: str, *, agent: str) -> PromptJob:
        """Add a new snapshot to history and enqueue its ID."""
        async with self._lock:
            job = PromptJob(
                id=next(self._ids), prompt=prompt, agent=agent, status=JobStatus.PENDING,
                response="", error=None, created_at=datetime.now(UTC), started_at=None,
                finished_at=None, enqueue_sequence=next(self._attempts),
            )
            self._jobs[job.id] = job
            self._pending.append(job.id)
            return job

    async def get(self, job_id: int) -> PromptJob | None:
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
            items: list[PromptJob] = []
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

    async def claim_next(self) -> PromptJob | None:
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

    async def cancel_pending(self, job_id: int) -> PromptJob:
        """Remove a pending ID from the queue and save its cancellation."""
        async with self._lock:
            job = self._require(job_id)
            if job.status is not JobStatus.PENDING:
                raise JobOperationError("CANCEL_NOT_ALLOWED", "Only pending jobs can be cancelled.")
            self._pending.remove(job_id)
            cancelled = replace(job, status=JobStatus.CANCELLED, finished_at=datetime.now(UTC))
            self._jobs[job_id] = cancelled
            return cancelled

    async def retry_failed(self, job_id: int) -> PromptJob:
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

    ############################
    # Private Instance Methods #
    ############################

    def _active(self, job_id: int, attempt: int) -> PromptJob | None:
        """Resolve an active attempt while the caller holds the store lock."""
        job = self._jobs.get(job_id)
        if job is not None and job.status is JobStatus.PROCESSING and job.enqueue_sequence == attempt:
            return job
        return None

    def _require(self, job_id: int) -> PromptJob:
        """Resolve a job or raise the public not-found error."""
        job = self._jobs.get(job_id)
        if job is None:
            raise JobOperationError("PROMPT_NOT_FOUND", "No job has that ID.")
        return job


def _matches(job: PromptJob, filters: JobFilters) -> bool:
    """Check whether a job belongs in the requested history page."""
    return (
        (not filters.statuses or job.status in filters.statuses)
        and (filters.error_code is None or (job.error is not None and job.error.code == filters.error_code))
        and (filters.created_from is None or job.created_at >= filters.created_from)
        and (filters.created_before is None or job.created_at < filters.created_before)
    )
