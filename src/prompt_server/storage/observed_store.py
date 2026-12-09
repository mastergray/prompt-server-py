"""Observe committed job changes without coupling store writes to HTTP."""

# Allow the store to refer to the supporting change type below.
from __future__ import annotations

import asyncio  # Coordinate commits and bound the work queued for each subscriber.
from collections.abc import Awaitable, Callable  # Type write operations and their projections.
from dataclasses import dataclass  # Carry only the data that changed on a job.
from typing import ClassVar, TypeVar  # Type fixed terminal states and generic commit results.

from ..jobs.job_error import JobError  # Publish the public failure record.
from ..jobs.prompt_job import JobStatus, PromptJob  # Describe snapshots and transitions.
from .store import JobFilters, JobOperationError, JobPage, PromptStore, StoreUnavailable  # Adapt the store contract.

_T = TypeVar("_T")


class ObservedPromptStore:
    """Share one commit and subscription boundary around an authoritative store."""

    ################
    # Class Fields #
    ################

    _TERMINAL: ClassVar[frozenset[JobStatus]] = frozenset({JobStatus.DONE, JobStatus.ERROR, JobStatus.CANCELLED})

    ###############
    # Constructor #
    ###############

    def __init__(self, store: PromptStore, *, subscriber_capacity: int = 64) -> None:
        """Wrap an unopened store without taking its lifecycle away from the queue."""

        # Keep persistence and recovery in the underlying backend:
        self._store = store

        # Serialize observed writes with snapshot-and-subscribe:
        self._boundary = asyncio.Lock()

        # Limit pending updates per observer and index active subscriptions by job ID:
        self._subscriber_capacity = subscriber_capacity
        self._subscribers: dict[int, set[asyncio.Queue[JobChange | None]]] = {}

        # Refuse new subscriptions after shutdown:
        self._closed = False

    ###########################
    # Public Instance Methods #
    ###########################

    async def start(self) -> None:
        """Start the backing store before serving jobs."""
        await self._store.start()
        self._closed = False

    async def close(self) -> None:
        """Close persistence and end remaining observers after the last write."""
        try:
            await self._store.close()
        finally:
            self._closed = True
            for listeners in self._subscribers.values():
                for listener in listeners:
                    self._end(listener)
            self._subscribers.clear()

    async def create(self, prompt: str, *, agent: str) -> PromptJob:
        """Save a new job, which cannot already have a subscriber."""
        return await self._store.create(prompt, agent=agent)

    async def get(self, job_id: int) -> PromptJob | None:
        """Read the latest snapshot without subscribing to changes."""
        return await self._store.get(job_id)

    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None,
    ) -> JobPage:
        """Keep ordinary listing outside the subscription boundary."""
        return await self._store.list_jobs(filters=filters, limit=limit, before_id=before_id)

    async def claim_next(self) -> PromptJob | None:
        """Publish the processing status only for a successful claim."""
        return await self._commit(self._store.claim_next, self._status_change)

    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
        """Publish stdout once the active attempt's preview includes it."""
        return await self._commit(
            lambda: self._store.append_response(job_id, attempt, chunk),
            lambda saved: JobChange(job_id, chunk=chunk) if saved else None,
        )

    async def finish(
        self, job_id: int, attempt: int, *, response: str | None = None, error: JobError | None = None,
    ) -> bool:
        """Publish the saved terminal result without doing a second read."""
        return await self._commit(
            lambda: self._store.finish(job_id, attempt, response=response, error=error),
            lambda saved: JobChange(
                job_id, status=JobStatus.ERROR if error is not None else JobStatus.DONE,
                response=response, error=error,
            ) if saved else None,
        )

    async def cancel_pending(self, job_id: int) -> PromptJob:
        """Publish cancellation only when it wins the transition."""
        return await self._commit(lambda: self._store.cancel_pending(job_id), self._status_change)

    async def retry_failed(self, job_id: int) -> PromptJob:
        """Publish the requeued job after a successful explicit retry."""
        return await self._commit(lambda: self._store.retry_failed(job_id), self._status_change)

    async def subscribe(self, job_id: int) -> tuple[PromptJob, asyncio.Queue[JobChange | None] | None]:
        """Take a snapshot and attach the following changes without a gap."""
        async with self._boundary:
            if self._closed:
                raise StoreUnavailable("Job events are shutting down.")
            job = await self._store.get(job_id)
            if job is None:
                raise JobOperationError("PROMPT_NOT_FOUND", "No job has that ID.")
            if job.status in self._TERMINAL:
                return job, None
            listener: asyncio.Queue[JobChange | None] = asyncio.Queue(maxsize=self._subscriber_capacity)
            self._subscribers.setdefault(job_id, set()).add(listener)
            return job, listener

    def unsubscribe(self, job_id: int, listener: asyncio.Queue[JobChange | None]) -> None:
        """Remove one observer without affecting the associated job."""
        listeners = self._subscribers.get(job_id)
        if listeners is not None:
            listeners.discard(listener)
            if not listeners:
                del self._subscribers[job_id]

    ############################
    # Private Instance Methods #
    ############################

    async def _commit(
        self, operation: Callable[[], Awaitable[_T]], project: Callable[[_T], JobChange | None],
    ) -> _T:
        """Settle an already-started write and its notification before unlocking."""
        async with self._boundary:
            async def write() -> _T:
                saved = await operation()
                if change := project(saved):
                    self._publish(change)
                return saved

            task = asyncio.create_task(write())
            cancelled = False
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    cancelled = True
                except Exception:
                    break
            if cancelled:
                if not task.cancelled():
                    task.exception()
                raise asyncio.CancelledError
            return task.result()

    def _publish(self, change: JobChange) -> None:
        """Offer a committed change without waiting for any observer."""
        for listener in tuple(self._subscribers.get(change.job_id, ())):
            try:
                listener.put_nowait(change)
            except asyncio.QueueFull:
                self._end(listener)
                self.unsubscribe(change.job_id, listener)
            else:
                if change.status in self._TERMINAL:
                    # A retry is a new attempt, not part of this terminal stream.
                    self.unsubscribe(change.job_id, listener)

    ##################
    # Static Methods #
    ##################

    @staticmethod
    def _status_change(job: PromptJob | None) -> JobChange | None:
        """Project only the status and terminal payload from a job snapshot."""
        if job is None:
            return None
        return JobChange(job.id, status=job.status, response=job.response, error=job.error)

    @staticmethod
    def _end(listener: asyncio.Queue[JobChange | None]) -> None:
        """Discard an incomplete stream and wake its observer to close it."""
        while not listener.empty():
            listener.get_nowait()
        listener.put_nowait(None)


@dataclass(frozen=True, slots=True)
class JobChange:
    """Describe one committed output chunk or status change for a job."""

    # Identify the stored job that changed:
    job_id: int

    # Carry newly saved stdout for an output update:
    chunk: str | None = None

    # Carry state and any terminal result for a status update:
    status: JobStatus | None = None
    response: str | None = None
    error: JobError | None = None
