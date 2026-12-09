"""Manage job persistence and publish committed updates to subscribers."""

# Defer annotations for shared job and storage contracts.
from __future__ import annotations

import asyncio  # Coordinate commits and bound the work queued for each subscriber.
from collections.abc import Awaitable, Callable  # Type write operations and their projections.
from typing import TypeVar  # Match each write's return type to its event callback.

from ..storage.prompt_store_filters import PromptStoreFilters  # Keep filtering with the backend.
from ..storage.prompt_store_page import PromptStorePage  # Preserve the backend's page boundary.
from ..storage.prompt_store import PromptStore, StoreUnavailable  # Bind a backend and report shutdown.
from .prompt_job_record import PromptJobRecord  # Read and write normalized job snapshots.
from .prompt_job_error import PromptJobError  # Save failures or reject invalid operations.
from .prompt_job_manager_event import PromptJobManagerEvent  # Describe updates once they commit.

# A store write, its event callback's input, and _commit's return all share this type.
_WriteResult = TypeVar("_WriteResult")


class PromptJobManager:
    """Bind one store and coordinate job operations and subscriptions."""

    ###############
    # Constructor #
    ###############

    def __init__(self, store: PromptStore, *, subscriber_capacity: int = 64) -> None:
        """Bind the configured store without opening it."""

        # Keep persistence and recovery in the underlying backend:
        self._store = store

        # Order committed updates against launching a new subscription:
        self._boundary = asyncio.Lock()

        # Limit pending updates per observer and index active subscriptions by job ID:
        self._subscriber_capacity = subscriber_capacity
        self._subscribers: dict[int, set[asyncio.Queue[PromptJobManagerEvent | None]]] = {}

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
        async with self._boundary:
            self._closed = True
            try:
                await self._store.close()
            finally:
                for listeners in self._subscribers.values():
                    for listener in listeners:
                        self._end(listener)
                self._subscribers.clear()

    async def create(self, prompt: str, *, agent: str) -> PromptJobRecord:
        """Persist a new job without waking the worker or publishing to a subscriber."""
        return await self._store.create(prompt, agent=agent)

    async def get(self, job_id: int) -> PromptJobRecord | None:
        """Read the latest snapshot without subscribing to changes."""
        return await self._store.get(job_id)

    async def list_jobs(
        self, *, filters: PromptStoreFilters, limit: int, before_id: int | None = None,
    ) -> PromptStorePage:
        """Keep ordinary listing outside the subscription boundary."""
        return await self._store.list_jobs(filters=filters, limit=limit, before_id=before_id)

    async def claim_next(self) -> PromptJobRecord | None:
        """Publish the processing status only for a successful claim."""
        return await self._commit(self._store.claim_next, self._status_change)

    async def append_output(self, job: PromptJobRecord, chunk: str) -> bool:
        """Publish stdout once the active attempt's preview includes it."""
        job_id, attempt = job.id, job.enqueue_sequence
        return await self._commit(
            lambda: self._store.append_response(job_id, attempt, chunk),
            lambda saved: PromptJobManagerEvent(job_id, chunk=chunk) if saved else None,
        )

    async def finish(
        self, job: PromptJobRecord, *, response: str | None = None, error: PromptJobError | None = None,
    ) -> bool:
        """Publish the saved terminal result without doing a second read."""
        job_id, attempt = job.id, job.enqueue_sequence
        return await self._commit(
            lambda: self._store.finish(job_id, attempt, response=response, error=error),
            lambda saved: PromptJobManagerEvent(
                job_id, status="ERROR" if error is not None else "DONE",
                response=response, error=error,
            ) if saved else None,
        )

    async def cancel(self, job_id: int) -> PromptJobRecord:
        """Publish cancellation only when it wins the transition."""
        return await self._commit(lambda: self._store.cancel_pending(job_id), self._status_change)

    async def retry(self, job_id: int) -> PromptJobRecord:
        """Publish the requeued job after a successful explicit retry."""
        return await self._commit(lambda: self._store.retry_failed(job_id), self._status_change)

    async def subscribe(self, job_id: int) -> tuple[PromptJobRecord, asyncio.Queue[PromptJobManagerEvent | None] | None]:
        """Take a snapshot and attach the following changes without a gap."""
        async with self._boundary:
            if self._closed:
                raise StoreUnavailable("Job events are shutting down.")
            job = await self._store.get(job_id)
            if job is None:
                raise PromptJobError.prompt_not_found()
            if job.status in PromptJobRecord.TERMINAL_STATUSES:
                return job, None
            listener: asyncio.Queue[PromptJobManagerEvent | None] = asyncio.Queue(maxsize=self._subscriber_capacity)
            self._subscribers.setdefault(job_id, set()).add(listener)
            return job, listener

    def unsubscribe(self, job_id: int, listener: asyncio.Queue[PromptJobManagerEvent | None]) -> None:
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
        self,
        operation: Callable[[], Awaitable[_WriteResult]],
        project: Callable[[_WriteResult], PromptJobManagerEvent | None],
    ) -> _WriteResult:
        """Settle a started write and publish its event before unlocking.

        Pass the store result to `project` and return that same result to the
        caller. For example, finishing passes through a boolean, while
        cancellation passes through the saved job. Returning None from
        `project` suppresses the event without changing the write result.
        """
        async with self._boundary:
            async def write() -> _WriteResult:
                """Run the write and publish any event derived from its result."""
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

    def _publish(self, change: PromptJobManagerEvent) -> None:
        """Offer a committed change without waiting for any observer."""
        for listener in tuple(self._subscribers.get(change.job_id, ())):
            try:
                listener.put_nowait(change)
            except asyncio.QueueFull:
                self._end(listener)
                self.unsubscribe(change.job_id, listener)
            else:
                if change.status is not None and PromptJobRecord.STATUS[change.status] in PromptJobRecord.TERMINAL_STATUSES:
                    # A retry is a new attempt, not part of this terminal stream.
                    self.unsubscribe(change.job_id, listener)

    ##################
    # Static Methods #
    ##################

    @staticmethod
    def _status_change(job: PromptJobRecord | None) -> PromptJobManagerEvent | None:
        """Project only the status and terminal payload from a job snapshot."""
        if job is None:
            return None
        return PromptJobManagerEvent(job.id, status=job.status_label, response=job.response, error=job.error)

    @staticmethod
    def _end(listener: asyncio.Queue[PromptJobManagerEvent | None]) -> None:
        """Discard an incomplete stream and wake its observer to close it."""
        while not listener.empty():
            listener.get_nowait()
        listener.put_nowait(None)
