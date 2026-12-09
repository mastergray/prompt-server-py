"""Job service shared by the built-in routes and extensions."""

# Keep type annotations separate from runtime job validation.
from __future__ import annotations

import asyncio  # Recognize cancellations during accepted writes.
from collections.abc import Awaitable, Callable  # Type write operations and injected callbacks.

# Publish committed cancellation and retry transitions.
from ..api.sse import JobEvents, status_event
# Share job types, job transition errors, and the store with the queue.
from ..storage.store import Job, JobFilters, JobOperationError, JobPage, JobStatus, PromptStore, StoreUnavailable


class Jobs:
    """Validate routing and input before invoking atomic store operations."""

    ###############
    # Constructor #
    ###############

    def __init__(
        self, store: PromptStore, is_agent_registered: Callable[[str], bool], dispatch_check_for_jobs: Callable[[], None],
        max_prompt_bytes: int, events: JobEvents,
    ) -> None:
        """Bind the store, agent lookup, job check dispatch, and event publisher."""
        self._store = store
        self._is_agent_registered = is_agent_registered
        self._dispatch_check_for_jobs = dispatch_check_for_jobs
        self._max_prompt_bytes = max_prompt_bytes
        self._events = events
        self._accepting = True

    ###########################
    # Public Instance Methods #
    ###########################

    def stop_accepting(self) -> None:
        """Reject mutations once the application begins shutting down."""
        self._accepting = False

    async def submit(self, *, agent: str, prompt: str) -> Job:
        """Persist a pending job and signal work without running the agent inline."""
        self._ensure_accepting()
        self._require_agent(agent)
        if not isinstance(prompt, str) or not prompt.strip() or "\x00" in prompt:
            raise JobOperationError("INVALID_PROMPT", "A nonblank prompt without NUL is required.")
        try:
            size = len(prompt.encode("utf-8"))
        except UnicodeError:
            raise JobOperationError("INVALID_PROMPT", "The prompt is not valid UTF-8 text.") from None
        if size > self._max_prompt_bytes:
            raise JobOperationError("INVALID_PROMPT", "The prompt exceeds the byte limit.")
        return await self._persist_and_dispatch_check(self._store.create(prompt, agent=agent))

    async def read(self, job_id: int) -> Job:
        """Read the latest snapshot or raise the public not-found error."""
        job = await self._store.get(job_id)
        if job is None:
            raise JobOperationError("PROMPT_NOT_FOUND", "No job has that ID.")
        return job

    async def list_jobs(self, *, filters: JobFilters, limit: int, before_id: int | None) -> JobPage:
        """Read a page from the store using the caller's filters and ID boundary."""
        return await self._store.list_jobs(filters=filters, limit=limit, before_id=before_id)

    async def cancel(self, job_id: int) -> Job:
        """Cancel pending work and publish the committed status change."""
        self._ensure_accepting()
        return await self._events.commit(lambda: self._store.cancel_pending(job_id), status_event)

    async def retry(self, job_id: int) -> Job:
        """Requeue a failed job under the same ID and original agent."""
        self._ensure_accepting()
        job = await self.read(job_id)
        if job.status is not JobStatus.ERROR:
            raise JobOperationError("RETRY_NOT_ALLOWED", "Only failed jobs can be retried.")
        # Agent assignment and the registry are immutable. Checking them here
        # does not replace the store's atomic state guard on the write.
        self._require_agent(job.agent)
        return await self._persist_and_dispatch_check(
            self._events.commit(lambda: self._store.retry_failed(job_id), status_event),
        )

    ############################
    # Private Instance Methods #
    ############################

    async def _persist_and_dispatch_check(self, write: Awaitable[Job]) -> Job:
        """Dispatch a check after the write settles, even if the HTTP waiter is gone."""
        try:
            saved = await write
        except asyncio.CancelledError:
            # SQLite and the event boundary wait for an already-started
            # write before raising cancellation, so it may have committed.
            self._dispatch_check_for_jobs()
            raise
        self._dispatch_check_for_jobs()
        return saved

    def _require_agent(self, name: str) -> None:
        """Reject a submission or retry whose assigned agent is unavailable."""
        if not self._is_agent_registered(name):
            raise JobOperationError("AGENT_NOT_REGISTERED", "The assigned agent is not registered.")

    def _ensure_accepting(self) -> None:
        """Prevent new job mutations from starting during shutdown."""
        if not self._accepting:
            raise StoreUnavailable("The job service is shutting down.")
