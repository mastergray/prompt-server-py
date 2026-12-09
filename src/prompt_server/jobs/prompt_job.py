"""Represent a stored prompt and apply lifecycle operations through its store."""

# Defer annotations for the explicitly supplied store.
from __future__ import annotations

from datetime import datetime  # Type the job's submission and attempt timestamps.
from typing import TYPE_CHECKING, ClassVar  # Share status codes without adding fields to snapshots.

from .prompt_job_error import PromptJobError  # Describe a failed attempt without a private exception.

if TYPE_CHECKING:
    from ..storage.store import JobFilters, JobPage, PromptStore  # Type the explicitly supplied store.


class PromptJob:
    """A local job record with a stable ID and a per-attempt sequence."""

    ################
    # Class Fields #
    ################

    # Use integer codes in Python and keep stable labels at external boundaries.
    STATUS: ClassVar[dict[str, int]] = {
        "ERROR": -1,
        "PENDING": 0,
        "PROCESSING": 1,
        "DONE": 2,
        "CANCELLED": 3,
    }
    TERMINAL_STATUSES: ClassVar[frozenset[int]] = frozenset({STATUS["ERROR"], STATUS["DONE"], STATUS["CANCELLED"]})

    ###############
    # Constructor #
    ###############

    def __init__(
        self,
        id: int,
        prompt: str,
        agent: str,
        status: int,
        response: str,
        error: PromptJobError | None,
        created_at: datetime,
        started_at: datetime | None,
        finished_at: datetime | None,
        enqueue_sequence: int,
    ) -> None:
        """Build a local job record without saving or scheduling work."""

        # Identify the stored job and retain the prompt and handler chosen at submission:
        self.id = id
        self.prompt = prompt
        self.agent = agent

        # Capture the attempt's state, output preview or result, and any saved error:
        self.status = status
        self.response = response
        self.error = error

        # Retain the submission time and current attempt timestamps:
        self.created_at = created_at
        self.started_at = started_at
        self.finished_at = finished_at

        # Preserve FIFO order and identify the attempt so stale writes can be rejected:
        self.enqueue_sequence = enqueue_sequence

    ##############
    # Properties #
    ##############

    @property
    def status_label(self) -> str:
        """Return the status label used by HTTP, SSE, and SQLite."""
        return self.label_for_status(self.status)

    ###########################
    # Public Instance Methods #
    ###########################

    def __eq__(self, other: object) -> bool:
        """Compare job records by their instance fields rather than identity."""
        if type(self) is not type(other):
            return NotImplemented
        return vars(self) == vars(other)

    async def append_output(self, store: PromptStore, chunk: str) -> bool:
        """Append output only if this snapshot still identifies the active attempt."""
        return await store.append_response(self.id, self.enqueue_sequence, chunk)

    async def finish(
        self, store: PromptStore, *, response: str | None = None, error: PromptJobError | None = None,
    ) -> bool:
        """Save a terminal result only if this snapshot identifies the active attempt."""
        return await store.finish(self.id, self.enqueue_sequence, response=response, error=error)

    async def cancel(self, store: PromptStore) -> PromptJob:
        """Cancel this job if the store still has it pending."""
        return await store.cancel_pending(self.id)

    async def retry(self, store: PromptStore) -> PromptJob:
        """Ask the store to requeue this failed job with a fresh attempt sequence."""
        return await store.retry_failed(self.id)

    #################
    # Class Methods #
    #################

    @classmethod
    def label_for_status(cls, code: int) -> str:
        """Resolve an internal code to its stable external label."""
        for label, value in cls.STATUS.items():
            if code == value:
                return label
        raise ValueError(f"Unknown job status code: {code!r}")

    @classmethod
    async def create(cls, store: PromptStore, prompt: str, *, agent: str) -> PromptJob:
        """Persist a new pending job without scheduling an execution check."""
        return await store.create(prompt, agent=agent)

    @classmethod
    async def get(cls, store: PromptStore, job_id: int) -> PromptJob | None:
        """Read the latest snapshot of a job by its stable ID."""
        return await store.get(job_id)

    @classmethod
    async def list_jobs(
        cls, store: PromptStore, *, filters: JobFilters, limit: int, before_id: int | None = None,
    ) -> JobPage:
        """Read a filtered page of snapshots from the supplied store."""
        return await store.list_jobs(filters=filters, limit=limit, before_id=before_id)

    @classmethod
    async def claim_next(cls, store: PromptStore) -> PromptJob | None:
        """Ask the store to atomically claim the oldest pending job."""
        return await store.claim_next()
