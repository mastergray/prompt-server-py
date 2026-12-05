"""Shared job types and storage operations for Milestone 1A."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol


class JobStatus(StrEnum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    DONE = "DONE"
    ERROR = "ERROR"
    CANCELLED = "CANCELLED"


class StoreUnavailable(RuntimeError):
    """The store cannot complete an operation."""


class JobOperationError(ValueError):
    """The requested transition is not permitted."""

    code: str


@dataclass(frozen=True, slots=True)
class JobError:
    code: str
    message: str


@dataclass(frozen=True, slots=True)
class Job:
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
    statuses: frozenset[JobStatus] = field(default_factory=frozenset)
    error_code: str | None = None
    created_from: datetime | None = None
    created_before: datetime | None = None


@dataclass(frozen=True, slots=True)
class JobPage:
    items: tuple[Job, ...]
    next_before_id: int | None


class PromptStore(Protocol):
    """Own atomic transitions. Output and finish are guarded by the claim sequence."""

    async def create(self, prompt: str, *, agent: str) -> Job: ...
    async def get(self, job_id: int) -> Job | None: ...
    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None
    ) -> JobPage: ...
    async def claim_next(self) -> Job | None: ...
    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool: ...
    async def finish(
        self,
        job_id: int,
        attempt: int,
        *,
        response: str | None = None,
        error: JobError | None = None,
    ) -> bool: ...
    async def cancel_pending(self, job_id: int) -> Job: ...
    async def retry_failed(self, job_id: int) -> Job: ...


class MemoryPromptStore(PromptStore):
    """In-memory implementation scaffold."""

    async def create(self, prompt: str, *, agent: str) -> Job:
        raise NotImplementedError("Milestone 1A: create pending job")

    async def get(self, job_id: int) -> Job | None:
        raise NotImplementedError("Milestone 1A: read job")

    async def list_jobs(
        self, *, filters: JobFilters, limit: int, before_id: int | None = None
    ) -> JobPage:
        raise NotImplementedError("Milestone 1A: filter and page jobs")

    async def claim_next(self) -> Job | None:
        raise NotImplementedError("Milestone 1A: atomically claim pending job")

    async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
        raise NotImplementedError("Milestone 1A: append guarded output")

    async def finish(
        self,
        job_id: int,
        attempt: int,
        *,
        response: str | None = None,
        error: JobError | None = None,
    ) -> bool:
        raise NotImplementedError("Milestone 1A: save terminal outcome")

    async def cancel_pending(self, job_id: int) -> Job:
        raise NotImplementedError("Milestone 1A: cancel pending work")

    async def retry_failed(self, job_id: int) -> Job:
        raise NotImplementedError("Milestone 1A: requeue failed work")
