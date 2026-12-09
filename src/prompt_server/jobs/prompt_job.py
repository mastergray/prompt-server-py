"""Represent a stored prompt and create its payload-free wake-up."""

# Defer the wake-up return type to the supporting class below.
from __future__ import annotations

from dataclasses import dataclass  # Define immutable job snapshots and work messages.
from datetime import datetime  # Type the job's submission and attempt timestamps.
from enum import StrEnum  # Keep saved job statuses stable across storage and HTTP.

from .job_error import JobError  # Describe a failed attempt without a private exception.


@dataclass(frozen=True, slots=True)
class PromptJob:
    """An immutable snapshot, with a stable job ID and a per-attempt sequence."""

    # Identify the stored job and the prompt and handler chosen at submission:
    id: int
    prompt: str
    agent: str

    # Track the attempt's progress, its preview or final response, and any saved failure:
    status: JobStatus
    response: str
    error: JobError | None

    # Retain the original submission time and the current attempt's timing:
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    # Order the queue and prevent stale writes after a retry:
    enqueue_sequence: int

    ##################
    # Static Methods #
    ##################

    @staticmethod
    def check_for_work() -> CheckForWork:
        """Wake the execution worker without naming a job or carrying its prompt."""
        return CheckForWork()


class JobStatus(StrEnum):
    """The states a job can occupy from submission to a terminal outcome."""

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    DONE = "DONE"
    ERROR = "ERROR"
    CANCELLED = "CANCELLED"


@dataclass(frozen=True, slots=True)
class CheckForWork:
    """Ask the prompt agent to claim work from the store."""
