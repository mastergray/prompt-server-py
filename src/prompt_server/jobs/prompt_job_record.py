"""Define the normalized data for one saved prompt job."""

from dataclasses import dataclass  # Define the fields of a detached job.
from datetime import datetime  # Carry submission and attempt timestamps.
from typing import ClassVar  # Keep status codes out of the instance fields.

from .prompt_job_error import PromptJobError  # Carry the saved failure, if any.


@dataclass(slots=True)
class PromptJobRecord:
    """The saved state of one job without a store or persistence methods."""

    ################
    # Class Fields #
    ################

    # Use integer codes in Python and stable labels at external boundaries:
    STATUS: ClassVar[dict[str, int]] = {
        "ERROR": -1,
        "PENDING": 0,
        "PROCESSING": 1,
        "DONE": 2,
        "CANCELLED": 3,
    }
    TERMINAL_STATUSES: ClassVar[frozenset[int]] = frozenset({STATUS["ERROR"], STATUS["DONE"], STATUS["CANCELLED"]})

    ###################
    # Instance Fields #
    ###################

    # Identify the job and retain the prompt and assigned handler:
    id: int
    prompt: str
    agent: str

    # Carry the current state, response or preview, and saved failure:
    status: int
    response: str
    error: PromptJobError | None

    # Retain submission time and the current attempt's timestamps:
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    # Determine FIFO position and identify the attempt allowed to write:
    enqueue_sequence: int

    ##############
    # Properties #
    ##############

    @property
    def status_label(self) -> str:
        """Return the status label used by HTTP, SSE, and SQLite."""
        return self.label_for_status(self.status)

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
