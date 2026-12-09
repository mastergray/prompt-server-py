"""Define the event delivered to job manager subscribers after a commit."""

from dataclasses import dataclass  # Carry only the committed change.

from .prompt_job_error import PromptJobError  # Include a committed failure in a status update.


@dataclass(frozen=True, slots=True)
class PromptJobManagerEvent:
    """Describe one committed output chunk or status change for a job."""

    ###################
    # Instance Fields #
    ###################

    # Identify the stored job that changed:
    job_id: int

    # Carry newly saved stdout for an output update:
    chunk: str | None = None

    # Carry the new status label, or None for an output-only event:
    status: str | None = None

    # Carry the final response on success or the public error on failure:
    response: str | None = None
    error: PromptJobError | None = None
