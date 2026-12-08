"""Messages carried by the Prompt Queue worker."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CheckForJobs:
    """Ask the queue worker to claim the next stored job, without naming a job."""
