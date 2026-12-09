"""Define the result of a paginated read."""

from dataclasses import dataclass  # Pair records with a continuation boundary.

from ..jobs.prompt_job_record import PromptJobRecord  # Identify normalized results.


@dataclass(frozen=True, slots=True)
class PromptStorePage:
    """An ordered page of jobs and the ID boundary for the next read."""

    ###################
    # Instance Fields #
    ###################

    # Hold matching jobs in descending ID order:
    items: tuple[PromptJobRecord, ...]

    # Supply the next exclusive ID boundary, or None when no further page exists:
    next_before_id: int | None
