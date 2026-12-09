"""Settings owned by the prompt execution queue."""

from dataclasses import dataclass  # Keep runtime limits immutable once configured.


@dataclass(frozen=True, slots=True, kw_only=True)
class PromptQueueOptions:
    """Set independent limits on admission, per-attempt output, and concurrency."""

    ###################
    # Instance Fields #
    ###################

    # Maximum number of runner chunks waiting to be processed per attempt:
    runner_output_capacity: int = 64

    # Maximum number of attempts that can occupy worker slots at once:
    max_concurrent_jobs: int = 1

    # Maximum UTF-8 byte length of a prompt admitted to the queue:
    max_prompt_bytes: int = 65_536

    ###############
    # Constructor #
    ###############

    def __post_init__(self) -> None:
        """Reject invalid limits even when the queue is constructed directly."""
        for name in ("runner_output_capacity", "max_concurrent_jobs", "max_prompt_bytes"):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise ValueError(f"{name} must be a positive integer.")
