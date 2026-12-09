"""Public failure records saved on prompt jobs."""

# Allow the named factories to return the class being declared.
from __future__ import annotations

from dataclasses import dataclass  # Keep failure records immutable.


@dataclass(frozen=True, slots=True)
class JobError:
    """A public failure record saved on a job, not an exception."""

    # Pair the client-facing error identifier with its safe description:
    code: str
    message: str

    ##################
    # Static Methods #
    ##################

    @staticmethod
    def interrupted() -> JobError:
        """Describe an attempt stopped by shutdown or found abandoned at startup."""
        return JobError("PROMPT_INTERRUPTED", "The job was interrupted.")

    @staticmethod
    def runner_failed() -> JobError:
        """Report an unsuccessful attempt without exposing private diagnostics."""
        return JobError("RUNNER_FAILED", "The runner failed.")

    @staticmethod
    def output_overflow() -> JobError:
        """Report a full output buffer with the existing runner failure code."""
        return JobError("RUNNER_FAILED", "The runner output buffer filled up.")

    @staticmethod
    def output_store_failed() -> JobError:
        """Report that a chunk could not be saved to the job's preview."""
        return JobError("STORE_FAILED", "The server could not save runner output.")

    @staticmethod
    def agent_not_registered() -> JobError:
        """Report that an attempt's stored agent has no registered handler."""
        return JobError("AGENT_NOT_REGISTERED", "The assigned agent is not registered.")
