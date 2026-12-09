"""Define errors that can be saved on a job or raised to reject an operation."""

from __future__ import annotations  # Let the factories annotate their own return type.

from typing import ClassVar  # Keep the public code map on the class.


class PromptJobError(ValueError):
    """Carry one stable error identifier and a client-safe message."""

    ################
    # Class Fields #
    ################

    # Keep these integer identifiers independent of job and HTTP statuses:
    CODE: ClassVar[dict[str, int]] = {
        "PROMPT_INTERRUPTED": 1,
        "RUNNER_FAILED": 2,
        "STORE_FAILED": 3,
        "AGENT_NOT_REGISTERED": 4,
        "INVALID_PROMPT": 5,
        "PROMPT_NOT_FOUND": 6,
        "CANCEL_NOT_ALLOWED": 7,
        "RETRY_NOT_ALLOWED": 8,
    }

    ###############
    # Constructor #
    ###############

    def __init__(self, code: int | str, message: str) -> None:
        """Resolve a stored label or an integer identifier to a known error."""
        label = code if isinstance(code, str) else next(
            (name for name, value in self.CODE.items() if type(code) is int and value == code), None,
        )
        if label not in self.CODE:
            raise ValueError(f"Unknown prompt job error code: {code!r}")
        super().__init__(message)

        # Keep the normalized identifier, wire label, and safe message together:
        self._code = self.CODE[label]
        self._label = label
        self._message = message

    ##############
    # Properties #
    ##############

    @property
    def code(self) -> int:
        """Return the normalized positive Python identifier."""
        return self._code

    @property
    def label(self) -> str:
        """Return the stable label used by persistence and transport."""
        return self._label

    @property
    def message(self) -> str:
        """Return the public explanation without private diagnostics."""
        return self._message

    ###########################
    # Public Instance Methods #
    ###########################

    def __eq__(self, other: object) -> bool:
        """Compare saved error values independently of exception tracebacks."""
        if not isinstance(other, PromptJobError):
            return NotImplemented
        return (self.code, self.message) == (other.code, other.message)

    ##################
    # Static Methods #
    ##################

    @staticmethod
    def interrupted() -> PromptJobError:
        """Describe an attempt stopped by shutdown or abandoned at startup."""
        return PromptJobError(PromptJobError.CODE["PROMPT_INTERRUPTED"], "The job was interrupted.")

    @staticmethod
    def runner_failed() -> PromptJobError:
        """Describe an unsuccessful attempt without exposing private diagnostics."""
        return PromptJobError(PromptJobError.CODE["RUNNER_FAILED"], "The runner failed.")

    @staticmethod
    def output_overflow() -> PromptJobError:
        """Report a full output buffer with the existing runner failure label."""
        return PromptJobError(PromptJobError.CODE["RUNNER_FAILED"], "The runner output buffer filled up.")

    @staticmethod
    def output_store_failed() -> PromptJobError:
        """Report that a chunk could not be saved to the job's preview."""
        return PromptJobError(PromptJobError.CODE["STORE_FAILED"], "The server could not save runner output.")

    @staticmethod
    def agent_not_registered() -> PromptJobError:
        """Report that the assigned agent has no registered handler."""
        return PromptJobError(PromptJobError.CODE["AGENT_NOT_REGISTERED"], "The assigned agent is not registered.")

    @staticmethod
    def invalid_prompt(message: str) -> PromptJobError:
        """Explain why a prompt could not be admitted."""
        return PromptJobError(PromptJobError.CODE["INVALID_PROMPT"], message)

    @staticmethod
    def prompt_not_found() -> PromptJobError:
        """Report that the requested job does not exist."""
        return PromptJobError(PromptJobError.CODE["PROMPT_NOT_FOUND"], "No job has that ID.")

    @staticmethod
    def cancel_not_allowed() -> PromptJobError:
        """Reject cancellation after a job is no longer pending."""
        return PromptJobError(PromptJobError.CODE["CANCEL_NOT_ALLOWED"], "Only pending jobs can be cancelled.")

    @staticmethod
    def retry_not_allowed() -> PromptJobError:
        """Reject a retry unless the job failed."""
        return PromptJobError(PromptJobError.CODE["RETRY_NOT_ALLOWED"], "Only failed jobs can be retried.")
