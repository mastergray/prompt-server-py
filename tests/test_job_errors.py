"""Keep standard saved job errors stable across their named factories."""

import pytest

from prompt_server.storage.store import JobError


@pytest.mark.parametrize(
    ("factory", "code", "message"),
    [
        ("interrupted", "PROMPT_INTERRUPTED", "The job was interrupted."),
        ("runner_failed", "RUNNER_FAILED", "The runner failed."),
        ("output_overflow", "RUNNER_FAILED", "The runner output buffer filled up."),
        ("output_store_failed", "STORE_FAILED", "The server could not save runner output."),
        ("agent_not_registered", "AGENT_NOT_REGISTERED", "The assigned agent is not registered."),
    ],
    ids=["interrupted", "runner-failed", "output-overflow", "output-store-failed", "agent-not-registered"],
)
def test_standard_job_error_factory_preserves_the_saved_record(factory: str, code: str, message: str) -> None:
    """Create a job error value without changing the public code or message."""
    assert getattr(JobError, factory)() == JobError(code, message)
