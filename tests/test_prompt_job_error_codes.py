"""Acceptance tests for the shared prompt job error identifiers."""

import pytest

from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.store import JobFilters as PromptStoreFilters


def test_prompt_job_errors_use_one_type_and_positive_identifiers():
    """Use the same error type for a saved failure or a rejected operation."""
    from prompt_server.jobs.prompt_job_error import PromptJobError
    from prompt_server.storage.store import JobError, JobOperationError

    assert JobError is JobOperationError is PromptJobError
    assert PromptJobError.CODE == {
        "PROMPT_INTERRUPTED": 1, "RUNNER_FAILED": 2, "STORE_FAILED": 3,
        "AGENT_NOT_REGISTERED": 4, "INVALID_PROMPT": 5, "PROMPT_NOT_FOUND": 6,
        "CANCEL_NOT_ALLOWED": 7, "RETRY_NOT_ALLOWED": 8,
    }
    failure = PromptJobError.agent_not_registered()
    assert failure.code == 4 and failure.label == "AGENT_NOT_REGISTERED"
    with pytest.raises(PromptJobError) as rejection:
        raise PromptJobError(4, failure.message)
    assert rejection.value == failure
    assert PromptJobError.output_overflow().label == "RUNNER_FAILED"


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["memory", "sqlite"])
async def test_saved_errors_round_trip_and_remain_queryable_by_label(backend, tmp_path):
    """Persist the error without changing external labels or rejected job state."""
    from prompt_server.jobs.prompt_job_error import PromptJobError

    store = MockStore() if backend == "memory" else SQLitePromptStore(tmp_path / "errors.sqlite")
    await store.start()
    try:
        active = await store.create("read", agent="prompt")
        attempt = await store.claim_next()
        failure = PromptJobError.agent_not_registered()
        assert await store.finish(active.id, attempt.enqueue_sequence, error=failure)
        saved = await store.get(active.id)
        assert saved.error.code == 4 and saved.error == failure
        page = await store.list_jobs(filters=PromptStoreFilters(error_code="AGENT_NOT_REGISTERED"), limit=1)
        assert page.items == (saved,)

        with pytest.raises(PromptJobError) as rejection:
            await store.cancel_pending(active.id)
        assert rejection.value.code == 7 and rejection.value.label == "CANCEL_NOT_ALLOWED"
        assert await store.get(active.id) == saved
    finally:
        await store.close()
