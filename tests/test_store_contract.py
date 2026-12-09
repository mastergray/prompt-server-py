"""Run this suite against each PromptStore backend as it is added."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import (
    JobError, JobOperationError, PromptStore, PromptStoreFilters,
)

pytestmark = pytest.mark.asyncio
FAILURE = JobError("RUNNER_FAILED", "The runner failed.")


@pytest_asyncio.fixture(params=["memory", "sqlite"])
async def store(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[PromptStore]:
    if request.param == "memory":
        yield MockStore()
    else:
        async with SQLitePromptStore(tmp_path / "contract.db") as store:
            yield store


async def enqueue(store: PromptStore, prompt: str = "work", agent: str = "prompt") -> PromptJobRecord:
    return await store.create(prompt, agent=agent)


async def claim(store: PromptStore) -> PromptJobRecord:
    job = await store.claim_next()
    assert job is not None
    return job


async def fail_job(store: PromptStore, *, preview: str = "partial") -> PromptJobRecord:
    job = await claim(store)
    assert await store.append_response(job.id, job.enqueue_sequence, preview)
    assert await store.finish(job.id, job.enqueue_sequence, error=FAILURE)
    failed = await store.get(job.id)
    assert failed is not None
    return failed


async def compete(*operations: Callable[[], Awaitable[object]]) -> list[object]:
    ready = asyncio.Event()

    async def enter(operation: Callable[[], Awaitable[object]]) -> object:
        await ready.wait()
        return await operation()

    tasks = [asyncio.create_task(enter(operation)) for operation in operations]
    ready.set()
    return await asyncio.gather(*tasks, return_exceptions=True)


async def test_creation_preserves_exact_text_and_produces_distinct_jobs(store: PromptStore) -> None:
    first = await enqueue(store, "  café 🐍\n", "other")
    second = await enqueue(store, first.prompt)
    assert first.id < second.id
    assert first.prompt == "  café 🐍\n"
    assert first.agent == "other"
    assert first.status_label == "PENDING"
    assert first.response == ""
    assert first.error is first.started_at is first.finished_at is None
    assert first.created_at.utcoffset() == timedelta(0)
    assert await store.get(first.id) == first
    assert await store.get(second.id + 100) is None


async def test_fifo_claims_each_job_once_even_when_claims_compete(store: PromptStore) -> None:
    jobs = [await enqueue(store, str(number)) for number in range(3)]
    assert (await claim(store)).id == jobs[0].id
    left, right = await compete(store.claim_next, store.claim_next)
    assert isinstance(left, PromptJobRecord) and isinstance(right, PromptJobRecord)
    assert {left.id, right.id} == {jobs[1].id, jobs[2].id}
    assert left.status_label == right.status_label == "PROCESSING"
    assert left.started_at is not None and left.finished_at is None
    assert await store.claim_next() is None


async def test_claim_and_cancel_cannot_both_win(store: PromptStore) -> None:
    job = await enqueue(store)
    claimed, cancelled = await compete(store.claim_next, lambda: store.cancel_pending(job.id))
    saved = await store.get(job.id)
    assert saved is not None
    if claimed is None:
        assert cancelled == saved
        assert saved.status_label == "CANCELLED" and saved.finished_at is not None
    else:
        assert claimed == saved and saved.status_label == "PROCESSING"
        assert isinstance(cancelled, JobOperationError) and cancelled.label == "CANCEL_NOT_ALLOWED"


async def test_final_response_replaces_preview_and_terminal_state_is_guarded(store: PromptStore) -> None:
    await enqueue(store)
    job = await claim(store)
    assert await store.append_response(job.id, job.enqueue_sequence, "one")
    assert await store.append_response(job.id, job.enqueue_sequence, " two")
    preview = await store.get(job.id)
    assert preview is not None and preview.response == "one two"
    assert await store.finish(job.id, job.enqueue_sequence, response="authoritative")
    finished = await store.get(job.id)
    assert finished is not None and finished.status_label == "DONE"
    assert finished.response == "authoritative" and finished.error is None
    assert finished.finished_at is not None and finished.finished_at >= job.created_at
    assert not await store.append_response(job.id, job.enqueue_sequence, "late")
    assert not await store.finish(job.id, job.enqueue_sequence, response="late")
    assert await store.get(job.id) == finished


async def test_retry_moves_work_to_tail_keeps_id_and_rejects_late_writes(store: PromptStore) -> None:
    first = await enqueue(store, "one", "other")
    second = await enqueue(store, "two")
    failed = await fail_job(store)
    assert failed.status_label == "ERROR" and failed.error == FAILURE
    assert failed.response == "partial" and failed.finished_at is not None
    retried = await store.retry_failed(first.id)
    assert (retried.id, retried.prompt, retried.agent, retried.created_at) == (
        first.id, first.prompt, first.agent, first.created_at,
    )
    assert retried.status_label == "PENDING" and retried.response == ""
    assert retried.started_at is retried.finished_at is retried.error is None
    assert (await claim(store)).id == second.id
    active = await claim(store)
    assert active.id == first.id and active.enqueue_sequence > second.enqueue_sequence
    assert not await store.append_response(active.id, failed.enqueue_sequence, "stale")
    assert not await store.finish(active.id, failed.enqueue_sequence, response="stale")
    assert await store.get(active.id) == active


async def test_simultaneous_retries_requeue_only_once(store: PromptStore) -> None:
    await enqueue(store)
    failed = await fail_job(store)
    results = await compete(*(lambda: store.retry_failed(failed.id) for _ in range(2)))
    assert sum(isinstance(result, PromptJobRecord) for result in results) == 1
    errors = [result for result in results if isinstance(result, JobOperationError)]
    assert len(errors) == 1 and errors[0].label == "RETRY_NOT_ALLOWED"
    assert (await claim(store)).id == failed.id
    assert await store.claim_next() is None


async def test_missing_ids_and_disallowed_transitions_do_not_mutate_jobs(store: PromptStore) -> None:
    pending = await enqueue(store)
    for operation in (store.cancel_pending, store.retry_failed):
        with pytest.raises(JobOperationError) as missing:
            await operation(pending.id + 1)
        assert missing.value.label == "PROMPT_NOT_FOUND"
    with pytest.raises(JobOperationError) as retry:
        await store.retry_failed(pending.id)
    assert retry.value.label == "RETRY_NOT_ALLOWED"
    assert await store.get(pending.id) == pending
    cancelled = await store.cancel_pending(pending.id)
    assert cancelled.status_label == "CANCELLED" and cancelled.finished_at is not None
    with pytest.raises(JobOperationError) as cancel:
        await store.cancel_pending(pending.id)
    assert cancel.value.label == "CANCEL_NOT_ALLOWED"
    assert await store.get(pending.id) == cancelled


async def test_retry_can_be_cancelled_before_it_is_claimed(store: PromptStore) -> None:
    await enqueue(store)
    failed = await fail_job(store)
    await store.retry_failed(failed.id)
    assert (await store.cancel_pending(failed.id)).status_label == "CANCELLED"
    assert await store.claim_next() is None


async def test_filtered_pagination_uses_id_order_and_original_creation_time(store: PromptStore) -> None:
    old = await enqueue(store, "old")
    await fail_job(store)
    cancelled = await enqueue(store, "cancelled")
    await store.cancel_pending(cancelled.id)
    new = await enqueue(store, "new")
    await fail_job(store)
    await store.retry_failed(old.id)
    page = await store.list_jobs(filters=PromptStoreFilters(), limit=2)
    assert [job.id for job in page.items] == [new.id, cancelled.id]
    assert page.next_before_id == cancelled.id
    ending = await store.list_jobs(filters=PromptStoreFilters(), limit=2, before_id=page.next_before_id)
    assert [job.id for job in ending.items] == [old.id]
    assert ending.next_before_id is None
    filters = PromptStoreFilters(
        statuses=frozenset({"ERROR", "CANCELLED"}),
        error_code=FAILURE.label,
        created_from=new.created_at,
        created_before=new.created_at + timedelta(seconds=1),
    )
    match = await store.list_jobs(filters=filters, limit=10)
    assert [job.id for job in match.items] == [new.id]
    exclusive = await store.list_jobs(
        filters=PromptStoreFilters(created_before=old.created_at), limit=10
    )
    assert exclusive.items == ()
