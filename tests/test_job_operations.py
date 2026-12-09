"""Milestone 4.6 acceptance for job-owned state operations and queue admission."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import is_dataclass
from importlib.util import find_spec
from pathlib import Path
from typing import TYPE_CHECKING

import httpx
import pytest
import pytest_asyncio

from prompt_server import JobsDependency
from prompt_server.jobs.job_error import JobError
from prompt_server.jobs.prompt_job import PromptJob
from prompt_server.queue.prompt_queue import PromptQueue
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.store import JobFilters, JobOperationError, PromptStore
from tests.support import AUTH, ControlledRunner, make_server, success, until_status, wait


if TYPE_CHECKING:
    from prompt_server.storage.store import PromptStoreRecord


def test_prompt_job_owns_integer_status_codes() -> None:
    """Keep one code per label and map errors to the negative code."""
    assert PromptJob.STATUS["ERROR"] == -1
    assert set(PromptJob.STATUS) == {"PENDING", "PROCESSING", "DONE", "ERROR", "CANCELLED"}
    assert all(type(code) is int for code in PromptJob.STATUS.values())
    assert len(set(PromptJob.STATUS.values())) == len(PromptJob.STATUS)
    for label, code in PromptJob.STATUS.items():
        assert PromptJob.label_for_status(code) == label


def test_prompt_job_is_a_regular_class() -> None:
    """Only the constructor declares the job's instance fields."""
    assert not is_dataclass(PromptJob)


@pytest.mark.asyncio
async def test_backends_return_records_and_prompt_job_maps_them(store: PromptStore) -> None:
    """Keep label-based persistence separate from the jobs the queue receives."""
    from prompt_server.storage.store import PromptStoreFilters, PromptStorePage, PromptStoreRecord

    first = await store.create("original", agent="prompt")
    second = await store.create("second", agent="custom")
    assert type(first) is PromptStoreRecord and first.status == "PENDING"
    assert type(second) is PromptStoreRecord
    claimed = await store.claim_next()
    assert type(claimed) is PromptStoreRecord and claimed.id == first.id
    assert claimed.status == "PROCESSING"
    error = JobError.runner_failed()
    assert await store.append_response(first.id, claimed.enqueue_sequence, "preview")
    assert await store.finish(first.id, claimed.enqueue_sequence, error=error)

    failed = await store.get(first.id)
    assert type(failed) is PromptStoreRecord and failed.status == "ERROR"
    assert isinstance(PromptJob.__dict__["from_record"], staticmethod)
    job = PromptJob.from_record(failed)
    assert type(job) is PromptJob and job.status == -1
    assert (job.id, job.prompt, job.agent, job.response, job.error) == (first.id, "original", "prompt", "preview", error)
    assert (job.created_at, job.started_at, job.finished_at, job.enqueue_sequence) == (
        failed.created_at, failed.started_at, failed.finished_at, failed.enqueue_sequence,
    )

    record_page = await store.list_jobs(
        filters=PromptStoreFilters(statuses=frozenset({"PENDING", "ERROR"})), limit=1,
    )
    job_page = await PromptJob.list_jobs(
        store, filters=JobFilters(statuses=frozenset({PromptJob.STATUS["PENDING"], -1})), limit=1,
    )
    assert type(record_page) is PromptStorePage and type(record_page.items[0]) is PromptStoreRecord
    assert record_page.next_before_id == job_page.next_before_id == second.id
    assert job_page.items == (PromptJob.from_record(record_page.items[0]),)
    failed_page = await PromptJob.list_jobs(store, filters=JobFilters(statuses=frozenset({-1})), limit=10)
    assert failed_page.items == (job,)

    retried = await store.retry_failed(first.id)
    assert type(retried) is PromptStoreRecord and retried.status == "PENDING"
    cancelled = await store.cancel_pending(second.id)
    assert type(cancelled) is PromptStoreRecord and cancelled.status == "CANCELLED"


@pytest_asyncio.fixture(params=[MockStore, SQLitePromptStore], ids=["memory", "sqlite"])
async def store(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[PromptStore]:
    """Exercise job operations against the same backend contracts."""
    backend = MockStore() if request.param is MockStore else SQLitePromptStore(tmp_path / "job-operations.sqlite")
    await backend.start()
    try:
        yield backend
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_job_operations_preserve_snapshots_and_reject_stale_attempts(store: PromptStore) -> None:
    """Keep the ID across retry but fence output and completion by attempt sequence."""
    first = await PromptJob.create(store, "  café\n", agent="prompt")
    second = await PromptJob.create(store, "later", agent="prompt")
    assert first.status == PromptJob.STATUS["PENDING"]
    assert await PromptJob.get(store, first.id) == first
    assert await PromptJob.get(store, second.id + 10) is None

    page = await PromptJob.list_jobs(store, filters=JobFilters(), limit=1)
    assert page.items == (second,) and page.next_before_id == second.id
    active = await PromptJob.claim_next(store)
    assert active is not None and active.id == first.id and active.status == PromptJob.STATUS["PROCESSING"]
    assert await active.append_output(store, "preview")
    assert active.response == "" and first.status == PromptJob.STATUS["PENDING"]

    error = JobError.runner_failed()
    assert await active.finish(store, error=error)
    failed = await PromptJob.get(store, first.id)
    assert failed is not None and failed.status == PromptJob.STATUS["ERROR"]
    assert failed.response == "preview" and failed.error == error
    retried = await failed.retry(store)
    assert retried.id == first.id and retried.enqueue_sequence > second.enqueue_sequence
    assert retried.status == PromptJob.STATUS["PENDING"] and retried.response == ""
    next_job = await PromptJob.claim_next(store)
    assert next_job is not None and next_job.id == second.id
    fresh = await PromptJob.claim_next(store)
    assert fresh is not None and fresh.id == active.id

    assert not await active.append_output(store, "stale")
    assert not await active.finish(store, response="stale")
    assert await fresh.append_output(store, "new preview")
    assert await fresh.finish(store, response="new result")
    done = await PromptJob.get(store, first.id)
    assert done is not None and done.status == PromptJob.STATUS["DONE"] and done.response == "new result"
    assert await PromptJob.claim_next(store) is None


@pytest.mark.asyncio
async def test_job_cancel_and_claim_use_atomic_store_transition(store: PromptStore) -> None:
    """A pending snapshot cannot cancel a job if the agent wins the claim."""
    pending = await PromptJob.create(store, "race", agent="prompt")
    claim, cancel = await asyncio.gather(
        PromptJob.claim_next(store), pending.cancel(store), return_exceptions=True,
    )
    saved = await PromptJob.get(store, pending.id)
    assert saved is not None
    if claim is None:
        assert cancel == saved and saved.status == PromptJob.STATUS["CANCELLED"]
    else:
        assert claim == saved and saved.status == PromptJob.STATUS["PROCESSING"]
        assert isinstance(cancel, JobOperationError) and cancel.label == "CANCEL_NOT_ALLOWED"


@pytest.mark.asyncio
async def test_editing_a_returned_job_does_not_change_the_store(store: PromptStore) -> None:
    """A mutable job is a local copy, including return values from transitions."""
    async def check_detached(job: PromptJob) -> None:
        expected = (job.status, job.prompt, job.response)
        job.status = 999
        job.prompt = "local edit"
        job.response = "not saved"
        saved = await PromptJob.get(store, job.id)
        assert saved is not None
        assert (saved.status, saved.prompt, saved.response) == expected

    created = await PromptJob.create(store, "original", agent="prompt")
    await check_detached(created)
    read = await PromptJob.get(store, created.id)
    assert read is not None
    await check_detached(read)
    page = await PromptJob.list_jobs(store, filters=JobFilters(), limit=1)
    await check_detached(page.items[0])

    claimed = await PromptJob.claim_next(store)
    assert claimed is not None
    await check_detached(claimed)
    assert await claimed.finish(store, error=JobError.runner_failed())
    failed = await PromptJob.get(store, claimed.id)
    assert failed is not None
    retried = await failed.retry(store)
    await check_detached(retried)
    await check_detached(await retried.cancel(store))


def test_queue_replaces_the_standalone_job_service() -> None:
    """The queue and the job own operations without a separate Jobs implementation."""
    assert find_spec("prompt_server.jobs.service") is None
    assert all(callable(getattr(PromptQueue, name)) for name in ("submit", "read", "list_jobs", "cancel", "retry"))


@pytest.mark.asyncio
async def test_custom_routes_keep_all_job_dependency_operations() -> None:
    """Exercise the public dependency on a route that manages multiple jobs."""
    runner = ControlledRunner()
    held = runner.script("hold")
    store = MockStore()
    failed = await store.create("retry me", agent="prompt")
    claimed = await store.claim_next()
    assert claimed is not None
    assert await store.finish(claimed.id, claimed.enqueue_sequence, error=JobError.runner_failed())

    async def extension(action: str, jobs: JobsDependency, job_id: int = 0) -> dict:
        if action == "list":
            page = await jobs.list_jobs(filters=JobFilters(), limit=10, before_id=None)
            return {"ids": [job.id for job in page.items]}
        if action == "submit":
            job = await jobs.submit(agent="prompt", prompt="queued")
        elif action == "read":
            job = await jobs.read(job_id)
        elif action == "cancel":
            job = await jobs.cancel(job_id)
        else:
            assert action == "retry"
            job = await jobs.retry(job_id)
        assert type(job) is PromptJob
        return {"id": job.id, "status": job.status_label}

    app = make_server(runner, store_factory=lambda: store).POST("/extension/{action}", extension).build()
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers=AUTH,
    ) as client:
        success(await client.post("/prompt", json={"prompt": "hold"}), 202)
        await wait(held.before)
        pending = (await client.post("/extension/submit")).json()
        assert pending["status"] == "PENDING"
        pending_id = pending["id"]
        assert (await client.post("/extension/read", params={"job_id": pending_id})).json() == pending
        assert pending_id in (await client.post("/extension/list")).json()["ids"]
        cancelled = (await client.post("/extension/cancel", params={"job_id": pending_id})).json()
        assert cancelled == {"id": pending_id, "status": "CANCELLED"}
        retried = (await client.post("/extension/retry", params={"job_id": failed.id})).json()
        assert retried == {"id": failed.id, "status": "PENDING"}
        held.release()
        assert (await until_status(client, failed.id, "DONE"))["response"] == "retry me"


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["submit", "retry"])
async def test_http_cancellation_between_committed_write_and_wake(operation: str) -> None:
    """A cancelled HTTP task cannot strand a newly pending job in an idle queue."""
    committed, release, idle = asyncio.Event(), asyncio.Event(), asyncio.Event()
    job_id: int | None = None
    retry_id: int | None = None

    class GatedStore(MockStore):
        async def create(self, prompt: str, *, agent: str) -> PromptStoreRecord:
            job = await super().create(prompt, agent=agent)
            if operation == "submit":
                await hold_after_commit(job)
            return job

        async def retry_failed(self, job_id: int) -> PromptStoreRecord:
            job = await super().retry_failed(job_id)
            await hold_after_commit(job)
            return job

        async def claim_next(self) -> PromptStoreRecord | None:
            job = await super().claim_next()
            if job is None:
                idle.set()
            return job

    async def hold_after_commit(job: PromptStoreRecord) -> None:
        nonlocal job_id
        job_id = job.id
        committed.set()
        await wait(release)

    store, runner = GatedStore(), ControlledRunner()
    if operation == "retry":
        await store.create("wake me", agent="prompt")
        active = await store.claim_next()
        assert active is not None
        retry_id = active.id
        assert await store.finish(active.id, active.enqueue_sequence, error=JobError.runner_failed())
    app = make_server(runner, store_factory=lambda: store).build()
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers=AUTH,
    ) as client:
        await wait(idle)
        if retry_id is not None:
            request = asyncio.create_task(client.post(f"/prompt/{retry_id}/retry"))
        else:
            request = asyncio.create_task(client.post("/prompt", json={"prompt": "wake me"}))
        try:
            await wait(committed)
            assert job_id is not None and runner.calls == []
            saved = await store.get(job_id)
            assert saved is not None and saved.status == "PENDING"
        finally:
            request.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await request
        assert (await until_status(client, job_id, "DONE"))["response"] == "wake me"
