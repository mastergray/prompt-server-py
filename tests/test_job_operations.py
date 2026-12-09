"""Milestone 4.6 acceptance for job-owned state operations and queue admission."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from importlib.util import find_spec
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from prompt_server import JobsDependency
from prompt_server.jobs.job_error import JobError
from prompt_server.jobs.prompt_job import JobStatus, PromptJob
from prompt_server.queue.prompt_queue import PromptQueue
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.store import JobFilters, JobOperationError, PromptStore
from tests.support import AUTH, ControlledRunner, make_server, success, until_status, wait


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
    first = await PromptJob.enqueue(store, "  café\n", agent="prompt")
    second = await PromptJob.enqueue(store, "later", agent="prompt")
    assert first.status is JobStatus.PENDING
    assert await PromptJob.get(store, first.id) == first
    assert await PromptJob.get(store, second.id + 10) is None

    page = await PromptJob.list_jobs(store, filters=JobFilters(), limit=1)
    assert page.items == (second,) and page.next_before_id == second.id
    active = await PromptJob.claim_next(store)
    assert active is not None and active.id == first.id and active.status is JobStatus.PROCESSING
    assert await active.append_output(store, "preview")
    assert active.response == "" and first.status is JobStatus.PENDING

    error = JobError.runner_failed()
    assert await active.finish(store, error=error)
    failed = await PromptJob.get(store, first.id)
    assert failed is not None and failed.status is JobStatus.ERROR
    assert failed.response == "preview" and failed.error == error
    retried = await failed.retry(store)
    assert retried.id == first.id and retried.enqueue_sequence > second.enqueue_sequence
    assert retried.status is JobStatus.PENDING and retried.response == ""
    next_job = await PromptJob.claim_next(store)
    assert next_job is not None and next_job.id == second.id
    fresh = await PromptJob.claim_next(store)
    assert fresh is not None and fresh.id == active.id

    assert not await active.append_output(store, "stale")
    assert not await active.finish(store, response="stale")
    assert await fresh.append_output(store, "new preview")
    assert await fresh.finish(store, response="new result")
    done = await PromptJob.get(store, first.id)
    assert done is not None and done.status is JobStatus.DONE and done.response == "new result"
    assert await PromptJob.claim_next(store) is None


@pytest.mark.asyncio
async def test_job_cancel_and_claim_use_atomic_store_transition(store: PromptStore) -> None:
    """A pending snapshot cannot cancel a job if the agent wins the claim."""
    pending = await PromptJob.enqueue(store, "race", agent="prompt")
    claim, cancel = await asyncio.gather(
        PromptJob.claim_next(store), pending.cancel(store), return_exceptions=True,
    )
    saved = await PromptJob.get(store, pending.id)
    assert saved is not None
    if claim is None:
        assert cancel == saved and saved.status is JobStatus.CANCELLED
    else:
        assert claim == saved and saved.status is JobStatus.PROCESSING
        assert isinstance(cancel, JobOperationError) and cancel.code == "CANCEL_NOT_ALLOWED"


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
        return {"id": job.id, "status": job.status.value}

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
        async def create(self, prompt: str, *, agent: str) -> PromptJob:
            job = await super().create(prompt, agent=agent)
            if operation == "submit":
                await hold_after_commit(job)
            return job

        async def retry_failed(self, job_id: int) -> PromptJob:
            job = await super().retry_failed(job_id)
            await hold_after_commit(job)
            return job

        async def claim_next(self) -> PromptJob | None:
            job = await super().claim_next()
            if job is None:
                idle.set()
            return job

    async def hold_after_commit(job: PromptJob) -> None:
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
            assert saved is not None and saved.status is JobStatus.PENDING
        finally:
            request.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await request
        assert (await until_status(client, job_id, "DONE"))["response"] == "wake me"
