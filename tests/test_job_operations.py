"""Milestone 4.6 acceptance for job-owned state operations and queue admission."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import is_dataclass
from importlib.util import find_spec
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from prompt_server import JobsDependency
from prompt_server.jobs.job_error import JobError
from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.jobs.prompt_job_manager import PromptJobManager
from prompt_server.queue.prompt_queue import PromptQueue
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.store import JobOperationError, PromptStoreFilters, PromptStorePage
from tests.support import AUTH, ControlledRunner, make_server, success, until_status, wait


def test_prompt_job_owns_integer_status_codes() -> None:
    """Keep one code per label and map errors to the negative code."""
    assert PromptJobRecord.STATUS["ERROR"] == -1
    assert set(PromptJobRecord.STATUS) == {"PENDING", "PROCESSING", "DONE", "ERROR", "CANCELLED"}
    assert all(type(code) is int for code in PromptJobRecord.STATUS.values())
    assert len(set(PromptJobRecord.STATUS.values())) == len(PromptJobRecord.STATUS)
    for label, code in PromptJobRecord.STATUS.items():
        assert PromptJobRecord.label_for_status(code) == label


def test_job_types_have_canonical_names_and_keep_legacy_imports() -> None:
    """Keep legacy imports as aliases without introducing another data shape."""
    from prompt_server.jobs.prompt_job_error import PromptJobError
    from prompt_server.storage.store import JobError as LegacyJobError, JobFilters, JobPage

    assert is_dataclass(PromptJobRecord)
    assert JobError is LegacyJobError is PromptJobError
    assert JobFilters is PromptStoreFilters
    assert JobPage is PromptStorePage
    assert JobOperationError is PromptJobError
    assert type(PromptJobError.runner_failed()) is PromptJobError


@pytest_asyncio.fixture(params=[MockStore, SQLitePromptStore], ids=["memory", "sqlite"])
async def manager(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[PromptJobManager]:
    """Exercise job operations against the same backend contracts."""
    backend = MockStore() if request.param is MockStore else SQLitePromptStore(tmp_path / "job-operations.sqlite")
    manager = PromptJobManager(backend)
    await manager.start()
    try:
        yield manager
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_job_operations_preserve_snapshots_and_reject_stale_attempts(manager: PromptJobManager) -> None:
    """Keep the ID across retry but fence output and completion by attempt sequence."""
    first = await manager.create("  café\n", agent="prompt")
    second = await manager.create("later", agent="prompt")
    assert first.status == PromptJobRecord.STATUS["PENDING"]
    assert await manager.get(first.id) == first
    assert await manager.get(second.id + 10) is None

    page = await manager.list_jobs(filters=PromptStoreFilters(), limit=1)
    assert page.items == (second,) and page.next_before_id == second.id
    active = await manager.claim_next()
    assert active is not None and active.id == first.id and active.status == PromptJobRecord.STATUS["PROCESSING"]
    assert await manager.append_output(active, "preview")
    assert active.response == "" and first.status == PromptJobRecord.STATUS["PENDING"]

    error = JobError.runner_failed()
    assert await manager.finish(active, error=error)
    failed = await manager.get(first.id)
    assert failed is not None and failed.status == PromptJobRecord.STATUS["ERROR"]
    assert failed.response == "preview" and failed.error == error
    retried = await manager.retry(failed.id)
    assert retried.id == first.id and retried.enqueue_sequence > second.enqueue_sequence
    assert retried.status == PromptJobRecord.STATUS["PENDING"] and retried.response == ""
    next_job = await manager.claim_next()
    assert next_job is not None and next_job.id == second.id
    fresh = await manager.claim_next()
    assert fresh is not None and fresh.id == active.id

    assert not await manager.append_output(active, "stale")
    assert not await manager.finish(active, response="stale")
    assert await manager.append_output(fresh, "new preview")
    assert await manager.finish(fresh, response="new result")
    done = await manager.get(first.id)
    assert done is not None and done.status == PromptJobRecord.STATUS["DONE"] and done.response == "new result"
    assert await manager.claim_next() is None


@pytest.mark.asyncio
async def test_job_cancel_and_claim_use_atomic_store_transition(manager: PromptJobManager) -> None:
    """A pending snapshot cannot cancel a job if the agent wins the claim."""
    pending = await manager.create("race", agent="prompt")
    claim, cancel = await asyncio.gather(
        manager.claim_next(), manager.cancel(pending.id), return_exceptions=True,
    )
    saved = await manager.get(pending.id)
    assert saved is not None
    if claim is None:
        assert cancel == saved and saved.status == PromptJobRecord.STATUS["CANCELLED"]
    else:
        assert claim == saved and saved.status == PromptJobRecord.STATUS["PROCESSING"]
        assert isinstance(cancel, JobOperationError) and cancel.label == "CANCEL_NOT_ALLOWED"


@pytest.mark.asyncio
async def test_editing_a_returned_job_does_not_change_the_store(manager: PromptJobManager) -> None:
    """A mutable job is a local copy, including return values from transitions."""
    async def check_detached(job: PromptJobRecord) -> None:
        expected = (job.status, job.prompt, job.response)
        job.status = 999
        job.prompt = "local edit"
        job.response = "not saved"
        saved = await manager.get(job.id)
        assert saved is not None
        assert (saved.status, saved.prompt, saved.response) == expected

    created = await manager.create("original", agent="prompt")
    await check_detached(created)
    read = await manager.get(created.id)
    assert read is not None
    await check_detached(read)
    page = await manager.list_jobs(filters=PromptStoreFilters(), limit=1)
    await check_detached(page.items[0])

    claimed = await manager.claim_next()
    assert claimed is not None
    await check_detached(claimed)
    assert await manager.finish(claimed, error=JobError.runner_failed())
    failed = await manager.get(claimed.id)
    assert failed is not None
    retried = await manager.retry(failed.id)
    await check_detached(retried)
    await check_detached(await manager.cancel(retried.id))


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
            page = await jobs.list_jobs(filters=PromptStoreFilters(), limit=10, before_id=None)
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
        assert type(job) is PromptJobRecord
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
        async def create(self, prompt: str, *, agent: str) -> PromptJobRecord:
            job = await super().create(prompt, agent=agent)
            if operation == "submit":
                await hold_after_commit(job)
            return job

        async def retry_failed(self, job_id: int) -> PromptJobRecord:
            job = await super().retry_failed(job_id)
            await hold_after_commit(job)
            return job

        async def claim_next(self) -> PromptJobRecord | None:
            job = await super().claim_next()
            if job is None:
                idle.set()
            return job

    async def hold_after_commit(job: PromptJobRecord) -> None:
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
            assert saved is not None and saved.status_label == "PENDING"
        finally:
            request.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await request
        assert (await until_status(client, job_id, "DONE"))["response"] == "wake me"
