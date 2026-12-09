"""Exercise queue ownership of the shared store through the server lifespan."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack

import pytest

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.server.config import ConfigurationError
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import JobError
from tests.support import ControlledRunner, local_client, make_server, submit, until_status, wait


class RecordingStore(MockStore):
    """Record the operations that must stay inside the store lifetime."""

    def __init__(self, *, start_gate: asyncio.Event | None = None) -> None:
        """Create a store with an optional pause before startup completes."""
        super().__init__()
        self.calls: list[str] = []
        self.start_entered = asyncio.Event()
        self.start_gate = start_gate

    async def start(self) -> None:
        """Record when the queue asks the store to become ready."""
        self.calls.append("start")
        self.start_entered.set()
        if self.start_gate is not None:
            await wait(self.start_gate)
        await super().start()

    async def create(self, prompt: str, *, agent: str) -> PromptJobRecord:
        """Record HTTP submission on the same instance that claims jobs."""
        self.calls.append("create")
        return await super().create(prompt, agent=agent)

    async def claim_next(self) -> PromptJobRecord | None:
        """Record a queue claim, including idle checks."""
        self.calls.append("claim")
        return await super().claim_next()

    async def finish(
        self, job_id: int, attempt: int, *, response: str | None = None, error: JobError | None = None,
    ) -> bool:
        """Record a successful terminal write."""
        saved = await super().finish(job_id, attempt, response=response, error=error)
        if saved:
            self.calls.append("finish")
        return saved

    async def close(self) -> None:
        """Record the close after the queue has settled."""
        self.calls.append("close")
        await super().close()


@pytest.mark.asyncio
async def test_startup_waits_for_the_store_before_publishing_jobs_or_claiming() -> None:
    """No HTTP job service or worker is ready before the store is ready."""
    allow_start = asyncio.Event()
    store = RecordingStore(start_gate=allow_start)
    app = make_server(ControlledRunner(), store_factory=lambda: store).build()
    assert store.calls == []
    async with AsyncExitStack() as stack:
        opening = asyncio.create_task(stack.enter_async_context(app.router.lifespan_context(app)))
        try:
            await wait(store.start_entered)
            assert not opening.done()
            assert not hasattr(app.state, "jobs")
            assert store.calls == ["start"]
        finally:
            allow_start.set()
            await asyncio.wait_for(opening, timeout=3)
    assert store.calls[0] == "start" and store.calls[-1] == "close"


@pytest.mark.asyncio
async def test_shutdown_settles_the_last_job_on_the_shared_store_before_close() -> None:
    """The HTTP submission and the interrupted attempt use one open store."""
    store = RecordingStore()
    runner = ControlledRunner()
    run = runner.script("active")
    async with local_client(make_server(runner, store_factory=lambda: store)) as client:
        accepted = await submit(client, "active")
        await wait(run.before)
        assert store.calls[0] == "start"
        assert "create" in store.calls and "claim" in store.calls
        assert "close" not in store.calls

    job = await store.get(accepted["id"])
    assert job is not None and job.error == JobError.interrupted()
    assert run.stopped.is_set()
    assert store.calls[-2:] == ["finish", "close"]


@pytest.mark.asyncio
async def test_pending_agent_validation_failure_closes_store_without_a_claim() -> None:
    """A failed startup leaves pending work untouched and releases the store."""
    store = RecordingStore()
    pending = await store.create("saved", agent="unbound")
    store.calls.clear()
    with pytest.raises(ConfigurationError, match="unbound"):
        async with local_client(make_server(ControlledRunner(), store_factory=lambda: store)):
            pytest.fail("The server started without the saved agent.")
    assert store.calls == ["start", "close"]
    assert await store.get(pending.id) == pending


@pytest.mark.asyncio
async def test_the_same_in_memory_store_can_be_reopened_and_retains_its_jobs() -> None:
    """A reused instance retains its history but starts and closes on each lifespan."""
    store = RecordingStore()
    server = make_server(ControlledRunner(), store_factory=lambda: store)
    async with local_client(server) as client:
        accepted = await submit(client, "remember")
        await until_status(client, accepted["id"], "DONE")
    async with local_client(server) as client:
        restored = await until_status(client, accepted["id"], "DONE")
    assert restored["response"] == "remember"
    assert store.calls.count("start") == store.calls.count("close") == 2
    job = await store.get(accepted["id"])
    assert job is not None and job.status_label == "DONE"
