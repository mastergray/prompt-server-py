"""Verify the RC.2 execution handoff at crash and shutdown boundaries."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from pathlib import Path
import subprocess
import sys

import pytest
from agent_proc import AgentProc

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.server.config import ServerSettings
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import PromptStoreFilters
from tests.rc2_crash_case import AFTER_COMMIT_EXIT, INTERRUPTED, OLDEST, UNSIGNALED
from tests.support import (
    TOKEN_ENV, ControlledRunner, job_detail, local_client, make_server, submit, success, until_status, wait,
)

pytestmark = pytest.mark.asyncio


@pytest.fixture
def crashed_database(tmp_path: Path) -> Path:
    """Create durable state via a process that never runs its shutdown hooks."""
    path = tmp_path / "jobs.db"
    child = subprocess.run(
        [sys.executable, "-m", "tests.rc2_crash_case", str(path)],
        cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=15, check=False,
    )
    assert child.returncode == AFTER_COMMIT_EXIT, child.stdout + child.stderr
    return path


async def test_startup_recovers_a_job_committed_without_a_wake(crashed_database: Path) -> None:
    """A restart finds unsignaled work in FIFO order without rerunning interrupted work."""
    async with SQLitePromptStore(crashed_database) as store:
        jobs = (await store.list_jobs(filters=PromptStoreFilters(), limit=10)).items
        by_prompt = {job.prompt: job for job in jobs}
        interrupted, oldest, unsignaled = (by_prompt[prompt] for prompt in (INTERRUPTED, OLDEST, UNSIGNALED))
        assert len(jobs) == 3
        assert interrupted.status_label == "PROCESSING"
        assert oldest.status_label == unsignaled.status_label == "PENDING"
        assert oldest.enqueue_sequence < unsignaled.enqueue_sequence

    runner = ControlledRunner()
    first = runner.script(OLDEST)
    settings = ServerSettings(bearer_token_env=TOKEN_ENV, store_backend="sqlite", store_path=crashed_database)
    async with local_client(make_server(runner, settings=settings)) as client:
        await wait(first.before)
        failed = await job_detail(client, interrupted.id)
        assert failed["status"] == "ERROR" and failed["error"]["code"] == "PROMPT_INTERRUPTED"
        assert (await job_detail(client, unsignaled.id))["status"] == "PENDING"
        first.release()
        assert (await until_status(client, unsignaled.id, "DONE"))["response"] == UNSIGNALED
        assert runner.calls == [OLDEST, UNSIGNALED]
        assert await job_detail(client, interrupted.id) == failed

        retried = success(await client.post(f"/prompt/{interrupted.id}/retry"), 202)
        assert retried["id"] == interrupted.id
        await until_status(client, interrupted.id, "DONE")
    assert runner.calls == [OLDEST, UNSIGNALED, INTERRUPTED]


@pytest.mark.parametrize("graceful", [True, False], ids=["drain", "grace-expiry"])
async def test_shutdown_halts_agent_proc_before_releasing_an_occupied_slot(
    graceful: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A real queued wake must not claim work after an external lifecycle halt."""
    halted = asyncio.Event()
    halt = AgentProc.halt
    pending_at_halt: list[int] = []
    claimed: list[int] = []
    release_cleanup = asyncio.Event()

    async def observe_halt(queue: AgentProc, reason: object) -> None:
        """Observe the actual halt with a wake still waiting in Hive Queue."""
        pending_at_halt.append(queue.pending_count)
        await halt(queue, reason)
        assert not queue.is_active
        halted.set()

    class ObservedStore(MockStore):
        """Record every successful claim so a spurious claim cannot go unnoticed."""

        async def claim_next(self) -> PromptJobRecord | None:
            """Forward to the real atomic claim and record its result."""
            job = await super().claim_next()
            if job is not None:
                claimed.append(job.id)
            return job

    monkeypatch.setattr(AgentProc, "halt", observe_halt)
    store = ObservedStore()
    runner = ControlledRunner()
    busy = runner.script("active", result="drained")
    busy.finish_cleanup = release_cleanup
    settings = ServerSettings(bearer_token_env=TOKEN_ENV, shutdown_grace_ms=5_000 if graceful else 10)
    async with AsyncExitStack() as stack:
        server = make_server(runner, settings=settings, store_factory=lambda: store)
        client = await stack.enter_async_context(local_client(server))
        active = (await submit(client, "active"))["id"]
        await wait(busy.before)
        pending = (await submit(client, "pending"))["id"]
        shutdown = asyncio.create_task(stack.aclose())
        try:
            await wait(halted)
            assert pending_at_halt == [1]
            if graceful:
                busy.release()
            else:
                await wait(busy.after_cancel)
                assert not shutdown.done()
                assert not busy.stopped.is_set()
            assert claimed == [active]
        finally:
            busy.release()
            release_cleanup.set()
            await asyncio.wait_for(shutdown, timeout=6)

    stopped, queued = await store.get(active), await store.get(pending)
    assert stopped is not None and queued is not None
    assert stopped.status_label == ("DONE" if graceful else "ERROR")
    if not graceful:
        assert stopped.error is not None and stopped.error.label == "PROMPT_INTERRUPTED"
    assert busy.cancelled is not graceful
    assert busy.stopped.is_set() and runner.active == 0
    assert queued.status_label == "PENDING" and claimed == [active]
    assert runner.calls == ["active"]
