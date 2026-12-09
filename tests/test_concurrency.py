"""Milestone 4A acceptance with gated, provider-free jobs."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from pathlib import Path

import pytest

from prompt_server.server.config import ConfigurationError, ServerSettings, load_settings
from prompt_server import PromptOutputEvent
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import JobError, JobStatus, StoreUnavailable
from tests.support import (
    TOKEN_ENV, ControlledRunner, failure, job_detail, local_client, make_server, submit,
    success, until_status, wait,
)
from tests.test_config import config_file
from tests.test_sse import local_server, subscribe


def settings_for_two(
    *, backend: str = "memory", path: Path | None = None, grace_ms: int = 0,
) -> ServerSettings:
    return ServerSettings(
        bearer_token_env=TOKEN_ENV, max_concurrent_jobs=2, store_backend=backend,
        store_path=path, shutdown_grace_ms=grace_ms,
    )


def test_concurrency_is_opt_in_and_loads_from_json(tmp_path: Path) -> None:
    assert ServerSettings(bearer_token_env=TOKEN_ENV).max_concurrent_jobs == 1
    path = config_file(tmp_path, {"bearer_token_env": TOKEN_ENV, "max_concurrent_jobs": 3})
    assert load_settings(path).max_concurrent_jobs == 3


@pytest.mark.parametrize("value", [False, 0, -1, 1.5, "2"])
def test_rejects_invalid_json_concurrency_limits(tmp_path: Path, value: object) -> None:
    path = config_file(tmp_path, {"bearer_token_env": TOKEN_ENV, "max_concurrent_jobs": value})
    with pytest.raises(ConfigurationError):
        load_settings(path)


@pytest.mark.asyncio
async def test_invalid_programmatic_limit_fails_before_runner_startup() -> None:
    runner = ControlledRunner()
    with pytest.raises(ConfigurationError):
        settings = ServerSettings(bearer_token_env=TOKEN_ENV, max_concurrent_jobs=0)
        async with local_client(make_server(runner, settings=settings)):
            pytest.fail("Server started with no available execution slots")
    assert runner.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["memory", "sqlite"])
async def test_cap_and_fifo_claim_order_with_out_of_order_completion(backend: str, tmp_path: Path) -> None:
    path = tmp_path / "jobs.db" if backend == "sqlite" else None
    runner = ControlledRunner()
    names = ["first", "second", "third", "fourth"]
    first, second, third, fourth = [runner.script(name, result=f"result {name}") for name in names]
    async with local_client(make_server(runner, settings=settings_for_two(backend=backend, path=path))) as client:
        ids = [(await submit(client, name))["id"] for name in names]
        await wait(first.before)
        await wait(second.before)
        assert runner.calls == names[:2] and runner.active == 2
        assert (await job_detail(client, ids[2]))["status"] == (await job_detail(client, ids[3]))["status"] == "PENDING"
        second.release()
        await wait(third.before)
        assert (await job_detail(client, ids[1]))["status"] == "DONE"
        assert (await job_detail(client, ids[0]))["status"] == "PROCESSING"
        assert not fourth.before.is_set()
        third.release()
        await wait(fourth.before)
        fourth.release()
        assert (await until_status(client, ids[3], "DONE"))["response"] == "result fourth"
        first.release()
        assert (await until_status(client, ids[0], "DONE"))["response"] == "result first"
    assert runner.calls == names and runner.max_active == 2


@pytest.mark.asyncio
async def test_overlapping_output_and_sse_events_stay_with_their_own_jobs() -> None:
    runner = ControlledRunner()
    first = runner.script("alpha", result="answer alpha")
    second = runner.script("beta", result="answer beta")
    async with local_server(make_server(runner, settings=settings_for_two())) as (app, client):
        alpha = (await submit(client, "alpha"))["id"]
        beta = (await submit(client, "beta"))["id"]
        await wait(first.before)
        await wait(second.before)
        async with subscribe(app, alpha) as a, subscribe(app, beta) as b:
            for stream, job_id in ((a, alpha), (b, beta)):
                snapshot = await stream.event("snapshot")
                assert snapshot["id"] == job_id and snapshot["response"] == ""
            await second.emit("stdout", "beta preview")
            await first.emit("stdout", "alpha preview")
            assert await a.event("output") == {"id": alpha, "stream": "stdout", "chunk": "alpha preview"}
            assert await b.event("output") == {"id": beta, "stream": "stdout", "chunk": "beta preview"}
            assert (await job_detail(client, alpha))["response"] == "alpha preview"
            assert (await job_detail(client, beta))["response"] == "beta preview"
            second.release()
            assert await b.event("status") == {"id": beta, "status": "DONE", "response": "answer beta"}
            assert await b.frame() is None
            await first.emit("stdout", " still active")
            assert (await a.event("output"))["chunk"] == " still active"
            first.release()
            assert await a.event("status") == {"id": alpha, "status": "DONE", "response": "answer alpha"}
            assert await a.frame() is None


@pytest.mark.asyncio
async def test_one_job_draining_output_holds_its_slot_but_leaves_other_slots_available() -> None:
    runner = ControlledRunner()
    first, second, third, fourth = [runner.script(name) for name in ("first", "second", "third", "fourth")]
    console_blocked, unblock_console = asyncio.Event(), asyncio.Event()

    async def console(job_id: int, event: PromptOutputEvent) -> None:
        if event.chunk == "hold only this output":
            console_blocked.set()
            await wait(unblock_console)

    async with local_client(make_server(runner, settings=settings_for_two(), console=console)) as client:
        try:
            ids = [(await submit(client, name))["id"] for name in ("first", "second", "third", "fourth")]
            await wait(first.before)
            await wait(second.before)
            await first.emit("stdout", "hold only this output")
            await wait(console_blocked)
            first.release()
            await wait(first.stopped)
            second.release()
            await wait(third.before)
            assert (await job_detail(client, ids[0]))["status"] == "PROCESSING"
            assert (await job_detail(client, ids[3]))["status"] == "PENDING"
            assert not fourth.before.is_set()
            unblock_console.set()
            await wait(fourth.before)
            assert (await job_detail(client, ids[0]))["status"] == "DONE"
            third.release()
            fourth.release()
            await until_status(client, ids[3], "DONE")
        finally:
            unblock_console.set()


@pytest.mark.asyncio
async def test_timeout_retry_and_pending_cancel_are_isolated() -> None:
    runner = ControlledRunner()
    timeout = runner.script("times out", error=TimeoutError())
    retry = runner.script("times out", result="recovered")
    side = runner.script("unaffected", result="unaffected result")
    next_run = runner.script("queued first")
    async with local_client(make_server(runner, settings=settings_for_two())) as client:
        target = (await submit(client, "times out"))["id"]
        neighbor = (await submit(client, "unaffected"))["id"]
        await wait(timeout.before)
        await wait(side.before)
        await submit(client, "queued first")
        withdrawn = (await submit(client, "withdrawn"))["id"]
        assert success(await client.delete(f"/prompt/{withdrawn}"))["status"] == "CANCELLED"
        failure(await client.delete(f"/prompt/{neighbor}"), 409, "CANCEL_NOT_ALLOWED")

        await timeout.emit("stdout", "partial")
        await side.emit("stdout", "neighbor preview")
        timeout.release()
        failed = await until_status(client, target, "ERROR")
        assert failed["error"]["code"] == "RUNNER_FAILED" and failed["response"] == "partial"
        await wait(next_run.before)
        accepted = success(await client.post(f"/prompt/{target}/retry"), 202)
        assert accepted["id"] == target and accepted["status"] == "PENDING" and accepted["response"] == ""
        assert not retry.before.is_set()
        next_run.release()
        await wait(retry.before)
        still_running = await job_detail(client, neighbor)
        assert still_running["status"] == "PROCESSING" and still_running["response"] == "neighbor preview"
        retry.release()
        assert (await until_status(client, target, "DONE"))["response"] == "recovered"
        side.release()
        assert (await until_status(client, neighbor, "DONE"))["response"] == "unaffected result"
        assert (await job_detail(client, withdrawn))["status"] == "CANCELLED"
    assert runner.calls == ["times out", "unaffected", "queued first", "times out"]


@pytest.mark.asyncio
async def test_failed_terminal_write_pauses_new_claims_even_after_another_slot_frees() -> None:
    runner = ControlledRunner()
    first, second, queued = [runner.script(name) for name in ("first", "second", "queued")]
    failure_seen, writable = asyncio.Event(), asyncio.Event()
    first_id: int

    class FailingFinish(MockStore):
        """Block one job's terminal writes while allowing other jobs to finish."""

        async def finish(
            self, job_id: int, attempt: int, *, response: str | None = None, error: JobError | None = None,
        ) -> bool:
            """Simulate an unavailable store for the first job until released."""
            if job_id == first_id and not writable.is_set():
                failure_seen.set()
                raise StoreUnavailable("cannot persist first result yet")
            return await super().finish(job_id, attempt, response=response, error=error)

    async with local_client(
        make_server(runner, settings=settings_for_two(), store_factory=FailingFinish),
    ) as client:
        try:
            first_id = (await submit(client, "first"))["id"]
            second_id = (await submit(client, "second"))["id"]
            queued_id = (await submit(client, "queued"))["id"]
            await wait(first.before)
            await wait(second.before)
            first.release()
            await wait(failure_seen)
            second.release()
            await until_status(client, second_id, "DONE")
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(queued.before.wait(), timeout=0.05)
            assert (await job_detail(client, first_id))["status"] == "PROCESSING"
            assert (await job_detail(client, queued_id))["status"] == "PENDING"
            writable.set()
            await wait(queued.before)
            assert (await job_detail(client, first_id))["status"] == "DONE"
            queued.release()
            await until_status(client, queued_id, "DONE")
        finally:
            writable.set()
    assert runner.calls == ["first", "second", "queued"]


@pytest.mark.asyncio
async def test_concurrent_shutdown_drains_one_attempt_and_interrupts_the_other() -> None:
    runner = ControlledRunner()
    drain = runner.script("finish on shutdown", result="finished")
    interrupt = runner.script("interrupt on shutdown")
    store = MockStore()
    async with AsyncExitStack() as stack:
        server = make_server(runner, settings=settings_for_two(grace_ms=200), store_factory=lambda: store)
        client = await stack.enter_async_context(local_client(server))
        first = (await submit(client, "finish on shutdown"))["id"]
        second = (await submit(client, "interrupt on shutdown"))["id"]
        await wait(drain.before)
        await wait(interrupt.before)
        pending = (await submit(client, "not started"))["id"]
        await interrupt.emit("stdout", "preserve this")
        async with asyncio.timeout(3):
            while (await job_detail(client, second))["response"] != "preserve this":
                await asyncio.sleep(0)
        shutdown = asyncio.create_task(stack.aclose())
        await asyncio.sleep(0)
        drain.release()
        await asyncio.wait_for(shutdown, timeout=3)

    completed, stopped, unclaimed = await store.get(first), await store.get(second), await store.get(pending)
    assert completed is not None and completed.status is JobStatus.DONE and completed.response == "finished"
    assert not drain.cancelled and interrupt.cancelled and runner.active == 0
    assert stopped is not None and stopped.status is JobStatus.ERROR and stopped.response == "preserve this"
    assert stopped.error is not None and stopped.error.code == "PROMPT_INTERRUPTED"
    assert unclaimed is not None and unclaimed.status is JobStatus.PENDING
    assert runner.calls == ["finish on shutdown", "interrupt on shutdown"]
