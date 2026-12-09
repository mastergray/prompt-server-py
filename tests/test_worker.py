"""Gated lifecycle checks for the Milestone 1A worker."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack

import pytest
from httpx import AsyncClient

from prompt_server.server.config import ServerSettings
from prompt_server import PromptOutputEvent
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import JobError, StoreUnavailable
from tests.support import (
    TOKEN_ENV, ControlledRunner, job_detail, local_client, make_server, submit, success,
    until_status, wait,
)

pytestmark = pytest.mark.asyncio


async def test_stdout_is_readable_before_console_and_final_result_replaces_preview() -> None:
    runner = ControlledRunner()
    run = runner.script("prompt", result="authoritative")
    observed: asyncio.Queue[tuple[PromptOutputEvent, str]] = asyncio.Queue()
    client: AsyncClient

    async def console(job_id: int, event: PromptOutputEvent) -> None:
        detail = await job_detail(client, job_id)
        observed.put_nowait((event, detail["response"]))

    async with local_client(make_server(runner, console=console)) as active:
        client = active
        job = await submit(client, "prompt")
        await wait(run.before)
        for stream, text, preview in (
            ("stdout", "one", "one"),
            ("stderr", "diagnostic", "one"),
            ("stdout", " two", "one two"),
        ):
            await run.emit(stream, text)
            event, stored = await asyncio.wait_for(observed.get(), timeout=3)
            assert (event.stream, event.chunk, stored) == (stream, text, preview)
        run.release()
        finished = await until_status(client, job["id"], "DONE")
        assert finished["response"] == "authoritative"
        assert finished["error"] is None


async def test_default_console_labels_job_and_pipe(capsys: pytest.CaptureFixture[str]) -> None:
    runner = ControlledRunner()
    run = runner.script("logging")
    async with local_client(make_server(runner)) as client:
        job = await submit(client, "logging")
        await wait(run.before)
        await run.emit("stdout", "raw-print")
        await run.emit("stderr", "raw-diagnostic")
        run.release()
        await until_status(client, job["id"], "DONE")
    captured = capsys.readouterr()
    lines = (captured.out + "\n" + captured.err).splitlines()
    for pipe, marker in [("stdout", "raw-print"), ("stderr", "raw-diagnostic")]:
        assert any(str(job["id"]) in line and pipe in line and marker in line for line in lines)


async def test_fifo_slot_is_held_until_output_and_final_write_settle() -> None:
    runner = ControlledRunner()
    first, second, third = (runner.script(name) for name in ("one", "two", "three"))
    in_console, allow_console = asyncio.Event(), asyncio.Event()
    in_finish, allow_finish = asyncio.Event(), asyncio.Event()

    class GatedTerminalStore(MockStore):
        """Hold the first terminal write to check that its slot remains occupied."""

        async def finish(
            self, job_id: int, attempt: int, *, response: str | None = None, error: JobError | None = None,
        ) -> bool:
            """Wait at the first finish call before committing it."""
            if not in_finish.is_set():
                in_finish.set()
                await wait(allow_finish)
            return await super().finish(job_id, attempt, response=response, error=error)

    async def console(job_id: int, event: PromptOutputEvent) -> None:
        in_console.set()
        await wait(allow_console)

    server = make_server(runner, store_factory=GatedTerminalStore, console=console)
    async with local_client(server) as client:
        try:
            a = await submit(client, "one")
            await wait(first.before)
            b = await submit(client, "two")
            c = await submit(client, "three")
            await first.emit("stdout", "wait")
            await wait(in_console)
            first.release()
            await wait(first.stopped)
            assert runner.calls == ["one"]
            allow_console.set()
            await wait(in_finish)
            assert (await job_detail(client, a["id"]))["status"] == "PROCESSING"
            assert runner.calls == ["one"]
            allow_finish.set()
            await wait(second.before)
            assert (await job_detail(client, a["id"]))["status"] == "DONE"
            assert (await job_detail(client, c["id"]))["status"] == "PENDING"
            second.release()
            await wait(third.before)
            assert (await job_detail(client, b["id"]))["status"] == "DONE"
            third.release()
            await until_status(client, c["id"], "DONE")
            assert runner.calls == ["one", "two", "three"] and runner.max_active == 1
        finally:
            allow_console.set()
            allow_finish.set()


async def test_output_write_failure_stops_runner_and_does_not_print_failed_chunk() -> None:
    runner = ControlledRunner()
    run = runner.script("broken")
    printed: list[str] = []
    first_print = asyncio.Event()

    class OutputFailure(MockStore):
        """Simulate a storage failure on one specific stdout chunk."""

        async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
            """Reject the specified chunk and store all other chunks normally."""
            if chunk == "lost write":
                raise StoreUnavailable("private output failure")
            return await super().append_response(job_id, attempt, chunk)

    async def console(job_id: int, event: PromptOutputEvent) -> None:
        printed.append(event.chunk)
        first_print.set()

    async with local_client(make_server(runner, store_factory=OutputFailure, console=console)) as client:
        job = await submit(client, "broken")
        await wait(run.before)
        await run.emit("stdout", "saved")
        await wait(first_print)
        await run.emit("stdout", "lost write")
        await wait(run.after_cancel)
        await wait(run.stopped)
        failed = await until_status(client, job["id"], "ERROR")
        assert failed["response"] == "saved"
        assert failed["error"]["code"] == "STORE_FAILED"
        assert "private output failure" not in failed["error"]["message"]
        assert "lost write" not in printed
        later = await submit(client, "later")
        await until_status(client, later["id"], "DONE")


@pytest.mark.parametrize("fails", [False, True])
async def test_terminal_write_failure_pauses_dispatch_then_saves_without_rerun(fails: bool) -> None:
    runner = ControlledRunner()
    first = runner.script("first", result="", error=RuntimeError("failed") if fails else None)
    first_write_failed, writable = asyncio.Event(), asyncio.Event()
    writes: list[tuple[int, str | None, JobError | None]] = []

    class FlakyTerminalStore(MockStore):
        """Simulate terminal writes failing until the backing store recovers."""

        async def finish(
            self, job_id: int, attempt: int, *, response: str | None = None, error: JobError | None = None,
        ) -> bool:
            """Fail and notify the test until terminal writes are allowed again."""
            writes.append((job_id, response, error))
            if not writable.is_set():
                first_write_failed.set()
                raise StoreUnavailable("temporary failure")
            return await super().finish(job_id, attempt, response=response, error=error)

    async with local_client(make_server(runner, store_factory=FlakyTerminalStore)) as client:
        try:
            one = await submit(client, "first")
            await wait(first.before)
            two = await submit(client, "second")
            first.release()
            await wait(first_write_failed)
            assert (await job_detail(client, one["id"]))["status"] == "PROCESSING"
            assert (await job_detail(client, two["id"]))["status"] == "PENDING"
            assert runner.calls == ["first"]
            writable.set()
            outcome = await until_status(client, one["id"], "ERROR" if fails else "DONE")
            if fails:
                assert outcome["error"]["code"] == "RUNNER_FAILED"
            else:
                assert outcome["response"] == ""
            await until_status(client, two["id"], "DONE")
            assert runner.calls == ["first", "second"]
            first_writes = [write for write in writes if write[0] == one["id"]]
            assert len(first_writes) >= 2
            assert all(write == first_writes[0] for write in first_writes)
        finally:
            writable.set()


async def test_output_handoff_overflow_fails_instead_of_dropping_text_silently() -> None:
    runner = ControlledRunner()
    run = runner.script("overflow")
    console_blocked, unblock = asyncio.Event(), asyncio.Event()

    async def console(job_id: int, event: PromptOutputEvent) -> None:
        console_blocked.set()
        await wait(unblock)

    async with local_client(make_server(runner, console=console, capacity=1)) as client:
        try:
            job = await submit(client, "overflow")
            await wait(run.before)
            await run.emit("stdout", "saved")
            await wait(console_blocked)
            for text in ("queued", "over capacity", "not acknowledged"):
                run.events.put_nowait((PromptOutputEvent("stdout", text), asyncio.Event()))
            await wait(run.after_cancel)
        finally:
            unblock.set()
        failed = await until_status(client, job["id"], "ERROR")
        assert failed["response"].startswith("saved")
        assert runner.calls == ["overflow"] and run.cancelled


@pytest.mark.parametrize("grace_ms", [0, 10])
async def test_shutdown_cancels_and_cleans_up_after_grace(grace_ms: int) -> None:
    runner = ControlledRunner()
    run = runner.script("in-flight")
    output_saved = asyncio.Event()
    backing = MockStore()
    settings = ServerSettings(bearer_token_env=TOKEN_ENV, shutdown_grace_ms=grace_ms)

    async def console(job_id: int, event: PromptOutputEvent) -> None:
        output_saved.set()

    async with local_client(
        make_server(runner, store_factory=lambda: backing, console=console, settings=settings),
    ) as client:
        job = await submit(client, "in-flight")
        await wait(run.before)
        pending = await submit(client, "leave pending")
        await run.emit("stdout", "preserved")
        await wait(output_saved)
    assert run.cancelled and run.stopped.is_set() and runner.active == 0
    failed = await backing.get(job["id"])
    queued = await backing.get(pending["id"])
    assert failed is not None and failed.status_label == "ERROR" and failed.response == "preserved"
    assert failed.error == JobError("PROMPT_INTERRUPTED", "The job was interrupted.")
    assert queued is not None and queued.status_label == "PENDING"
    assert runner.calls == ["in-flight"]


async def test_graceful_shutdown_drains_running_job_without_starting_pending_work() -> None:
    runner = ControlledRunner()
    run = runner.script("finish during shutdown", result="done")
    backing = MockStore()
    settings = ServerSettings(bearer_token_env=TOKEN_ENV, shutdown_grace_ms=1_000)
    async with AsyncExitStack() as stack:
        client = await stack.enter_async_context(
            local_client(make_server(runner, store_factory=lambda: backing, settings=settings)),
        )
        active = await submit(client, "finish during shutdown")
        await wait(run.before)
        pending = await submit(client, "never claim")
        shutting_down = asyncio.create_task(stack.aclose())
        await asyncio.sleep(0)
        run.release()
        await asyncio.wait_for(shutting_down, timeout=3)
    done = await backing.get(active["id"])
    queued = await backing.get(pending["id"])
    assert not run.cancelled and run.stopped.is_set()
    assert done is not None and done.status_label == "DONE" and done.response == "done"
    assert queued is not None and queued.status_label == "PENDING"
    assert runner.calls == ["finish during shutdown"]


async def test_zero_shutdown_grace_still_waits_for_runner_cleanup_and_a_terminal_write() -> None:
    runner = ControlledRunner()
    run = runner.script("cleanup")
    release_cleanup = asyncio.Event()
    run.finish_cleanup = release_cleanup
    backing = MockStore()
    async with AsyncExitStack() as stack:
        client = await stack.enter_async_context(local_client(make_server(runner, store_factory=lambda: backing)))
        job = await submit(client, "cleanup")
        await wait(run.before)
        shutting_down = asyncio.create_task(stack.aclose())
        try:
            await wait(run.after_cancel)
            assert not shutting_down.done() and not run.stopped.is_set()
            current = await backing.get(job["id"])
            assert current is not None and current.status_label == "PROCESSING"
        finally:
            release_cleanup.set()
            await asyncio.wait_for(shutting_down, timeout=3)
    finished = await backing.get(job["id"])
    assert run.stopped.is_set()
    assert finished is not None and finished.status_label == "ERROR"
    assert finished.error is not None and finished.error.label == "PROMPT_INTERRUPTED"


async def test_default_in_memory_store_does_not_survive_app_restart() -> None:
    runner = ControlledRunner()
    async with local_client(make_server(runner)) as first:
        one = await submit(first, "do not persist")
        await until_status(first, one["id"], "DONE")
    async with local_client(make_server(runner)) as second:
        assert success(await second.get("/prompts")) == {"items": [], "next_cursor": None}
        assert (await second.get(f"/prompt/{one['id']}")).status_code == 404
