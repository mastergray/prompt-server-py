"""Milestone 3A acceptance for live-only HTTP job events."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from starlette.types import Message

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.api import sse
from prompt_server.server.config import ServerSettings
from prompt_server.server import PromptServer
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import StoreUnavailable
from tests.support import (
    AUTH, TOKEN_ENV, ControlledRunner, failure, job_detail, make_server, submit, success, until_status, wait,
)

pytestmark = pytest.mark.asyncio


class Stream:
    """Read the app's ASGI response as it is sent, not after it closes."""

    def __init__(self, app: FastAPI, job_id: int, *, block_body: asyncio.Event | None = None) -> None:
        """Open a test ASGI request with optional backpressure on its response body."""
        path = f"/prompt/{job_id}/events"
        self._app = app
        self._scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1", "method": "GET", "scheme": "http", "path": path,
            "raw_path": path.encode(), "query_string": b"", "root_path": "",
            "headers": [(b"authorization", AUTH["Authorization"].encode()), (b"last-event-id", b"old")],
        }
        self._received_request = False
        self._disconnect = asyncio.Event()
        self._headers: asyncio.Future[Message] = asyncio.get_running_loop().create_future()
        self._body: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._block_body = block_body
        self._task = asyncio.create_task(self._app(self._scope, self._receive, self._send))

    async def _receive(self) -> Message:
        """Send the request once, then wait for the test to disconnect."""
        if not self._received_request:
            self._received_request = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await self._disconnect.wait()
        return {"type": "http.disconnect"}

    async def _send(self, message: Message) -> None:
        """Capture response headers and body frames as the application sends them."""
        if message["type"] == "http.response.start":
            self._headers.set_result(message)
            return
        if self._block_body is not None:
            await self._block_body.wait()
        if body := message.get("body"):
            self._body.put_nowait(body)
        if not message.get("more_body", False):
            self._body.put_nowait(None)

    async def start(self) -> None:
        """Wait for the handshake and validate the SSE response headers."""
        message = await asyncio.wait_for(self._headers, 3)
        assert message["status"] == 200
        headers = dict(message["headers"])
        assert headers[b"content-type"].startswith(b"text/event-stream")
        assert headers[b"cache-control"] == b"no-cache"

    async def frame(self) -> bytes | None:
        """Read the next frame or the end-of-response marker."""
        return await asyncio.wait_for(self._body.get(), 3)

    async def event(self, name: str) -> dict[str, Any]:
        """Require a named event and decode its JSON payload."""
        frame = await self.frame()
        assert frame is not None and frame.endswith(b"\n\n")
        lines = frame.decode("utf-8").splitlines()
        assert lines[0] == f"event: {name}", lines
        assert lines[1].startswith("data: ") and len(lines) == 3
        return json.loads(lines[1].removeprefix("data: "))

    async def close(self) -> None:
        """Simulate disconnect and wait for the ASGI request to finish."""
        self._disconnect.set()
        if self._block_body is not None:
            self._block_body.set()
        await asyncio.wait_for(self._task, 3)


@asynccontextmanager
async def local_server(server: PromptServer) -> AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]:
    app = server.build()
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers=AUTH,
    ) as client:
        yield app, client


@asynccontextmanager
async def subscribe(app: FastAPI, job_id: int, *, block_body: asyncio.Event | None = None) -> AsyncIterator[Stream]:
    stream = Stream(app, job_id, block_body=block_body)
    try:
        await stream.start()
        yield stream
    finally:
        await stream.close()


async def test_sse_uses_existing_auth_and_error_envelopes() -> None:
    async with local_server(make_server(ControlledRunner())) as (_, client):
        failure(await client.get("/prompt/987/events", headers={"Authorization": "Bearer wrong"}), 401, "UNAUTHORIZED")
        failure(await client.get("/prompt/987/events"), 404, "PROMPT_NOT_FOUND")


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
async def test_snapshot_ordered_stdout_and_terminal_result(
    backend: str, tmp_path: Path,
) -> None:
    settings = ServerSettings(
        bearer_token_env=TOKEN_ENV, shutdown_grace_ms=0, store_backend=backend,
        store_path=tmp_path / "sse.db" if backend == "sqlite" else None,
    )
    runner = ControlledRunner()
    run = runner.script("stream", result="final response")
    async with local_server(make_server(runner, settings=settings)) as (app, client):
        job_id = (await submit(client, "stream"))["id"]
        await wait(run.before)
        async with subscribe(app, job_id) as stream:
            assert await stream.event("snapshot") == await job_detail(client, job_id)
            for chunk in ("first\n", "second 🌱"):
                await run.emit("stderr", "private diagnostic")
                await run.emit("stdout", chunk)
                assert await stream.event("output") == {"id": job_id, "stream": "stdout", "chunk": chunk}
                assert (await job_detail(client, job_id))["response"].endswith(chunk)
            run.release()
            assert await stream.event("status") == {"id": job_id, "status": "DONE", "response": "final response"}
            assert await stream.frame() is None
        async with subscribe(app, job_id) as reconnected:
            assert (await reconnected.event("snapshot"))["response"] == "final response"
            assert await reconnected.frame() is None


async def test_pending_stream_receives_claim_and_cancellation_status() -> None:
    runner = ControlledRunner()
    blocker = runner.script("blocker")
    target = runner.script("target")
    async with local_server(make_server(runner)) as (app, client):
        await submit(client, "blocker")
        await wait(blocker.before)
        to_cancel = (await submit(client, "cancel me"))["id"]
        to_run = (await submit(client, "target"))["id"]
        async with subscribe(app, to_cancel) as cancelled, subscribe(app, to_run) as running:
            assert (await cancelled.event("snapshot"))["status"] == "PENDING"
            assert (await running.event("snapshot"))["status"] == "PENDING"
            success(await client.delete(f"/prompt/{to_cancel}"))
            assert await cancelled.event("status") == {"id": to_cancel, "status": "CANCELLED"}
            assert await cancelled.frame() is None
            blocker.release()
            assert await running.event("status") == {"id": to_run, "status": "PROCESSING"}
            target.release()
            assert (await running.event("status"))["status"] == "DONE"
            assert await running.frame() is None


async def test_reconnect_recovers_current_preview_without_replaying_old_chunks() -> None:
    runner = ControlledRunner()
    run = runner.script("reconnect", error=RuntimeError("private diagnostics"))
    async with local_server(make_server(runner)) as (app, client):
        job_id = (await submit(client, "reconnect"))["id"]
        await wait(run.before)
        async with subscribe(app, job_id) as first:
            assert (await first.event("snapshot"))["response"] == ""
            await run.emit("stdout", "earlier")
            assert (await first.event("output"))["chunk"] == "earlier"
        assert (await job_detail(client, job_id))["status"] == "PROCESSING"
        async with subscribe(app, job_id) as second:
            assert (await second.event("snapshot"))["response"] == "earlier"
            await run.emit("stdout", " later")
            assert (await second.event("output"))["chunk"] == " later"
            run.release()
            error = await second.event("status")
            assert error["status"] == "ERROR" and error["error"]["code"] == "RUNNER_FAILED"
            assert "private" not in str(error)
            assert await second.frame() is None
        assert (await job_detail(client, job_id))["response"] == "earlier later"


async def test_subscribing_during_a_commit_has_no_snapshot_duplicate() -> None:
    committed, return_write = asyncio.Event(), asyncio.Event()

    class PauseAfterWrite(MockStore):
        """Hold a committed append before returning so a subscriber can race it."""

        async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
            """Pause the chosen chunk between storage and event publication."""
            saved = await super().append_response(job_id, attempt, chunk)
            if chunk == "in progress":
                committed.set()
                await wait(return_write)
            return saved

    runner = ControlledRunner()
    run = runner.script("race")
    async with local_server(make_server(runner, store_factory=PauseAfterWrite)) as (app, client):
        job_id = (await submit(client, "race"))["id"]
        await wait(run.before)
        await run.emit("stdout", "in progress")
        await wait(committed)
        stream = Stream(app, job_id)
        try:
            await asyncio.sleep(0)
            return_write.set()
            await stream.start()
            assert (await stream.event("snapshot"))["response"] == "in progress"
            await run.emit("stdout", " next")
            assert (await stream.event("output"))["chunk"] == " next"
            run.release()
            assert (await stream.event("status"))["status"] == "DONE"
        finally:
            return_write.set()
            await stream.close()


async def test_commit_during_snapshot_read_is_delivered_after_the_snapshot() -> None:
    read_begun, finish_read = asyncio.Event(), asyncio.Event()
    gate_reads = False

    class PauseSnapshot(MockStore):
        """Hold a snapshot after reading it so an output write can race subscription."""

        async def get(self, job_id: int) -> PromptJobRecord | None:
            """Return the captured snapshot only after the test releases the read."""
            saved = await super().get(job_id)
            if gate_reads and not read_begun.is_set():
                read_begun.set()
                await wait(finish_read)
            return saved

    runner = ControlledRunner()
    run = runner.script("snapshot race")
    async with local_server(make_server(runner, store_factory=PauseSnapshot)) as (app, client):
        job_id = (await submit(client, "snapshot race"))["id"]
        await wait(run.before)
        gate_reads = True
        stream = Stream(app, job_id)
        try:
            await wait(read_begun)
            await run.emit("stdout", "during read")
            finish_read.set()
            await stream.start()
            assert (await stream.event("snapshot"))["response"] == ""
            assert (await stream.event("output"))["chunk"] == "during read"
            run.release()
            assert (await stream.event("status"))["status"] == "DONE"
        finally:
            finish_read.set()
            await stream.close()


async def test_unsaved_chunk_is_not_published() -> None:
    class BrokenWrite(MockStore):
        """Fail stdout persistence to test that unsaved data stays out of SSE."""

        async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
            """Reject the append before any state changes."""
            raise StoreUnavailable("not committed")

    runner = ControlledRunner()
    run = runner.script("unsaved")
    async with local_server(make_server(runner, store_factory=BrokenWrite)) as (app, client):
        job_id = (await submit(client, "unsaved"))["id"]
        await wait(run.before)
        async with subscribe(app, job_id) as stream:
            assert (await stream.event("snapshot"))["response"] == ""
            await run.emit("stdout", "must not appear")
            event = await stream.event("status")
            assert event["status"] == "ERROR" and event["error"]["code"] == "STORE_FAILED"
            assert await stream.frame() is None


async def test_idle_stream_sends_a_keepalive_comment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sse, "KEEPALIVE_SECONDS", 0.01)
    runner = ControlledRunner()
    run = runner.script("idle")
    async with local_server(make_server(runner)) as (app, client):
        job_id = (await submit(client, "idle"))["id"]
        await wait(run.before)
        async with subscribe(app, job_id) as stream:
            await stream.event("snapshot")
            assert await stream.frame() == b": keep-alive\n\n"


async def test_a_blocked_client_does_not_stall_jobs_or_other_clients(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sse, "SUBSCRIBER_CAPACITY", 2)
    runner = ControlledRunner()
    run = runner.script("slow reader")
    unblock = asyncio.Event()
    async with local_server(make_server(runner)) as (app, client):
        job_id = (await submit(client, "slow reader"))["id"]
        await wait(run.before)
        async with subscribe(app, job_id, block_body=unblock) as slow, subscribe(app, job_id) as fast:
            await fast.event("snapshot")
            for chunk in ("one", "two", "three", "four"):
                await run.emit("stdout", chunk)
                assert (await fast.event("output"))["chunk"] == chunk
            run.release()
            assert (await fast.event("status"))["status"] == "DONE"
            next_job = await submit(client, "not blocked")
            await until_status(client, next_job["id"], "DONE")
            unblock.set()
            await slow.event("snapshot")
            assert await slow.frame() is None


async def test_shutdown_closes_a_pending_job_stream_without_claiming_the_job() -> None:
    runner = ControlledRunner()
    active = runner.script("hold open")
    store = MockStore()
    async with AsyncExitStack() as stack:
        app, client = await stack.enter_async_context(local_server(make_server(runner, store_factory=lambda: store)))
        await submit(client, "hold open")
        await wait(active.before)
        pending = (await submit(client, "leave pending"))["id"]
        async with subscribe(app, pending) as stream:
            assert (await stream.event("snapshot"))["status"] == "PENDING"
            await stack.aclose()
            assert await stream.frame() is None
    saved = await store.get(pending)
    assert saved is not None and saved.status_label == "PENDING"
    assert runner.calls == ["hold open"]
