"""Provider-free test controls. All runner ordering is controlled by gates."""

from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Literal

from httpx import ASGITransport, AsyncClient, Response

from prompt_server.server.config import RunnerSettings, ServerSettings
from prompt_server import PromptOutputEvent, OutputSink, PromptServer, create_server
from prompt_server.queue.prompt_output import ConsoleSink
from prompt_server.server.app import StoreFactory

TOKEN_ENV = "PROMPT_SERVER_TEST_TOKEN"
TOKEN = "local-test-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


@dataclass(slots=True)
class Run:
    """A gated fake run with scripted output, completion, and cancellation."""

    result: str = "final"
    action: Exception | None = None
    before: asyncio.Event = field(default_factory=asyncio.Event)
    stopped: asyncio.Event = field(default_factory=asyncio.Event)
    after_cancel: asyncio.Event = field(default_factory=asyncio.Event)
    finish_cleanup: asyncio.Event | None = None
    cancelled: bool = False
    events: asyncio.Queue[tuple[PromptOutputEvent, asyncio.Event] | None] = field(default_factory=asyncio.Queue)

    async def emit(self, stream: Literal["stdout", "stderr"], text: str) -> None:
        """Enqueue one output event and wait for the fake runner to see it."""
        emitted = asyncio.Event()
        self.events.put_nowait((PromptOutputEvent(stream, text), emitted))
        await wait(emitted)

    def release(self) -> None:
        """Tell the fake runner to return or raise its scripted outcome."""
        self.events.put_nowait(None)


class ControlledRunner:
    """Run scripted attempts in submission-independent order."""

    def __init__(self) -> None:
        """Create per-prompt scripts and counters for observed overlap."""
        self.scripts: dict[str, deque[Run]] = defaultdict(deque)
        self.calls: list[str] = []
        self.active = 0
        self.max_active = 0

    def script(self, prompt: str, *, result: str = "final", error: Exception | None = None) -> Run:
        """Queue one controllable attempt for the given prompt."""
        run = Run(result=result, action=error)
        self.scripts[prompt].append(run)
        return run

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        """Run the next script for this prompt, or echo unscripted input."""
        self.calls.append(prompt)
        self.active += 1
        self.max_active = max(self.active, self.max_active)
        scripted = self.scripts[prompt]
        if scripted:
            run = scripted.popleft()
        else:
            run = Run(result=prompt)
            run.release()
        run.before.set()
        try:
            while (event := await run.events.get()) is not None:
                output, observed = event
                emit(output)
                observed.set()
            if run.action is not None:
                raise run.action
            return run.result
        except asyncio.CancelledError:
            run.cancelled = True
            run.after_cancel.set()
            if run.finish_cleanup is not None:
                await wait(run.finish_cleanup)
            raise
        finally:
            self.active -= 1
            run.stopped.set()


async def wait(event: asyncio.Event) -> None:
    await asyncio.wait_for(event.wait(), timeout=3)


def make_server(
    runner: ControlledRunner,
    *,
    settings: ServerSettings | None = None,
    store_factory: StoreFactory | None = None,
    console: ConsoleSink | None = None,
    capacity: int = 64,
) -> PromptServer:
    def fake_factory(config: RunnerSettings, environment: Mapping[str, str]) -> ControlledRunner:
        return runner

    return create_server(
        settings or ServerSettings(bearer_token_env=TOKEN_ENV, shutdown_grace_ms=0),
        runner_factory=fake_factory,
        store_factory=store_factory,
        console_sink=console,
        output_buffer_capacity=capacity,
    )


@asynccontextmanager
async def local_client(server: PromptServer, *, authorized: bool = True) -> AsyncIterator[AsyncClient]:
    app = server.build()
    async with app.router.lifespan_context(app), AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers=AUTH if authorized else {},
    ) as client:
        yield client


def success(response: Response, status: int = 200) -> dict[str, Any]:
    assert response.status_code == status, response.text
    payload = response.json()
    assert set(payload) == {"success", "result"} and payload["success"] is True
    assert isinstance(payload["result"], dict)
    return payload["result"]


def failure(response: Response, status: int, code: str) -> dict[str, str]:
    assert response.status_code == status, response.text
    payload = response.json()
    assert set(payload) == {"success", "result"} and payload["success"] is False
    error = payload["result"]
    assert set(error) == {"code", "message"} and error["code"] == code
    assert isinstance(error["message"], str) and error["message"]
    return error


async def submit(client: AsyncClient, prompt: str, path: str = "/prompt") -> dict[str, Any]:
    return success(await client.post(path, json={"prompt": prompt}), 202)


async def job_detail(client: AsyncClient, job_id: int) -> dict[str, Any]:
    return success(await client.get(f"/prompt/{job_id}"))


async def until_status(client: AsyncClient, job_id: int, status: str) -> dict[str, Any]:
    async with asyncio.timeout(3):
        while (job := await job_detail(client, job_id))["status"] != status:
            await asyncio.sleep(0)
    return job
