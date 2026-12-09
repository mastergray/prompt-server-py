"""Milestone 4.5 acceptance for handler registries and the worker binding."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from typing import cast

import httpx
import pytest
from agent_proc import (
    AgentContext, AgentProc, AgentProcConfig, LLMRunner, LLMRunnerConfig,
    LLMRunnerOutputEvent, LLMRunnerResult, LLMRunnerRunConfig,
)

from prompt_server import OutputSink, PromptOutputEvent, PromptServer, Runner, ServerSettings, create_server
from prompt_server.jobs.prompt_job_manager import PromptJobManager
from prompt_server.api.routes import read_prompt, submit_prompt
from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.queue.agents.prompt_agent import CheckForWork, PromptAgent
from prompt_server.queue.agents import Agent
from prompt_server.queue.prompt_queue import PromptQueue
from prompt_server.server.config import ConfigurationError
from prompt_server.storage.mock_store import MockStore
from tests.support import AUTH, TOKEN_ENV, ControlledRunner, failure, submit, until_status, wait
from tests.test_composition import first_route, second_route


async def echo_prompt(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
    """Use the configured runner in tests for explicitly registered handlers."""
    return await runner.run(prompt, emit=emit)


@pytest.mark.asyncio
async def test_prompt_agent_claims_and_runs_with_the_runner_bound_by_agent_proc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the class agent with a real AgentProc binding and a native test runner."""
    bindings: list[tuple[AgentProc, str, str]] = []
    contexts: list[AgentContext] = []
    bind_agent = AgentProc.agent

    def capture(
        proc: AgentProc, agent_id: str, runner_id: str, worker: Callable[[AgentContext], Awaitable[None]],
    ) -> AgentProc:
        """Observe the actual runner binding and the contexts it produces."""
        bindings.append((proc, agent_id, runner_id))

        async def invoke(context: AgentContext) -> None:
            contexts.append(context)
            await worker(context)

        return bind_agent(proc, agent_id, runner_id, invoke)

    class RecordingRunner(LLMRunner):
        """Capture the prompt and emit one native stream event."""

        async def run(self, prompt: str, config: LLMRunnerRunConfig | None = None) -> LLMRunnerResult:
            assert proc.in_flight == 1
            assert config is not None and config.on_stream is not None
            calls.append(prompt)
            config.on_stream(LLMRunnerOutputEvent(source="test", stream="stdout", chunk="preview"))
            return LLMRunnerResult("final response", "")

    monkeypatch.setattr(AgentProc, "agent", capture)
    proc = AgentProc(AgentProcConfig(concurrent=True, env=object()))
    native_runner = RecordingRunner(LLMRunnerConfig(command="not-used"))
    proc.runner("registered-runner", native_runner)
    store = MockStore()
    job = await store.create("text from storage", agent="prompt")
    calls: list[str] = []
    events: list[PromptOutputEvent] = []
    responses: list[str] = []
    released = asyncio.Event()

    async def claim_next() -> PromptJobRecord | None:
        assert proc.in_flight == 1
        return await store.claim_next()

    async def run_attempt(claimed: PromptJobRecord, run: Callable[[OutputSink], Awaitable[str]]) -> None:
        assert claimed.id == job.id and claimed.status_label == "PROCESSING"
        responses.append(await run(events.append))

    PromptAgent.registerTo(
        proc, "registered-runner", claim_next=claim_next, run_attempt=run_attempt, slot_released=released.set,
    )
    assert isinstance(PromptAgent.__dict__["registerTo"], classmethod)
    assert isinstance(PromptAgent.__dict__["worker"], classmethod)
    assert bindings == [(proc, PromptAgent.AGENT_ID, "registered-runner")]
    try:
        await proc.start(PromptAgent.AGENT_ID, object())
        await wait(released)
        assert calls == []
        saved = await store.get(job.id)
        assert saved is not None and saved.status_label == "PENDING"

        released.clear()
        proc.send(PromptAgent.AGENT_ID, CheckForWork())
        await wait(released)
        assert contexts[-1].runner is native_runner
        assert calls == ["text from storage"]
        assert events == [PromptOutputEvent("stdout", "preview")]
        assert responses == ["final response"]
        assert proc.in_flight == proc.pending_count == 0
    finally:
        await proc.halt(None)


@pytest.mark.parametrize("name", ["", " padded ", None])
def test_queue_rejects_invalid_handler_names(name: str) -> None:
    """Reject invalid names at the queue boundary before the store starts."""
    queue = PromptQueue(PromptJobManager(MockStore()), ControlledRunner())
    with pytest.raises(ConfigurationError, match="Agent names"):
        queue.agent(name, echo_prompt)


def test_queue_registers_handlers_explicitly_and_rejects_duplicates_and_sync() -> None:
    """Install async handlers before start without invoking or replacing them."""
    queue = PromptQueue(PromptJobManager(MockStore()), ControlledRunner())
    assert queue.is_agent_registered("prompt")
    assert not queue.is_agent_registered("custom")
    assert queue.agent("custom", echo_prompt) is queue
    assert queue.is_agent_registered("custom")
    with pytest.raises(ConfigurationError, match="already registered"):
        queue.agent("custom", echo_prompt)

    def synchronous(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        return prompt

    with pytest.raises(ConfigurationError, match="async handler"):
        queue.agent("sync", cast(Agent, synchronous))
    assert not queue.is_agent_registered("sync")


@pytest.mark.asyncio
async def test_queue_freezes_registration_before_awaiting_store_start() -> None:
    """Exclude late handlers from startup validation and all future dispatch."""
    entered, release = asyncio.Event(), asyncio.Event()

    class GatedStore(MockStore):
        async def start(self) -> None:
            entered.set()
            await wait(release)
            await super().start()

    store = GatedStore()
    job = await store.create("waiting", agent="late")
    queue = PromptQueue(PromptJobManager(store), ControlledRunner())
    startup = asyncio.create_task(queue.start())
    try:
        await wait(entered)
        with pytest.raises(ConfigurationError, match="startup"):
            queue.agent("late", echo_prompt)
    finally:
        release.set()
        with pytest.raises(ConfigurationError, match=r"(?i)pending jobs.*late"):
            await startup

    saved = await store.get(job.id)
    assert saved is not None and saved.status_label == "PENDING"
    assert not queue.is_agent_registered("late")


@pytest.mark.asyncio
@pytest.mark.parametrize("override", [False, True])
async def test_builtin_binding_belongs_to_queue_not_create_server(override: bool) -> None:
    """A route on a bare server can run the builtin or an explicitly assigned handler."""
    runner = ControlledRunner()
    server = PromptServer(ServerSettings(bearer_token_env=TOKEN_ENV), runner=runner)
    server.POST("/prompt", submit_prompt, status_code=202)
    server.GET("/prompt/{id}", read_prompt)

    async def custom(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        return await runner.run(f"custom: {prompt}", emit=emit)

    if override:
        server.agent("prompt", custom)

    app = server.build()
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers=AUTH,
    ) as client:
        job = await submit(client, "as submitted")
        expected = "custom: as submitted" if override else "as submitted"
        assert (await until_status(client, job["id"], "DONE"))["response"] == expected
    assert runner.calls == [expected]


@pytest.mark.asyncio
async def test_server_routes_keep_their_built_handler_snapshot() -> None:
    """Later builder registrations affect a new app but not an already built one."""
    settings = ServerSettings(bearer_token_env=TOKEN_ENV)

    async def custom(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        return f"custom: {prompt}"

    server: PromptServer = (
        create_server(settings, runner=ControlledRunner())
        .agent("first", custom)
        .POST("/first", first_route, status_code=202)
        .POST("/second", second_route, status_code=202)
    )
    before = server.build()
    server.agent("second", custom)
    after = server.build()

    for app, has_second in ((before, False), (after, True)):
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test", headers=AUTH,
        ) as client:
            job = await submit(client, "built-in")
            assert (await until_status(client, job["id"], "DONE"))["response"] == "built-in"
            job = await submit(client, "first", "/first")
            assert (await until_status(client, job["id"], "DONE"))["response"] == "custom: first"
            if has_second:
                job = await submit(client, "second", "/second")
                assert (await until_status(client, job["id"], "DONE"))["response"] == "custom: second"
            else:
                failure(await client.post("/second", json={"prompt": "second"}), 409, "AGENT_NOT_REGISTERED")


@pytest.mark.asyncio
async def test_class_worker_routes_wakeups_to_each_queue_independently() -> None:
    """Overlapping wake-ups use only the receiving queue's handler, store, and runner."""
    stores = MockStore(), MockStore()
    runners = ControlledRunner(), ControlledRunner()
    prompts = ("left prompt", "right prompt")
    observed: list[tuple[Runner, str]] = []

    async def custom(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        observed.append((runner, prompt))
        return await runner.run(prompt, emit=emit)

    runs = [runner.script(prompt, result=f"done: {prompt}") for runner, prompt in zip(runners, prompts, strict=True)]
    queues = tuple(PromptQueue(PromptJobManager(store), runner).agent("same", custom) for store, runner in zip(stores, runners, strict=True))
    jobs = [await store.create(prompt, agent="same") for store, prompt in zip(stores, prompts, strict=True)]
    assert jobs[0].id == jobs[1].id

    async with AsyncExitStack() as cleanup:
        for queue in queues:
            await queue.start()
            cleanup.push_async_callback(queue.stop, grace_ms=0)
        await asyncio.gather(*(wait(run.before) for run in runs))
        for run in runs:
            run.release()
        async with asyncio.timeout(3):
            for store, job, prompt in zip(stores, jobs, prompts, strict=True):
                while (saved := await store.get(job.id)) is None or saved.status_label != "DONE":
                    await asyncio.sleep(0)
                assert saved.response == f"done: {prompt}"

    assert set(observed) == set(zip(runners, prompts, strict=True))


@pytest.mark.asyncio
async def test_worker_releases_slot_even_on_unexpected_execution_failure() -> None:
    """An unexpected claim failure halts the scheduler without hanging queue shutdown."""
    halted = asyncio.Event()

    class BrokenStore(MockStore):
        async def claim_next(self) -> PromptJobRecord | None:
            raise RuntimeError("unexpected store failure")

    class ObservableQueue(PromptQueue):
        async def _on_halt(self, cause: object) -> None:
            await super()._on_halt(cause)
            if isinstance(cause, RuntimeError):
                halted.set()

    queue = ObservableQueue(BrokenStore(), ControlledRunner())
    await queue.start()
    await wait(halted)
    async with asyncio.timeout(3):
        await queue.stop(grace_ms=0)
