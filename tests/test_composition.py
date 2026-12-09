"""Public composition API and agent affinity across routes and attempts."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import pytest
import uvicorn
from fastapi import FastAPI
from httpx import AsyncClient

from prompt_server.server.config import ConfigurationError, RunnerSettings, ServerSettings
from prompt_server import (
    JobResponse, JobsDependency, OutputSink, PromptRequest, PromptServer, create_server,
)
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import JobError
from tests.support import (
    TOKEN_ENV, ControlledRunner, failure, job_detail, local_client, make_server, submit, success,
)

if TYPE_CHECKING:
    from prompt_server.queue.runner.prompt_runner import Runner


async def echo_route(value: int) -> dict[str, object]:
    return {"success": True, "result": {"value": value}}


async def first_route(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
    job = await jobs.submit(agent="first", prompt=body.prompt)
    return JobResponse(success=True, result={"id": job.id})


async def second_route(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
    job = await jobs.submit(agent="second", prompt=body.prompt)
    return JobResponse(success=True, result={"id": job.id})


async def settled_job(client: AsyncClient, job_id: int, expected: str) -> dict[str, Any]:
    """Check the first terminal outcome rather than waiting past a job failure."""
    async with asyncio.timeout(3):
        while (job := await job_detail(client, job_id))["status"] not in {"DONE", "ERROR", "CANCELLED"}:
            await asyncio.sleep(0)
    assert job["status"] == expected, job
    return job


@pytest.mark.asyncio
async def test_fluent_routes_share_queue_and_retry_uses_the_original_agent() -> None:
    builtin, second = ControlledRunner(), ControlledRunner()
    failed = second.script("from other agent", error=RuntimeError("failed once"))
    failed.release()
    handled: list[tuple[str, str, Runner, OutputSink]] = []

    async def first_agent(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Use the configured runner with this attempt's output sink."""
        handled.append(("first", prompt, runner, emit))
        return await runner.run(f"first: {prompt}", emit=emit)

    async def second_agent(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Use a different implementation without calling the shared runner."""
        handled.append(("second", prompt, runner, emit))
        return await second.run(prompt, emit=emit)

    server = make_server(builtin)
    assert (
        server.agent("first", first_agent)
        .agent("second", second_agent)
        .POST("/alpha", first_route, status_code=202)
        .POST("/alias", first_route, status_code=202)
        .POST("/beta", second_route, status_code=202)
        .GET("/echo/{value}", echo_route)
        .DELETE("/echo/{value}", echo_route)
    ) is server
    assert handled == []

    async with local_client(server) as client:
        assert handled == []
        for route, text, terminal in [
            ("/prompt", "default", "DONE"), ("/alpha", "from alpha", "DONE"),
            ("/alias", "from alias", "DONE"), ("/beta", "from other agent", "ERROR"),
        ]:
            job = await submit(client, text, route)
            await settled_job(client, job["id"], terminal)
        retry = success(await client.post(f"/prompt/{job['id']}/retry"), 202)
        assert retry["id"] == job["id"]
        await settled_job(client, retry["id"], "DONE")
        assert success(await client.get("/echo/42")) == {"value": 42}
        assert success(await client.delete("/echo/43")) == {"value": 43}
        failure(await client.post("/alpha", headers={"Authorization": ""}, json={"prompt": "no"}), 401, "UNAUTHORIZED")
        bad_path = await client.get("/echo/not-an-integer")
        assert bad_path.status_code == 400 and bad_path.json()["success"] is False
    assert [(name, prompt) for name, prompt, _, _ in handled] == [
        ("first", "from alpha"), ("first", "from alias"),
        ("second", "from other agent"), ("second", "from other agent"),
    ]
    assert all(runner is builtin for _, _, runner, _ in handled)
    assert len({id(emit) for _, _, _, emit in handled}) == len(handled)
    assert builtin.calls == ["default", "first: from alpha", "first: from alias"]
    assert second.calls == ["from other agent", "from other agent"]


@pytest.mark.asyncio
async def test_handler_can_finish_without_using_the_runner_or_emitting() -> None:
    """The returned text is sufficient to complete a job."""
    shared_runner = ControlledRunner()

    async def final_only(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Return text without writing a preview or making a model call."""
        return f"final: {prompt}"

    server = make_server(shared_runner).agent("first", final_only).POST("/final", first_route, status_code=202)
    async with local_client(server) as client:
        prompt = "  original input\n"
        job = await submit(client, prompt, "/final")
        final = await settled_job(client, job["id"], "DONE")
        assert final["prompt"] == prompt
        assert final["response"] == f"final: {prompt}"
    assert shared_runner.calls == []


@pytest.mark.asyncio
async def test_unknown_agent_is_rejected_before_any_job_is_created() -> None:
    runner = ControlledRunner()
    server = make_server(runner).POST("/not-configured", second_route, status_code=202)
    async with local_client(server) as client:
        response = await client.post("/not-configured", json={"prompt": "unassigned"})
        assert response.status_code >= 400 and response.json()["success"] is False
        assert success(await client.get("/prompts"))["items"] == []
    assert runner.calls == []


@pytest.mark.asyncio
async def test_retry_cannot_reassign_job_if_original_agent_is_unregistered() -> None:
    store = MockStore()
    removed = await store.create("legacy work", agent="removed")
    attempt = await store.claim_next()
    assert attempt is not None
    assert await store.append_response(removed.id, attempt.enqueue_sequence, "keep this")
    assert await store.finish(
        removed.id, attempt.enqueue_sequence, error=JobError("RUNNER_FAILED", "failed earlier"),
    )
    runner = ControlledRunner()
    async with local_client(make_server(runner, store_factory=lambda: store)) as client:
        before = await job_detail(client, removed.id)
        assert before["status"] == "ERROR" and before["response"] == "keep this"
        failure(await client.post(f"/prompt/{removed.id}/retry"), 409, "AGENT_NOT_REGISTERED")
        assert await job_detail(client, removed.id) == before
    assert runner.calls == []


@pytest.mark.asyncio
async def test_startup_rejects_pending_work_for_missing_agent_without_mutating_it() -> None:
    store = MockStore()
    pending = await store.create("legacy work", agent="missing-worker")
    runner = ControlledRunner()
    with pytest.raises(ConfigurationError, match="missing-worker"):
        async with local_client(make_server(runner, store_factory=lambda: store)):
            pytest.fail("the app started with a pending job it could not route")
    assert runner.calls == []
    assert await store.get(pending.id) == pending


@pytest.mark.parametrize("kind", ["agent", "route"])
def test_duplicate_registrations_fail_before_serving(kind: str) -> None:
    async def agent(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        return prompt

    with pytest.raises((ConfigurationError, ValueError)):
        server = PromptServer(ServerSettings(bearer_token_env=TOKEN_ENV))
        if kind == "agent":
            server.agent("same", agent).agent("same", agent)
        else:
            server.GET("/same/{value}", echo_route).GET("/same/{value}", echo_route)
        server.build()


def test_synchronous_agent_factory_is_rejected_at_registration() -> None:
    """Make the changed registration contract fail clearly, before serving jobs."""
    def old_factory(context: object) -> ControlledRunner:
        return ControlledRunner()

    server = PromptServer(ServerSettings(bearer_token_env=TOKEN_ENV))
    with pytest.raises(ConfigurationError, match="async handler"):
        server.agent("factory", old_factory)


def test_build_does_not_listen_and_launch_passes_configured_address(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[FastAPI, str, int]] = []

    def serve(app: FastAPI, *, host: str, port: int, **options: object) -> None:
        calls.append((app, host, port))

    def fake_runner(settings: RunnerSettings, environment: Mapping[str, str]) -> ControlledRunner:
        return ControlledRunner()

    monkeypatch.setattr(uvicorn, "run", serve)
    settings = ServerSettings(bearer_token_env=TOKEN_ENV, host="127.0.0.2", port=8123)
    server = create_server(settings, runner_factory=fake_runner)
    assert isinstance(server.build(), FastAPI)
    assert calls == []
    server.launch()
    assert len(calls) == 1
    app, host, port = calls[0]
    assert isinstance(app, FastAPI) and (host, port) == (settings.host, settings.port)
