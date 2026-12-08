"""Acceptance of the opt-in mock profile through real job and SSE routes."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from json import loads
from pathlib import Path
import subprocess
from typing import TYPE_CHECKING

import pytest

from prompt_server import JobResponse, JobsDependency, OutputSink, PromptRequest, create_server, serialize_job
from prompt_server.server.config import load_settings
from prompt_server.storage.store import MemoryPromptStore
from tests.support import TOKEN_ENV, job_detail, submit, wait
from tests.test_config import config_file
from tests.test_sse import Stream, local_server, subscribe

if TYPE_CHECKING:
    from prompt_server.queue.runner.prompt_runner import Runner


async def read_mock_result(stream: Stream, job_id: int) -> tuple[list[str], str]:
    """Read every live chunk and the final result from an already open stream."""
    assert await stream.event("status") == {"id": job_id, "status": "PROCESSING"}
    chunks: list[str] = []
    while (frame := await stream.frame()) is not None:
        name, payload = frame.decode("utf-8").splitlines()[:2]
        data = loads(payload.removeprefix("data: "))
        assert data["id"] == job_id
        if name == "event: status":
            assert data["status"] == "DONE"
            assert chunks and data["response"].strip()
            assert await stream.frame() is None
            return chunks, data["response"]
        assert name == "event: output"
        assert data["stream"] == "stdout" and data["chunk"]
        chunks.append(data["chunk"])
    pytest.fail("The mock stream closed without a final job result.")


@pytest.mark.asyncio
async def test_mock_json_profile_streams_and_saves_repeatable_output_without_a_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise normal configured runner selection, not an injected fake."""
    path = config_file(tmp_path, {
        "bearer_token_env": TOKEN_ENV,
        "shutdown_grace_ms": 0,
        "runner": {"provider": "mock", "environment": {"PATH": str(tmp_path)}},
    })
    settings = load_settings(path)
    for name in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN", "OPENAI_API_KEY", "CODEX_API_KEY"):
        monkeypatch.delenv(name, raising=False)

    process_attempts: list[object] = []

    def unexpected_process(*args: object, **kwargs: object) -> None:
        """Record and reject any attempt to launch a provider CLI."""
        process_attempts.append(args)
        raise AssertionError("The local mock tried to start a subprocess.")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", unexpected_process)
    monkeypatch.setattr(subprocess, "Popen", unexpected_process)

    class ObservedStore(MemoryPromptStore):
        """Record chunks only after the real store accepts them."""

        def __init__(self) -> None:
            super().__init__()
            self.committed_chunks: dict[int, list[str]] = defaultdict(list)

        async def append_response(self, job_id: int, attempt: int, chunk: str) -> bool:
            saved = await super().append_response(job_id, attempt, chunk)
            if saved:
                self.committed_chunks[job_id].append(chunk)
            return saved

    store = ObservedStore()
    blocked, release = asyncio.Event(), asyncio.Event()

    async def blocker(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Hold the sole slot so both SSE clients can subscribe before their jobs run."""
        blocked.set()
        await wait(release)
        return prompt

    async def submit_blocker(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
        job = await jobs.submit(agent="blocker", prompt=body.prompt)
        return JobResponse(success=True, result=serialize_job(job))

    server = (
        create_server(settings, store_factory=lambda: store)
        .agent("blocker", blocker)
        .POST("/blocker", submit_blocker, status_code=202)
    )
    async with local_server(server) as (app, client):
        await submit(client, "hold the slot", "/blocker")
        await wait(blocked)
        prompt = "Repeat this offline prompt."
        first, second = [(await submit(client, prompt))["id"] for _ in range(2)]
        async with subscribe(app, first) as first_stream, subscribe(app, second) as second_stream:
            assert (await first_stream.event("snapshot"))["status"] == "PENDING"
            assert (await second_stream.event("snapshot"))["status"] == "PENDING"
            release.set()
            a, b = await asyncio.gather(
                read_mock_result(first_stream, first), read_mock_result(second_stream, second),
            )

        assert a == b
        for job_id, (chunks, result) in ((first, a), (second, b)):
            assert store.committed_chunks[job_id] == chunks
            assert (await job_detail(client, job_id))["response"] == result
            job = await store.get(job_id)
            assert job is not None and job.agent == "prompt"
    assert process_attempts == []
