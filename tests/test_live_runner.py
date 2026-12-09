"""Run the same live server contract against explicitly selected providers."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys

import httpx
import pytest
import uvicorn
from fastapi import FastAPI

from prompt_server.server.config import RunnerSettings, ServerSettings
from prompt_server import PromptOutputEvent, create_server
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import JobStatus
from prompt_server.queue.prompt_output import print_output
from tests.support import AUTH, TOKEN_ENV, job_detail, local_client, submit

pytestmark = pytest.mark.asyncio


@pytest.fixture(params=[
    pytest.param("claude", id="sonnet", marks=[
        pytest.mark.live_sonnet,
        pytest.mark.skipif(
            os.environ.get("PROMPT_SERVER_LIVE_SONNET") != "1",
            reason="set PROMPT_SERVER_LIVE_SONNET=1 to qualify Sonnet",
        ),
    ]),
    pytest.param("codex", id="codex", marks=[
        pytest.mark.live_codex,
        pytest.mark.skipif(
            os.environ.get("PROMPT_SERVER_LIVE_CODEX") != "1",
            reason="set PROMPT_SERVER_LIVE_CODEX=1 to qualify Codex",
        ),
    ]),
])
def provider(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def tracked_cli(tmp_path: Path, provider: str, *, release_file: Path | None = None) -> tuple[ServerSettings, Path, Path]:
    """Record the child PID and then exec the genuine CLI with unchanged arguments."""
    command = shutil.which(provider)
    assert command, f"Live qualification requires {provider} on PATH."
    executable = Path(command).resolve()
    cwd = tmp_path / "workspace"
    cwd.mkdir()
    if provider == "codex":
        subprocess.run(["git", "init", "--quiet", "--template=", str(cwd)], check=True, timeout=5)
    pid_file = tmp_path / "runner.pid"
    wrapper = tmp_path / f"tracked-{provider}"
    gate = (
        "import time\n"
        f"while not Path({str(release_file)!r}).exists():\n"
        "    time.sleep(0.01)\n"
    ) if release_file is not None else ""
    wrapper.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        "from pathlib import Path\n"
        f"with Path({str(pid_file)!r}).open('ab', buffering=0) as pids:\n"
        "    pids.write(f'{os.getpid()}\\n'.encode('ascii'))\n"
        + gate
        + f"os.execv({str(executable)!r}, [{str(executable)!r}, *sys.argv[1:]])\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o700)
    settings = ServerSettings(
        bearer_token_env=TOKEN_ENV, shutdown_grace_ms=0,
        runner=RunnerSettings(provider=provider, command=str(wrapper), cwd=cwd, timeout_ms=90_000),
    )
    return settings, pid_file, executable


def assert_reaped(pid: int) -> None:
    """The terminal outcome must not be visible while the child still exists."""
    assert not Path(f"/proc/{pid}").exists(), f"Runner child {pid} was not reaped"
    with pytest.raises(ProcessLookupError):
        os.killpg(pid, 0)


async def test_live_stdout_final_result_and_cleanup(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], provider: str,
) -> None:
    settings, pid_file, _ = tracked_cli(tmp_path, provider)
    console: list[tuple[int, PromptOutputEvent]] = []

    async def capture_output(job_id: int, event: PromptOutputEvent) -> None:
        await print_output(job_id, event)
        console.append((job_id, event))

    server = create_server(settings, console_sink=capture_output)
    async with local_client(server) as client:
        accepted = await submit(client, "In one short plain-text sentence, say what color a clear daytime sky usually is.")
        assert accepted["status"] == "PENDING"
        async with asyncio.timeout(100):
            while (current := await job_detail(client, accepted["id"]))["status"] not in {"DONE", "ERROR"}:
                await asyncio.sleep(0.1)
        assert current["status"] == "DONE", current["error"]
        chunks = [event.chunk for job_id, event in console if job_id == accepted["id"] and event.stream == "stdout"]
        assert chunks and current["response"].strip()
        assert "".join(chunks) == current["response"]
        printed = capsys.readouterr().out
        assert f"[job {accepted['id']} stdout]" in printed
        assert all(chunk in printed for chunk in chunks)
        assert_reaped(int(pid_file.read_text(encoding="ascii")))


async def test_live_runner_is_reaped_after_shutdown(tmp_path: Path, provider: str) -> None:
    settings, pid_file, executable = tracked_cli(tmp_path, provider)
    store = MockStore()
    async with local_client(create_server(settings, store_factory=lambda: store)) as client:
        accepted = await submit(client, "Without using tools, write a plain-text list of 40 fictional fruit names.")
        pid = await wait_for_cli(client, accepted["id"], pid_file, executable)
        assert (await job_detail(client, accepted["id"]))["status"] == "PROCESSING"

    assert_reaped(pid)
    saved = await store.get(accepted["id"])
    assert saved is not None and saved.status is JobStatus.ERROR
    assert saved.error is not None and saved.error.code == "PROMPT_INTERRUPTED"


async def wait_for_cli(client: httpx.AsyncClient, job_id: int, pid_file: Path, executable: Path) -> int:
    async with asyncio.timeout(15):
        while True:
            try:
                pid = int(pid_file.read_text(encoding="ascii"))
                if running_cli(pid, executable):
                    return pid
            except (FileNotFoundError, ValueError):
                pass
            current = await job_detail(client, job_id)
            assert current["status"] in {"PENDING", "PROCESSING"}, current["error"]
            await asyncio.sleep(0.01)


async def test_live_runner_deadline_reaps_the_process(tmp_path: Path, provider: str) -> None:
    settings, pid_file, executable = tracked_cli(tmp_path, provider)
    settings = replace(settings, runner=replace(settings.runner, timeout_ms=2_000))
    async with local_client(create_server(settings)) as client:
        job_id = (await submit(client, "Without tools, name a familiar kind of tree."))["id"]
        pid = await wait_for_cli(client, job_id, pid_file, executable)
        assert os.getpgid(pid) == pid  # Only stop the isolated process created by the test.
        os.kill(pid, signal.SIGSTOP)
        async with asyncio.timeout(8):
            while (current := await job_detail(client, job_id))["status"] == "PROCESSING":
                await asyncio.sleep(0.05)
        assert current["status"] == "ERROR" and current["error"]["code"] == "RUNNER_FAILED"
        assert_reaped(pid)
        assert pid_file.read_text(encoding="ascii").splitlines() == [str(pid)]


@asynccontextmanager
async def loopback_client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """Use a real local HTTP connection and an ephemeral listening port."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning", timeout_graceful_shutdown=1))
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if serving.done():
                        await serving
                        pytest.fail("Local SSE server exited during startup.")
                    await asyncio.sleep(0.01)
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", headers=AUTH, trust_env=False, timeout=25,
            ) as client:
                yield client
        finally:
            server.should_exit = True
            await asyncio.wait_for(serving, timeout=8)


async def test_live_sse_delivers_stdout_and_terminal_state(tmp_path: Path, provider: str) -> None:
    release = tmp_path / "start-runner"
    settings, pid_file, _ = tracked_cli(tmp_path, provider, release_file=release)
    async with loopback_client(create_server(settings).build()) as client:
        job = await submit(
            client, "Without tools, name three familiar trees and describe each in one short plain-text sentence.",
        )
        job_id = job["id"]
        async with client.stream("GET", f"/prompt/{job_id}/events") as response:
            async with asyncio.timeout(100):
                lines = await initial_snapshot(response, job_id)
                release.touch()
                await final_sse_response(client, job_id, lines)
        assert_reaped(int(pid_file.read_text(encoding="ascii")))


async def initial_snapshot(response: httpx.Response, job_id: int) -> AsyncIterator[str]:
    assert response.status_code == 200
    assert response.headers["Content-Type"].startswith("text/event-stream")
    lines = response.aiter_lines()
    assert await anext(lines) == "event: snapshot"
    snapshot = json.loads((await anext(lines)).removeprefix("data: "))
    assert snapshot["id"] == job_id
    assert snapshot["status"] in {"PENDING", "PROCESSING"} and snapshot["response"] == ""
    assert await anext(lines) == ""
    return lines


async def final_sse_response(client: httpx.AsyncClient, job_id: int, lines: AsyncIterator[str]) -> str:
    streamed: list[str] = []
    terminal = None
    async for line in lines:
        if not line or line.startswith(":"):
            continue
        assert terminal is None, "The server sent another event after terminal status."
        assert line.startswith("event: ")
        event_name = line.removeprefix("event: ")
        data = json.loads((await anext(lines)).removeprefix("data: "))
        assert data["id"] == job_id
        if event_name == "output":
            assert data["stream"] == "stdout" and data["chunk"]
            streamed.append(data["chunk"])
            assert (await job_detail(client, job_id))["response"].startswith("".join(streamed))
        else:
            assert event_name == "status", event_name
            if data["status"] != "PROCESSING":
                assert data["status"] == "DONE", data
                terminal = data
    final = await job_detail(client, job_id)
    assert terminal is not None and streamed and final["status"] == "DONE"
    assert final["response"].strip()
    assert terminal["response"] == final["response"] == "".join(streamed)
    return final["response"]


def running_cli(pid: int, executable: Path) -> bool:
    try:
        command = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0", 2)
    except FileNotFoundError:
        return False
    return os.fsencode(executable) in command[:2]


async def test_live_concurrency_isolates_overlapping_sse_jobs(tmp_path: Path, provider: str) -> None:
    release = tmp_path / "start-both"
    settings, pid_file, executable = tracked_cli(tmp_path, provider, release_file=release)
    async with loopback_client(create_server(replace(settings, max_concurrent_jobs=2)).build()) as client:
        first = await submit(client, "Without tools, explain how a rainbow forms in eight short plain-text sentences.")
        second = await submit(client, "Without tools, explain how a piano makes sound in eight short plain-text sentences.")
        a, b = first["id"], second["id"]
        async with (
            client.stream("GET", f"/prompt/{a}/events") as first_stream,
            client.stream("GET", f"/prompt/{b}/events") as second_stream,
        ):
            async with asyncio.timeout(100):
                a_lines = await initial_snapshot(first_stream, a)
                b_lines = await initial_snapshot(second_stream, b)
                async with asyncio.timeout(15):
                    while True:
                        recorded = pid_file.read_text(encoding="ascii") if pid_file.exists() else ""
                        pids = [int(item) for item in recorded.splitlines()]
                        if len(pids) == 2:
                            assert len(set(pids)) == 2
                            break
                        await asyncio.sleep(0.01)
                    assert all(job["status"] == "PROCESSING" for job in await asyncio.gather(
                        job_detail(client, a), job_detail(client, b),
                    ))
                    release.touch()
                    # Observe both actual CLI processes, not just the gated wrappers.
                    while not all(running_cli(pid, executable) for pid in pids):
                        await asyncio.sleep(0.01)
                a_result, b_result = await asyncio.gather(
                    final_sse_response(client, a, a_lines), final_sse_response(client, b, b_lines),
                )
        assert a_result != b_result
        for pid in pids:
            assert_reaped(pid)
