"""Milestone 1B qualification of the real Claude CLI through the HTTP app."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import shutil
import sys

import pytest

from prompt_server.config import RunnerSettings, ServerSettings
from prompt_server.server import OutputEvent, create_server
from prompt_server.store import JobStatus, MemoryPromptStore
from prompt_server.worker import print_output
from tests.support import TOKEN_ENV, job_detail, local_client, submit

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.live_sonnet,
    pytest.mark.skipif(
        os.environ.get("PROMPT_SERVER_LIVE_SONNET") != "1",
        reason="set PROMPT_SERVER_LIVE_SONNET=1 to run the live Sonnet qualification",
    ),
]


def tracked_cli(tmp_path: Path) -> tuple[ServerSettings, Path, Path]:
    """Record the child PID and then exec the genuine CLI with unchanged arguments."""
    command = shutil.which("claude")
    assert command, "Live Sonnet qualification requires Claude Code on PATH."
    executable = Path(command).resolve()
    pid_file = tmp_path / "runner.pid"
    wrapper = tmp_path / "tracked-claude"
    wrapper.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        "from pathlib import Path\n"
        f"Path({str(pid_file)!r}).write_text(str(os.getpid()), encoding='ascii')\n"
        f"os.execv({str(executable)!r}, [{str(executable)!r}, *sys.argv[1:]])\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o700)
    settings = ServerSettings(
        bearer_token_env=TOKEN_ENV, shutdown_grace_ms=0,
        runner=RunnerSettings(command=str(wrapper), cwd=tmp_path, timeout_ms=90_000),
    )
    return settings, pid_file, executable


def assert_reaped(pid: int) -> None:
    """The terminal outcome must not be visible while the child still exists."""
    assert not Path(f"/proc/{pid}").exists(), f"Claude child {pid} was not reaped"
    with pytest.raises(ProcessLookupError):
        os.killpg(pid, 0)


async def test_live_sonnet_stdout_final_result_and_cleanup(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    settings, pid_file, _ = tracked_cli(tmp_path)
    console: list[tuple[int, OutputEvent]] = []

    async def capture_output(job_id: int, event: OutputEvent) -> None:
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


async def test_live_sonnet_runner_is_reaped_after_shutdown(tmp_path: Path) -> None:
    settings, pid_file, executable = tracked_cli(tmp_path)
    store = MemoryPromptStore()
    async with local_client(create_server(settings, store_factory=lambda: store)) as client:
        accepted = await submit(client, "Without using tools, write a plain-text list of 40 fictional fruit names.")
        async with asyncio.timeout(15):
            while True:
                try:
                    pid = int(pid_file.read_text(encoding="ascii"))
                    command = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0", 2)
                    if os.fsencode(executable) in command[:2]:
                        break
                except (FileNotFoundError, ValueError):
                    pass
                current = await job_detail(client, accepted["id"])
                assert current["status"] in {"PENDING", "PROCESSING"}, current["error"]
                await asyncio.sleep(0.01)
        assert (await job_detail(client, accepted["id"]))["status"] == "PROCESSING"

    assert_reaped(pid)
    saved = await store.get(accepted["id"])
    assert saved is not None and saved.status is JobStatus.ERROR
    assert saved.error is not None and saved.error.code == "PROMPT_INTERRUPTED"
