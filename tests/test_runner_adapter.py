"""Offline checks of the pinned runner via a local executable, not a provider."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from prompt_server.server.config import RunnerSettings, ServerSettings
from prompt_server.server import create_server
from tests.support import TOKEN_ENV, local_client, submit, until_status

pytestmark = pytest.mark.asyncio


def write_cli(tmp_path: Path, program: str, *, provider: str) -> dict[str, str]:
    executable = tmp_path / provider
    executable.write_text(f"#!{sys.executable}\n{program}\n", encoding="utf-8")
    executable.chmod(0o700)
    return {"PATH": str(tmp_path), TOKEN_ENV: "explicit token value to scrub"}


@pytest.mark.parametrize("provider", ["claude", "codex"])
async def test_real_adapter_passes_literal_prompt_sets_cwd_and_scrubs_child_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: str,
) -> None:
    profile = (
        'assert sys.argv[1:-2] == ["--safe-mode", "--print", "--output-format", "text", "--model", "sonnet"]'
        if provider == "claude" else
        'assert sys.argv[1:-2] == ["exec", "--ephemeral", "--sandbox", "read-only", "--color", "never"]'
    )
    environment = write_cli(tmp_path, f"""
import os
import sys

assert {TOKEN_ENV!r} not in os.environ
assert sys.argv[-2] == "--"
{profile}
print(os.getcwd())
print(sys.argv[-1], end="")
""", provider=provider)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ.get("PATH", ""))
    settings = ServerSettings(
        bearer_token_env=TOKEN_ENV, runner=RunnerSettings(provider=provider, cwd=tmp_path, environment=environment),
        shutdown_grace_ms=0,
    )
    async with local_client(create_server(settings)) as client:
        original = "--not-an-option café"
        job = await submit(client, original)
        complete = await until_status(client, job["id"], "DONE")
        assert complete["response"] == f"{tmp_path}\n{original}"


@pytest.mark.parametrize("provider", ["claude", "codex"])
async def test_real_adapter_applies_deadline_and_preserves_saved_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: str,
) -> None:
    environment = write_cli(tmp_path, """
import time
print("before deadline", flush=True)
time.sleep(20)
""", provider=provider)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ.get("PATH", ""))
    settings = ServerSettings(
        bearer_token_env=TOKEN_ENV,
        runner=RunnerSettings(provider=provider, environment=environment, timeout_ms=1_000),
        shutdown_grace_ms=0,
    )
    async with local_client(create_server(settings)) as client:
        job = await submit(client, "timeout")
        failed = await until_status(client, job["id"], "ERROR")
        assert failed["error"]["code"] == "RUNNER_FAILED"
        assert failed["response"] == "before deadline\n"


@pytest.mark.parametrize("pipe", ["stdout", "stderr"])
@pytest.mark.parametrize("provider", ["claude", "codex"])
async def test_real_adapter_enforces_capture_limit_on_each_pipe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pipe: str, provider: str,
) -> None:
    environment = write_cli(tmp_path, f"""
import sys
sys.{pipe}.write("x" * 100)
sys.{pipe}.flush()
""", provider=provider)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ.get("PATH", ""))
    settings = ServerSettings(
        bearer_token_env=TOKEN_ENV,
        runner=RunnerSettings(provider=provider, environment=environment, max_buffer_bytes=16),
        shutdown_grace_ms=0,
    )
    async with local_client(create_server(settings)) as client:
        job = await submit(client, "overflow")
        failed = await until_status(client, job["id"], "ERROR")
        assert failed["error"]["code"] == "RUNNER_FAILED"
        assert len(failed["response"].encode()) <= 16
        if pipe == "stderr":
            assert failed["response"] == ""
