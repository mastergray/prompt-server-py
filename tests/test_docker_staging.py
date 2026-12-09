"""Verify durable work across real container replacement with an isolated volume."""

from __future__ import annotations

from collections.abc import Iterator
import os
from pathlib import Path
import subprocess
import time
from typing import Any
from uuid import uuid4

import httpx
import pytest

from tests.support import success

pytestmark = [
    pytest.mark.docker_staging,
    pytest.mark.skipif(
        os.environ.get("PROMPT_SERVER_DOCKER_STAGING") != "1",
        reason="set PROMPT_SERVER_DOCKER_STAGING=1 to run Compose restart staging",
    ),
]

ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = ROOT / "compose.staging.yml"
AUTH = {"Authorization": "Bearer local-staging-token"}
DATABASE = "/var/lib/prompt-server/jobs.db"


class Compose:
    """Scope every operation to a fresh staging project."""

    def __init__(self) -> None:
        """Create a project name that is isolated from other Compose stacks."""
        self._args = [
            "docker", "compose", "--file", str(COMPOSE_FILE), "--project-name", f"prompt-staging-{uuid4().hex[:12]}",
        ]

    def call(self, *args: str, timeout: int = 45) -> str:
        """Run a Compose command against this project and return its stdout."""
        completed = subprocess.run(
            [*self._args, *args], cwd=ROOT, capture_output=True, text=True, timeout=timeout, check=False,
        )
        assert completed.returncode == 0, "\n".join((completed.stdout, completed.stderr))
        return completed.stdout.strip()

    def container(self) -> str:
        """Read the running server container ID for replacement checks."""
        container = self.call("ps", "--quiet", "server")
        assert container
        return container

    def wait_until_ready(self) -> str:
        """Wait until the authenticated HTTP API responds on its loopback port."""
        published = self.call("port", "server", "8000")
        assert published.startswith("127.0.0.1:"), published
        base_url = f"http://{published}"
        with httpx.Client(base_url=base_url, headers=AUTH, timeout=1, trust_env=False) as client:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                try:
                    if client.get("/prompts").status_code == 200:
                        return base_url
                except httpx.TransportError:
                    pass
                time.sleep(0.1)
        pytest.fail(self.call("logs", "--no-color", "server"))

    def saved_status_while_stopped(self, job_id: int) -> str:
        """Inspect the persisted job without triggering startup recovery."""
        code = (
            "import asyncio, sys; "
            "from pathlib import Path; "
            "from prompt_server.storage.sqlite import SQLitePromptStore\n"
            "async def inspect():\n"
            "    async with SQLitePromptStore(Path(sys.argv[1])) as store:\n"
            "        job = await store.get(int(sys.argv[2]))\n"
            "        print(job.status_label)\n"
            "asyncio.run(inspect())\n"
        )
        return self.call(
            "run", "--no-deps", "--rm", "-T", "--entrypoint", "python",
            "server", "-c", code, DATABASE, str(job_id),
        )


@pytest.fixture
def staging() -> Iterator[Compose]:
    assert COMPOSE_FILE.is_file(), "Milestone 2 requires a Compose staging configuration."
    compose = Compose()
    try:
        compose.call("up", "--build", "--detach", "server", timeout=480)
        yield compose
    finally:
        # This volume belongs exclusively to the randomly named test project.
        compose.call("down", "--volumes", "--remove-orphans")


def submit(client: httpx.Client, text: str) -> dict[str, Any]:
    return success(client.post("/prompt", json={"prompt": text}), 202)


def detail(client: httpx.Client, job_id: int) -> dict[str, Any]:
    return success(client.get(f"/prompt/{job_id}"))


def wait_job(
    client: httpx.Client, job_id: int, status: str, *, response: str | None = None,
) -> dict[str, Any]:
    deadline = time.monotonic() + 15
    state = detail(client, job_id)
    while time.monotonic() < deadline:
        if state["status"] == status and (response is None or state["response"] == response):
            return state
        if state["status"] in {"ERROR", "DONE", "CANCELLED"} and state["status"] != status:
            break
        time.sleep(0.05)
        state = detail(client, job_id)
    pytest.fail(f"Job {job_id} did not reach {status}: {state}")


@pytest.mark.parametrize("graceful", [True, False], ids=["graceful", "abrupt"])
def test_container_replacement_preserves_jobs_and_recovers_interruption(staging: Compose, graceful: bool) -> None:
    original_container = staging.container()
    with httpx.Client(base_url=staging.wait_until_ready(), headers=AUTH, trust_env=False) as client:
        completed = submit(client, "already done")
        expected_result = wait_job(client, completed["id"], "DONE")
        interrupted = submit(client, "hold: interrupted")
        wait_job(client, interrupted["id"], "PROCESSING", response="saved partial\n")
        first = submit(client, "gate: first pending")
        second = submit(client, "second pending")
        assert first["status"] == second["status"] == "PENDING"

    if graceful:
        staging.call("stop", "--timeout", "8", "server")
    else:
        staging.call("kill", "--signal", "SIGKILL", "server")
    assert staging.saved_status_while_stopped(interrupted["id"]) == ("ERROR" if graceful else "PROCESSING")
    staging.call("rm", "--force", "server")
    staging.call("up", "--detach", "--no-build", "server")
    assert staging.container() != original_container

    with httpx.Client(base_url=staging.wait_until_ready(), headers=AUTH, trust_env=False) as client:
        assert detail(client, completed["id"]) == expected_result
        restored = wait_job(client, interrupted["id"], "ERROR", response="saved partial\n")
        assert restored["error"]["code"] == "PROMPT_INTERRUPTED"
        wait_job(client, first["id"], "PROCESSING")
        assert detail(client, second["id"])["status"] == "PENDING"
        late = submit(client, "after replacement")
        assert late["id"] > second["id"]
        staging.call(
            "exec", "-T", "server", "python", "-c",
            "from pathlib import Path; Path('/tmp/release-first-pending').touch()",
        )
        first_done = wait_job(client, first["id"], "DONE")
        second_done = wait_job(client, second["id"], "DONE")
        late_done = wait_job(client, late["id"], "DONE")
        assert first_done["started_at"] <= second_done["started_at"] <= late_done["started_at"]
        assert detail(client, interrupted["id"]) == restored
