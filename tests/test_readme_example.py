"""Check the runnable README extension without calling a provider."""

from collections.abc import Mapping

import pytest

from examples.summary_server import build_summary_server
from prompt_server import RunnerSettings, ServerSettings
from tests.support import (
    TOKEN_ENV, ControlledRunner, failure, local_client, submit, success, until_status,
)


@pytest.mark.asyncio
async def test_documented_routes_share_the_queue_but_select_different_agents() -> None:
    runner = ControlledRunner()

    def fake_runner(settings: RunnerSettings, environment: Mapping[str, str]) -> ControlledRunner:
        return runner

    server = build_summary_server(
        ServerSettings(bearer_token_env=TOKEN_ENV, shutdown_grace_ms=0),
        runner_factory=fake_runner,
    )
    text = "The database keeps queued work across restarts."
    async with local_client(server) as client:
        info = success(await client.get("/summary-info"))
        assert info == {"agent": "summary", "submission_route": "/summaries"}
        failure(
            await client.get("/summary-info", headers={"Authorization": "Bearer wrong"}),
            401, "UNAUTHORIZED",
        )
        summary = await submit(client, text, "/summaries")
        original = await submit(client, text)
        assert summary["prompt"] == original["prompt"] == text
        completed = await until_status(client, summary["id"], "DONE")
        plain = await until_status(client, original["id"], "DONE")
        assert completed["response"].startswith("Summarize the following text")
        assert completed["response"].endswith(text)
        assert plain["response"] == text
    assert runner.calls == [completed["response"], text]
