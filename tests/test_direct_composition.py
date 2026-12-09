"""Accept configured dependencies without asking the app to construct them."""

from __future__ import annotations

from pathlib import Path

import pytest

import prompt_server
from prompt_server import OutputSink, Runner, RunnerSettings, ServerSettings, create_server
from prompt_server.server.config import ConfigurationError
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import PromptStore
from tests.support import TOKEN_ENV, ControlledRunner, local_client, submit, until_status
from tests.test_composition import first_route
from tests.test_store_lifecycle import RecordingStore


@pytest.mark.asyncio
async def test_configured_instances_are_used_as_supplied(tmp_path: Path) -> None:
    """Use the caller's instances rather than initializing the legacy profiles."""
    unused_path = tmp_path / "not-created.db"
    settings = ServerSettings(
        bearer_token_env=TOKEN_ENV, store_backend="sqlite", store_path=unused_path,
        runner=RunnerSettings(provider="mock"),
    )
    shared_store, shared_runner = RecordingStore(), ControlledRunner()
    seen: list[Runner] = []

    async def handler(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Run a custom route against the same injected runner as the built-in route."""
        seen.append(runner)
        return await runner.run(f"custom: {prompt}", emit=emit)

    server = (
        create_server(settings, store=shared_store, runner=shared_runner)
        .agent("first", handler)
        .POST("/custom", first_route, status_code=202)
    )
    server.build()
    assert shared_store.calls == []
    assert shared_runner.calls == []
    async with local_client(server) as client:
        for route, expected in (("/prompt", "example"), ("/custom", "custom: example")):
            job = await submit(client, "example", route)
            assert (await until_status(client, job["id"], "DONE"))["response"] == expected
            saved = await shared_store.get(job["id"])
            assert saved is not None and saved.response == expected
    assert seen == [shared_runner]
    assert shared_runner.calls == ["example", "custom: example"]
    assert shared_store.calls[0] == "start" and shared_store.calls[-1] == "close"
    assert not unused_path.exists()


@pytest.mark.asyncio
async def test_direct_composition_defaults_to_mock_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """Omitting a store still gives the queue a real in-memory job store."""
    assert prompt_server.MockStore is MockStore
    assert prompt_server.PromptStore is PromptStore
    started: list[MockStore] = []
    start = MockStore.start

    async def observe_start(store: MockStore) -> None:
        """Record the selected default through its normal lifecycle hook."""
        await start(store)
        started.append(store)

    monkeypatch.setattr(MockStore, "start", observe_start)
    settings = ServerSettings(bearer_token_env=TOKEN_ENV)
    async with local_client(create_server(settings, runner=ControlledRunner())) as client:
        job = await submit(client, "test memory")
        await until_status(client, job["id"], "DONE")
    assert len(started) == 1
    assert await started[0].get(job["id"]) is not None


def test_instance_and_its_legacy_factory_cannot_both_be_supplied() -> None:
    """Reject ambiguous wiring rather than silently ignoring one dependency."""
    settings = ServerSettings(bearer_token_env=TOKEN_ENV)
    with pytest.raises(ConfigurationError, match="store.*store_factory"):
        create_server(settings, store=MockStore(), store_factory=MockStore)
    with pytest.raises(ConfigurationError, match="runner.*runner_factory"):
        create_server(settings, runner=ControlledRunner(), runner_factory=lambda *_: ControlledRunner())
