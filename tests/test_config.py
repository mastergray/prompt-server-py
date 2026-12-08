"""Startup configuration, CLI wiring, and environment isolation."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

import pytest

from prompt_server.server import cli
from prompt_server.server.config import ConfigurationError, RunnerSettings, ServerSettings, load_settings
from prompt_server.server import create_server
from prompt_server.storage.store import MemoryPromptStore
from tests.support import AUTH, TOKEN, TOKEN_ENV, ControlledRunner, local_client, success


def config_file(tmp_path: Path, payload: object) -> Path:
    config = tmp_path / "server.json"
    config.write_text(json.dumps(payload), encoding="utf-8")
    return config


def test_json_defaults_and_relative_working_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
    base = tmp_path / "config"
    base.mkdir()
    (base / "work").mkdir()
    path = config_file(base, {
        "bearer_token_env": TOKEN_ENV,
        "runner": {"provider": "claude", "model": "sonnet", "cwd": "work"},
    })
    monkeypatch.chdir(tmp_path)
    settings = load_settings(path)
    assert settings.runner.cwd == base / "work"
    assert (settings.runner.provider, settings.runner.model) == ("claude", "sonnet")
    assert (settings.host, settings.port, settings.store_backend) == ("127.0.0.1", 8000, "memory")
    assert (settings.max_body_bytes, settings.max_prompt_bytes) == (1_048_576, 65_536)
    assert (settings.runner.timeout_ms, settings.runner.max_buffer_bytes) == (600_000, 1_048_576)
    assert settings.shutdown_grace_ms == 10_000


def test_codex_configuration_uses_the_cli_default_model_and_correct_command(tmp_path: Path) -> None:
    path = config_file(tmp_path, {"bearer_token_env": TOKEN_ENV, "runner": {"provider": "codex"}})
    settings = load_settings(path)
    assert settings.runner.provider == settings.runner.command == "codex"
    assert settings.runner.model is None
    assert RunnerSettings(provider="codex") == settings.runner


def test_runner_defaults_to_claude_sonnet_when_omitted(tmp_path: Path) -> None:
    """The credential-free mock is opt-in and must not replace the default."""
    runner = load_settings(config_file(tmp_path, {"bearer_token_env": TOKEN_ENV})).runner
    assert (runner.provider, runner.model, runner.command) == ("claude", "sonnet", "claude")


def test_codex_can_select_an_explicit_model_and_command(tmp_path: Path) -> None:
    path = config_file(tmp_path, {
        "bearer_token_env": TOKEN_ENV, "runner": {"provider": "codex", "model": "configured-model", "command": "/bin/cli"},
    })
    runner = load_settings(path).runner
    assert (runner.provider, runner.model, runner.command) == ("codex", "configured-model", "/bin/cli")


@pytest.mark.parametrize("contents", [b"{", b"\xff", b"[]", b"null"])
def test_rejects_invalid_json_files(tmp_path: Path, contents: bytes) -> None:
    path = tmp_path / "server.json"
    path.write_bytes(contents)
    with pytest.raises(ConfigurationError):
        load_settings(path)


@pytest.mark.parametrize("invalid", [
    {"bearer_token_env": ""},
    {"bearer_token_env": 123},
    {"bearer_token": "not-a-config-field"},
    {"store": {"backend": "sqlite"}},
    {"store": {"backend": "unknown"}},
    {"port": 65_536},
    {"port": True},
    {"shutdown_grace_ms": -1},
    {"runner": []},
    {"runner": {"provider": "unknown"}},
])
def test_rejects_invalid_startup_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, invalid: dict[str, object],
) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
    path = config_file(tmp_path, {"bearer_token_env": TOKEN_ENV, **invalid})
    with pytest.raises(ConfigurationError):
        load_settings(path)


def test_requires_bearer_environment_name_in_json(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError):
        load_settings(config_file(tmp_path, {}))


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, "", " \t"])
async def test_missing_or_blank_token_fails_before_initializing_store(
    monkeypatch: pytest.MonkeyPatch, value: str | None,
) -> None:
    if value is None:
        monkeypatch.delenv(TOKEN_ENV, raising=False)
    else:
        monkeypatch.setenv(TOKEN_ENV, value)

    def unused_store() -> MemoryPromptStore:
        pytest.fail("startup initialized the store before validating the token")

    with pytest.raises(ConfigurationError):
        server = create_server(ServerSettings(bearer_token_env=TOKEN_ENV), store_factory=unused_store)
        async with local_client(server):
            pytest.fail("startup accepted a missing or blank token")


@pytest.mark.asyncio
@pytest.mark.parametrize("explicit", [{}, {TOKEN_ENV: "must-not-leak", "RUNNER_ONLY": "keep"}])
async def test_runner_environment_is_sanitized_and_token_is_read_at_startup(
    monkeypatch: pytest.MonkeyPatch, explicit: dict[str, str],
) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
    monkeypatch.setenv("INHERITED_RUNNER_SETTING", "keep")
    captured: list[dict[str, str]] = []

    def runner_factory(settings: RunnerSettings, environment: Mapping[str, str]) -> ControlledRunner:
        captured.append(dict(environment))
        return ControlledRunner()

    server = create_server(
        ServerSettings(bearer_token_env=TOKEN_ENV, runner=RunnerSettings(environment=explicit)),
        runner_factory=runner_factory,
    )
    async with local_client(server) as client:
        assert len(captured) == 1
        assert TOKEN_ENV not in captured[0]
        if explicit:
            assert captured[0]["RUNNER_ONLY"] == "keep"
        else:
            assert captured[0]["INHERITED_RUNNER_SETTING"] == "keep"
        monkeypatch.setenv(TOKEN_ENV, "rotated-without-restart")
        success(await client.get("/prompts", headers=AUTH))
        rejected = await client.get("/prompts", headers={"Authorization": "Bearer rotated-without-restart"})
        assert rejected.status_code == 401


def test_cli_loads_named_config_once_and_launches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = config_file(tmp_path, {"bearer_token_env": TOKEN_ENV})
    settings = ServerSettings(bearer_token_env=TOKEN_ENV)
    calls: list[object] = []

    class Stub:
        """Record CLI dispatch without opening a network socket."""

        def launch(self) -> None:
            """Record that the CLI reached the launch step."""
            calls.append("launch")

    def fake_load(arg: Path) -> ServerSettings:
        calls.append(Path(arg))
        return settings

    def fake_create(arg: ServerSettings) -> Stub:
        calls.append(arg)
        return Stub()

    monkeypatch.setattr(cli, "load_settings", fake_load)
    monkeypatch.setattr(cli, "create_server", fake_create)
    cli.main(["--config", str(path)])
    assert calls == [path, settings, "launch"]


@pytest.mark.parametrize("argv", [[], ["--config"], ["--config", "server.json", "--token", "forbidden"]])
def test_cli_requires_config_and_has_no_direct_token_option(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main(argv)
    assert exit_info.value.code == 2
