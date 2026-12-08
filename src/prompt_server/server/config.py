"""Startup configuration for the local Prompt Server."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast


class ConfigurationError(ValueError):
    """Startup cannot proceed with the supplied settings."""


@dataclass(frozen=True, slots=True)
class RunnerSettings:
    """Startup options for the one runner profile shared by registered agents."""

    provider: str = "claude"
    model: str | None = None
    cwd: Path | None = None
    environment: Mapping[str, str] = field(default_factory=dict)
    timeout_ms: int = 600_000
    max_buffer_bytes: int = 1_048_576
    command: str | None = None

    def __post_init__(self) -> None:
        """Fill in provider defaults without overriding explicit command or model settings."""
        # Apply the same provider defaults to JSON and programmatic settings.
        # Leaving the Codex model unset lets the Codex CLI resolve it.
        if self.command is None and self.provider != "mock":
            object.__setattr__(self, "command", self.provider)
        if self.model is None and self.provider == "claude":
            object.__setattr__(self, "model", "sonnet")


@dataclass(frozen=True, slots=True)
class ServerSettings:
    """The HTTP, storage, and dispatch settings for one server process."""

    bearer_token_env: str
    runner: RunnerSettings = field(default_factory=RunnerSettings)
    host: str = "127.0.0.1"
    port: int = 8000
    store_backend: str = "memory"
    shutdown_grace_ms: int = 10_000
    max_body_bytes: int = 1_048_576
    max_prompt_bytes: int = 65_536
    store_path: Path | None = None
    max_concurrent_jobs: int = 1


def load_settings(path: Path) -> ServerSettings:
    """Read and validate a startup JSON file."""
    try:
        payload: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ConfigurationError("Cannot read the server configuration as UTF-8 JSON.") from exc

    cfg = _fields(payload, "config", {
        "bearer_token_env", "host", "port", "store", "runner",
        "shutdown_grace_ms", "max_body_bytes", "max_prompt_bytes", "max_concurrent_jobs",
    })
    store = _fields(cfg.get("store", {}), "store", {"backend", "path"})
    runner = _fields(cfg.get("runner", {}), "runner", {
        "provider", "model", "command", "cwd", "environment", "timeout_ms", "max_buffer_bytes",
    })
    # Resource paths in a config file follow the file, not the working
    # directory of the shell that launched the server.
    cwd = (path.absolute().parent / _text(runner["cwd"], "runner.cwd")).resolve() if "cwd" in runner else None
    environment = runner.get("environment", {})
    _validate_environment(environment)
    settings = ServerSettings(
        bearer_token_env=_text(cfg.get("bearer_token_env"), "bearer_token_env"),
        host=_text(cfg.get("host", "127.0.0.1"), "host"),
        port=_integer(cfg.get("port", 8000), "port", 1, 65_535),
        store_backend=_text(store.get("backend", "memory"), "store.backend"),
        store_path=(path.absolute().parent / _text(store["path"], "store.path")).resolve() if "path" in store else None,
        shutdown_grace_ms=_integer(cfg.get("shutdown_grace_ms", 10_000), "shutdown_grace_ms", 0),
        max_body_bytes=_integer(cfg.get("max_body_bytes", 1_048_576), "max_body_bytes", 1),
        max_prompt_bytes=_integer(cfg.get("max_prompt_bytes", 65_536), "max_prompt_bytes", 1),
        max_concurrent_jobs=_integer(cfg.get("max_concurrent_jobs", 1), "max_concurrent_jobs", 1),
        runner=RunnerSettings(
            provider=_text(runner.get("provider", "claude"), "runner.provider"),
            model=_text(runner["model"], "runner.model") if "model" in runner else None,
            command=_text(runner["command"], "runner.command") if "command" in runner else None,
            cwd=cwd,
            environment=dict(cast(Mapping[str, str], environment)),
            timeout_ms=_integer(runner.get("timeout_ms", 600_000), "runner.timeout_ms", 1),
            max_buffer_bytes=_integer(runner.get("max_buffer_bytes", 1_048_576), "runner.max_buffer_bytes", 1),
        ),
    )
    validate_settings(settings)
    return settings


def validate_settings(settings: ServerSettings) -> None:
    """Apply the startup constraints to programmatic settings as well as JSON."""
    name = _text(settings.bearer_token_env, "bearer_token_env")
    if "=" in name:
        raise ConfigurationError("bearer_token_env must be an environment variable name.")
    _text(settings.host, "host")
    _integer(settings.port, "port", 1, 65_535)
    _integer(settings.shutdown_grace_ms, "shutdown_grace_ms", 0)
    _integer(settings.max_body_bytes, "max_body_bytes", 1)
    _integer(settings.max_prompt_bytes, "max_prompt_bytes", 1)
    _integer(settings.max_concurrent_jobs, "max_concurrent_jobs", 1)
    if settings.store_backend == "sqlite":
        if not isinstance(settings.store_path, Path):
            raise ConfigurationError("store.path is required for the SQLite backend.")
    elif settings.store_backend == "memory":
        if settings.store_path is not None:
            raise ConfigurationError("store.path applies only to the SQLite backend.")
    else:
        raise ConfigurationError("store.backend must be memory or sqlite.")
    if settings.runner.provider not in {"claude", "codex", "mock"}:
        raise ConfigurationError("runner.provider must be claude, codex, or mock.")
    if settings.runner.model is not None:
        _text(settings.runner.model, "runner.model")
    if settings.runner.provider != "mock" or settings.runner.command is not None:
        _text(settings.runner.command, "runner.command")
    _integer(settings.runner.timeout_ms, "runner.timeout_ms", 1)
    _integer(settings.runner.max_buffer_bytes, "runner.max_buffer_bytes", 1)
    _validate_environment(settings.runner.environment)


def read_token(settings: ServerSettings) -> bytes:
    """Snapshot the bearer token before any store or runner is initialized."""
    token = os.environ.get(settings.bearer_token_env)
    if not token or not token.strip():
        raise ConfigurationError("The configured bearer-token environment variable is missing or blank.")
    try:
        return token.encode("utf-8")
    except UnicodeError:
        raise ConfigurationError("The configured bearer token is not valid UTF-8.") from None


def child_environment(settings: ServerSettings) -> dict[str, str]:
    """Make an explicit child environment that never includes the server token."""
    # Passing an explicit copy prevents the CLI adapter from inheriting the
    # original environment, even when no runner override was configured.
    env = dict(settings.runner.environment or os.environ)
    env.pop(settings.bearer_token_env, None)
    return env


def _fields(value: object, name: str, allowed: set[str]) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ConfigurationError(f"{name} must be a JSON object.")
    if value.keys() - allowed:
        raise ConfigurationError(f"{name} contains an unsupported option.")
    return value


def _text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ConfigurationError(f"{name} must be a nonblank string without NUL.")
    return value


def _integer(value: object, name: str, minimum: int, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum or (
        maximum is not None and value > maximum
    ):
        raise ConfigurationError(f"{name} must be an integer in the supported range.")
    return value


def _validate_environment(value: object) -> None:
    if not isinstance(value, Mapping) or any(
        not isinstance(key, str) or not key or "=" in key or "\x00" in key
        or not isinstance(item, str) or "\x00" in item
        for key, item in value.items()
    ):
        raise ConfigurationError("runner.environment must contain valid string environment entries.")
