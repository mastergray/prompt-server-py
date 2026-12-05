"""Milestone 1A startup configuration surface."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path


class ConfigurationError(ValueError):
    """Startup cannot proceed with the supplied settings."""


@dataclass(frozen=True, slots=True)
class RunnerSettings:
    provider: str = "claude"
    model: str = "sonnet"
    cwd: Path | None = None
    environment: Mapping[str, str] = field(default_factory=dict)
    timeout_ms: int = 600_000
    max_buffer_bytes: int = 1_048_576


@dataclass(frozen=True, slots=True)
class ServerSettings:
    bearer_token_env: str
    runner: RunnerSettings = field(default_factory=RunnerSettings)
    host: str = "127.0.0.1"
    port: int = 8000
    store_backend: str = "memory"
    shutdown_grace_ms: int = 10_000
    max_body_bytes: int = 1_048_576
    max_prompt_bytes: int = 65_536


def load_settings(path: Path) -> ServerSettings:
    """Read and validate a startup JSON file."""
    raise NotImplementedError("Milestone 1A: JSON startup configuration")
