"""Adapt Agent Proc CLI runners to Prompt Server output events."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal, Protocol

from agent_proc import (
    ClaudeRunner, ClaudeRunnerConfig, CodexRunner, CodexRunnerConfig, LLMRunner,
    LLMRunnerOutputEvent, LLMRunnerRunConfig, LLMRunnerStreamEvent,
)

from ...server.config import RunnerSettings


@dataclass(frozen=True, slots=True)
class OutputEvent:
    """A decoded chunk from one runner output pipe."""

    stream: Literal["stdout", "stderr"]
    chunk: str


OutputSink = Callable[[OutputEvent], None]


class Runner(Protocol):
    """Runner interface shared by live and mock implementations."""

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        """Run the given text, optionally emit output, and return the final response."""
        ...


RunnerFactory = Callable[[RunnerSettings, Mapping[str, str]], Runner]


class PromptRunner:
    """Translate the pinned Agent Proc runner API to the server's output boundary."""

    def __init__(self, settings: RunnerSettings, environment: Mapping[str, str]) -> None:
        """Build a provider adapter from the selected startup profile."""
        if settings.provider == "claude":
            runner, config = ClaudeRunner, ClaudeRunnerConfig
        elif settings.provider == "codex":
            runner, config = CodexRunner, CodexRunnerConfig
        else:
            raise ValueError("Unsupported runner provider.")
        assert settings.command is not None  # RunnerSettings supplies the provider's default.
        self._runner: LLMRunner = runner(config(
            command=settings.command, model=settings.model, cwd=settings.cwd, env=environment,
            timeout_ms=settings.timeout_ms, max_buffer_bytes=settings.max_buffer_bytes,
        ))

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        """Adapt raw CLI output to server events and return the final response."""
        # Keep provider-specific events on the adapter side. The worker
        # sees only decoded pipes and writes the authoritative result once.
        def on_stream(event: LLMRunnerStreamEvent) -> None:
            if isinstance(event, LLMRunnerOutputEvent):
                emit(OutputEvent(event.stream, event.chunk))

        result = await self._runner.run(
            prompt, LLMRunnerRunConfig(stream_output=True, stream_mode="raw", on_stream=on_stream),
        )
        return result.result
