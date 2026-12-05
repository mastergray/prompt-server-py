"""Agent protocol and the adapter for Agent Proc's raw runner output."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Literal, Protocol

from agent_proc import (
    ClaudeRunner, ClaudeRunnerConfig, CodexRunner, CodexRunnerConfig, LLMRunner,
    LLMRunnerOutputEvent, LLMRunnerRunConfig, LLMRunnerStreamEvent,
)

from .config import RunnerSettings


@dataclass(frozen=True, slots=True)
class OutputEvent:
    """A decoded chunk from one runner output pipe."""

    stream: Literal["stdout", "stderr"]
    chunk: str


OutputSink = Callable[[OutputEvent], None]
ConsoleSink = Callable[[int, OutputEvent], Awaitable[None]]


class Runner(Protocol):
    """Raw model runner boundary used by agents."""

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        """Call the configured model and emit raw output before returning its final text."""
        ...


class Agent(Protocol):
    """Execute one attempt and return the final text that replaces its preview.

    Agents emit incremental events on the running event loop. Since factories
    run once, an agent that serves concurrent jobs must keep state local to
    each call.
    """

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        """Perform an agent's work for one job attempt."""
        ...


@dataclass(frozen=True, slots=True)
class AgentContext:
    """Startup dependencies shared with registered agent factories."""

    runner: Runner


AgentFactory = Callable[[AgentContext], Agent]
RunnerFactory = Callable[[RunnerSettings, Mapping[str, str]], Runner]


class AgentProcRunner:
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
        # Keep provider-specific events on the adapter side. The dispatcher
        # sees only decoded pipes and writes the authoritative result once.
        def on_stream(event: LLMRunnerStreamEvent) -> None:
            if isinstance(event, LLMRunnerOutputEvent):
                emit(OutputEvent(event.stream, event.chunk))

        result = await self._runner.run(
            prompt, LLMRunnerRunConfig(stream_output=True, stream_mode="raw", on_stream=on_stream),
        )
        return result.result


def build_prompt_agent(context: AgentContext) -> Agent:
    """Use the configured runner directly for unmodified text prompts."""
    return context.runner
