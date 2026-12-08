"""Contracts for directly registered job handlers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from ..runner_adapter import OutputSink, Runner


@dataclass(frozen=True, slots=True)
class AgentContext:
    """Give one attempt the shared runner and its own output sink."""

    runner: Runner
    emit: OutputSink


class Agent(Protocol):
    """Handle a stored prompt and return the attempt's final response."""

    async def __call__(self, prompt: str, context: AgentContext, /) -> str:
        """Do the work for one attempt, keeping concurrent job state local."""
        ...
