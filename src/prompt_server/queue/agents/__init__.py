"""Contracts for directly registered job handlers."""

from __future__ import annotations

from typing import Protocol

from ..prompt_output import OutputSink
from ..runner.prompt_runner import Runner


class Agent(Protocol):
    """Handle a stored prompt and return the attempt's final response."""

    async def __call__(self, prompt: str, /, *, runner: Runner, emit: OutputSink) -> str:
        """Do the work for one attempt, keeping concurrent job state local."""
        ...
