"""Contracts and registration rules for job handlers."""

# Resolve handler annotations without invoking the handler.
from __future__ import annotations

from inspect import iscoroutinefunction  # Accept async functions and async callable objects.
from typing import Protocol  # Let async handler implementations conform structurally.

from ...server.config import ConfigurationError  # Report invalid handler registrations.
from ..prompt_output import OutputSink  # Type streamed output callbacks.
from ..runner.prompt_runner import Runner  # Type the configured runner.


class Agent(Protocol):
    """Handle a stored prompt and return the attempt's final response."""

    async def __call__(self, prompt: str, /, *, runner: Runner, emit: OutputSink) -> str:
        """Do the work for one attempt, keeping concurrent job state local."""
        ...


def register_handler(handlers: dict[str, Agent], name: str, handler: Agent) -> None:
    """Apply the same handler registration rules at the server and queue boundaries."""
    if not isinstance(name, str) or not name or name != name.strip():
        raise ConfigurationError("Agent names must be nonblank and have no surrounding whitespace.")
    if name in handlers:
        raise ConfigurationError(f"Agent {name!r} is already registered.")
    if not (iscoroutinefunction(handler) or iscoroutinefunction(getattr(handler, "__call__", None))):
        raise ConfigurationError("An agent must be an async handler accepting prompt, runner, and emit.")
    handlers[name] = handler
