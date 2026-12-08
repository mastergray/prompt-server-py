"""Credential-free runner for local Prompt Server testing."""

import asyncio

from .prompt_runner import OutputEvent, OutputSink


class MockRunner:
    """Emit a labeled, deterministic echo without starting a process."""

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        """Stream a mock label and the original prompt, then return both."""
        prefix = "Mock response:\n"
        emit(OutputEvent("stdout", prefix))
        await asyncio.sleep(0)
        emit(OutputEvent("stdout", prompt))
        return prefix + prompt
