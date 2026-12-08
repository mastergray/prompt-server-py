"""The built-in agent for passing prompts through to the configured runner."""

from ..runner.prompt_runner import OutputSink, Runner


async def prompt_agent(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
    """Run the stored text without rewriting it and forward its raw output."""
    return await runner.run(prompt, emit=emit)
