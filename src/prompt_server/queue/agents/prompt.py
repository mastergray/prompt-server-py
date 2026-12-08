"""The built-in agent for passing prompts through to the configured runner."""

from . import AgentContext


async def prompt_agent(prompt: str, context: AgentContext) -> str:
    """Run the stored text without rewriting it and forward its raw output."""
    return await context.runner.run(prompt, emit=context.emit)
