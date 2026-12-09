"""Bind the configured Prompt Server runner through Agent Proc's runner API."""

# Defer protocol annotations while importing the runner contract.
from __future__ import annotations

# Translate Agent Proc's invocation and raw output types without launching another provider.
from agent_proc import LLMRunner, LLMRunnerOutputEvent, LLMRunnerResult, LLMRunnerRunConfig

from ..prompt_output import PromptOutputEvent  # Receive chunks from the configured runner.
from .prompt_runner import Runner  # Keep the original live, mock, or injected runner.


class AgentProcRunner(LLMRunner):
    """Adapt Agent Proc's run contract to the configured runner instance."""

    ###############
    # Constructor #
    ###############

    def __init__(self, runner: Runner) -> None:
        """Bind an existing runner rather than configure a second executable."""

        # Keep provider selection, cancellation, and execution on the original runner:
        self._runner = runner

    ###########################
    # Public Instance Methods #
    ###########################

    async def run(self, prompt: str, config: LLMRunnerRunConfig | None = None) -> LLMRunnerResult:
        """Forward the prompt, observed chunks, and final answer across the API boundary."""
        on_stream = config.on_stream if config is not None and config.stream_output is not False else None

        def emit(event: PromptOutputEvent) -> None:
            """Map raw output without retaining a second copy of the stream."""
            if on_stream is not None:
                on_stream(LLMRunnerOutputEvent(source="prompt_server", stream=event.stream, chunk=event.chunk))

        result = await self._runner.run(prompt, emit=emit)
        # Stderr is delivered through the stream rather than retained by this binding.
        return LLMRunnerResult(result=result, error="")
