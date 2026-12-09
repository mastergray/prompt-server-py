"""Receive prompt wake-ups, claim work, and run it with the bound runner."""

import logging  # Diagnose unexpected wake-up messages without leaking their contents.
from collections.abc import Awaitable, Callable  # Type the owning queue's attempt callbacks.
from dataclasses import dataclass  # Define the payload-free signal this worker handles.
from functools import partial  # Bind those callbacks without shared environment state.
from typing import ClassVar  # Keep identity and diagnostics shared without storing execution state.

# Register the agent and use its native runner and output types inside the worker.
from agent_proc import AgentContext, AgentProc, LLMRunnerOutputEvent, LLMRunnerRunConfig, LLMRunnerStreamEvent

from ...jobs.prompt_job_record import PromptJobRecord  # Type the stored job received from a claim.
from ..prompt_output import OutputSink, PromptOutputEvent  # Forward raw chunks into the current attempt.

RunPrompt = Callable[[OutputSink], Awaitable[str]]


class PromptAgent:
    """Claim and process a job whenever Agent Proc delivers a wake-up."""

    ################
    # Class Fields #
    ################

    AGENT_ID: ClassVar[str] = "prompt_agent"
    HANDLER_ID: ClassVar[str] = "prompt"
    _logger: ClassVar[logging.Logger] = logging.getLogger(__name__)

    #################
    # Class Methods #
    #################

    @classmethod
    def registerTo(
        cls,
        agent_proc: AgentProc,
        runner_id: str,
        *,
        claim_next: Callable[[], Awaitable[PromptJobRecord | None]],
        run_attempt: Callable[[PromptJobRecord, RunPrompt], Awaitable[None]],
        slot_released: Callable[[], None],
    ) -> None:
        """Bind the worker to the queue's registered runner and attempt callbacks."""
        agent_proc.agent(
            cls.AGENT_ID,
            runner_id,
            partial(cls.worker, claim_next=claim_next, run_attempt=run_attempt, slot_released=slot_released),
        )

    @classmethod
    async def worker(
        cls,
        context: AgentContext,
        *,
        claim_next: Callable[[], Awaitable[PromptJobRecord | None]],
        run_attempt: Callable[[PromptJobRecord, RunPrompt], Awaitable[None]],
        slot_released: Callable[[], None],
    ) -> None:
        """Claim a job, run its prompt in this slot, and release the slot on exit."""
        try:
            if not isinstance(context.task.data, CheckForWork):
                cls._logger.error(
                    "The prompt agent received an unexpected message (%s).", type(context.task.data).__name__,
                )
                return

            job = await claim_next()
            if job is None:
                return

            async def run_prompt(emit: OutputSink) -> str:
                """Run the claimed text through the runner bound by Agent Proc."""
                def on_stream(event: LLMRunnerStreamEvent) -> None:
                    """Forward stdout and stderr to the current attempt's output sink."""
                    if isinstance(event, LLMRunnerOutputEvent):
                        emit(PromptOutputEvent(event.stream, event.chunk))

                result = await context.runner.run(
                    job.prompt, LLMRunnerRunConfig(stream_output=True, stream_mode="raw", on_stream=on_stream),
                )
                return result.result

            await run_attempt(job, run_prompt)
        finally:
            context.done()
            slot_released()


@dataclass(frozen=True, slots=True)
class CheckForWork:
    """Ask the prompt agent to check for a pending job without supplying one."""
