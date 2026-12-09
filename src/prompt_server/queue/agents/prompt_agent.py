"""Receive prompt wake-ups and process claimed built-in prompts."""

import logging  # Diagnose unexpected work messages without leaking their contents.
from collections.abc import Awaitable, Callable  # Type the queue's execution and slot callbacks.
from functools import partial  # Bind execution callbacks to one worker registration.
from typing import ClassVar  # Keep worker identity and logging shared without storing execution state.

from agent_proc import AgentProc  # Register with the scheduler's inherited worker API.
from hive_queue import HiveQueueWorkerContext  # Read the message and release its execution slot.

from ...jobs.prompt_job import CheckForWork  # Accept payload-free wake-ups only.
from ..prompt_output import OutputSink  # Forward model output to the active attempt.
from ..runner.prompt_runner import Runner  # Run the prompt through the configured provider.


class PromptAgent:
    """Register and receive work without retaining any queue-specific state."""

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
        *,
        run_next: Callable[[], Awaitable[None]],
        slot_released: Callable[[], None],
    ) -> None:
        """Bind the class worker on this AgentProc without registering a runner."""
        agent_proc.worker(
            cls.AGENT_ID,
            partial(cls.worker, run_next=run_next, slot_released=slot_released),
        )

    @classmethod
    async def worker(
        cls,
        context: HiveQueueWorkerContext,
        *,
        run_next: Callable[[], Awaitable[None]],
        slot_released: Callable[[], None],
    ) -> None:
        """Handle a wake-up for the receiving queue and always release its slot."""
        try:
            if isinstance(context.task.data, CheckForWork):
                await run_next()
            else:
                cls._logger.error(
                    "The prompt agent received an unexpected message (%s).", type(context.task.data).__name__,
                )
        finally:
            context.done()
            slot_released()

    ##################
    # Static Methods #
    ##################

    @staticmethod
    async def process_prompt(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Run the claimed prompt as submitted and forward its output."""
        return await runner.run(prompt, emit=emit)
