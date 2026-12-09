"""Run stored prompts and receive work notifications from Agent Proc."""

import logging  # Diagnose unexpected work messages without leaking their contents.
from collections.abc import Awaitable, Callable  # Type the queue's execution and slot callbacks.

from hive_queue import HiveQueueWorkerContext  # Read the message and release its execution slot.

from ...jobs.prompt_job import CheckForWork  # Accept payload-free wake-ups only.
from ..prompt_output import OutputSink  # Forward runner output to the current attempt.
from ..runner.prompt_runner import Runner  # Use the configured runner behind its shared interface.


async def prompt_agent(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
    """Run the stored text without rewriting it and forward its raw output."""
    return await runner.run(prompt, emit=emit)


async def receive_prompt_work(
    ctx: HiveQueueWorkerContext, *, run_next: Callable[[], Awaitable[None]], slot_released: Callable[[], None],
) -> None:
    """Handle a wake-up and run the claimed job in this same delivery slot."""
    try:
        if isinstance(ctx.task.data, CheckForWork):
            await run_next()
        else:
            logging.getLogger(__name__).error(
                "The prompt agent received an unexpected message (%s).", type(ctx.task.data).__name__,
            )
    finally:
        ctx.done()
        slot_released()
