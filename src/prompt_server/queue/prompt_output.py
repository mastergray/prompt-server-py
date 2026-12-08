"""Buffer per-attempt output between a synchronous emitter and async persistence."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Callable
from threading import Lock

from .runner.prompt_runner import OutputEvent

ConsoleSink = Callable[[int, OutputEvent], Awaitable[None]]
_CONSOLE_LOCK = Lock()


class PromptOutput:
    """Move raw events from the sync observer to a single async consumer."""

    def __init__(self, capacity: int) -> None:
        """Set up a bounded event buffer with separate readiness and overflow signals."""
        self.queue: asyncio.Queue[OutputEvent] = asyncio.Queue(maxsize=capacity)
        self.ready = asyncio.Event()
        self.overflow = asyncio.Event()
        self.closed = False

    def emit(self, event: OutputEvent) -> None:
        """Hand a raw event to the consumer without blocking the runner callback."""
        if self.closed or self.overflow.is_set():
            return
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            # Agent Proc isolates observer exceptions. Signal the owner explicitly.
            self.overflow.set()
        else:
            self.ready.set()

    def close(self) -> None:
        """Stop accepting events and wake the consumer to drain the buffer."""
        self.closed = True
        self.ready.set()


async def print_output(job_id: int, event: OutputEvent) -> None:
    """Write one labelled raw event without blocking the event loop."""

    def write() -> None:
        stream = sys.stdout if event.stream == "stdout" else sys.stderr
        with _CONSOLE_LOCK:
            print(f"[job {job_id} {event.stream}] {event.chunk}", file=stream, flush=True)

    await asyncio.to_thread(write)
