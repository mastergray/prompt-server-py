"""Buffer per-attempt output between a synchronous emitter and async persistence."""

# Allow the buffer to refer to its event type declared below it.
from __future__ import annotations

import asyncio  # Buffer chunks, signal changes, and defer blocking console writes.
import sys  # Route operator diagnostics to the matching process stream.
from collections.abc import Awaitable, Callable  # Type the emission and listener callbacks.
from dataclasses import dataclass  # Keep emitted chunks immutable.
from threading import Lock  # Keep console writes from different attempts from interleaving.
from typing import Literal  # Restrict runner chunks to stdout and stderr.


class PromptOutput:
    """Move raw events from the sync observer to a single async consumer."""

    ###############
    # Constructor #
    ###############

    def __init__(self, capacity: int) -> None:
        """Set up a bounded event buffer with separate readiness and overflow signals."""

        # Bound the number of chunks awaiting the attempt's single drain:
        self._queue: asyncio.Queue[PromptOutputEvent] = asyncio.Queue(maxsize=capacity)

        # Wake the reader on new output or closure, and the supervisor on overflow:
        self._ready = asyncio.Event()
        self._overflow = asyncio.Event()

        # Reject later emissions while allowing the drain to read accepted chunks:
        self._closed = False

    ##############
    # Properties #
    ##############

    @property
    def overflowed(self) -> bool:
        """Report whether the buffer rejected a chunk for lack of space."""
        return self._overflow.is_set()

    ###########################
    # Public Instance Methods #
    ###########################

    def emit(self, event: PromptOutputEvent) -> None:
        """Hand a raw event to the consumer without blocking the runner callback."""
        if self._closed or self.overflowed:
            return
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            # Agent Proc isolates observer exceptions. Signal the owner explicitly.
            self._overflow.set()
        else:
            self._ready.set()

    async def read_next(self) -> PromptOutputEvent | None:
        """Read the next chunk, or return None after the closed buffer drains."""
        while self._queue.empty():
            if self._closed:
                return None
            # The writer and reader run on the same event loop. No writer
            # can insert a chunk between this empty check and clearing readiness.
            self._ready.clear()
            await self._ready.wait()
        return self._queue.get_nowait()

    async def wait_for_overflow(self) -> None:
        """Let the queue supervisor stop the attempt when space runs out."""
        await self._overflow.wait()

    def close(self) -> None:
        """Stop accepting events and wake the consumer to drain the buffer."""
        self._closed = True
        self._ready.set()


@dataclass(frozen=True, slots=True)
class PromptOutputEvent:
    """A chunk of the runner's streamed response and its original pipe."""

    # Identify the original process pipe so persistence can distinguish stdout from stderr:
    stream: Literal["stdout", "stderr"]

    # Preserve the exact incremental text emitted by the runner:
    chunk: str


# The runner emits synchronously, while queue output listeners may await delivery.
OutputSink = Callable[[PromptOutputEvent], None]
OutputListener = Callable[[int, PromptOutputEvent], Awaitable[None]]
ConsoleSink = OutputListener
_CONSOLE_LOCK = Lock()


async def print_output(job_id: int, event: PromptOutputEvent) -> None:
    """Write one labelled raw event without blocking the event loop."""

    def write() -> None:
        stream = sys.stdout if event.stream == "stdout" else sys.stderr
        with _CONSOLE_LOCK:
            print(f"[job {job_id} {event.stream}] {event.chunk}", file=stream, flush=True)

    await asyncio.to_thread(write)
