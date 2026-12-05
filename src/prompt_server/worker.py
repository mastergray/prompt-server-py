"""FIFO dispatch with bounded slots and isolated attempt lifetimes."""

from __future__ import annotations

import asyncio
import logging
import sys
from threading import Lock
from collections.abc import Mapping
from dataclasses import dataclass

from .agents import Agent, ConsoleSink, OutputEvent
from .sse import Event, JobEvents, outcome_event, status_event
from .store import Job, JobError, PromptStore, StoreUnavailable

logger = logging.getLogger(__name__)
_STORE_RETRY_SECONDS = 0.1
_INTERRUPTED = JobError("PROMPT_INTERRUPTED", "The job was interrupted.")
_RUNNER_FAILED = JobError("RUNNER_FAILED", "The runner failed.")
_OUTPUT_OVERFLOW = JobError("RUNNER_FAILED", "The runner output buffer filled up.")
_STORE_FAILED = JobError("STORE_FAILED", "The server could not save runner output.")
_MISSING_AGENT = JobError("AGENT_NOT_REGISTERED", "The assigned agent is not registered.")
_CONSOLE_LOCK = Lock()


@dataclass(frozen=True, slots=True)
class Outcome:
    """The final response or public error to persist for an attempt."""

    response: str | None = None
    error: JobError | None = None


class OutputHandoff:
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


class Dispatcher:
    """Claim jobs in order and retain each slot until its terminal write settles."""

    def __init__(
        self, store: PromptStore, agents: Mapping[str, Agent], console: ConsoleSink, capacity: int,
        events: JobEvents, *, max_concurrent_jobs: int = 1,
    ) -> None:
        """Initialize the dispatcher, its slot limit, and its shutdown signals."""
        self._store = store
        self._agents = agents
        self._console = console
        self._capacity = capacity
        self._events = events
        self._max_concurrent_jobs = max_concurrent_jobs
        self._active: set[asyncio.Task[None]] = set()
        self._terminal_blockers: set[tuple[int, int]] = set()
        self._wake = asyncio.Event()
        self._stop = asyncio.Event()
        self._interrupt = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    #######################
    # Dispatcher controls #
    #######################

    def start(self) -> None:
        """Start the FIFO claim coordinator in the application event loop."""
        self._task = asyncio.create_task(self._dispatch(), name="prompt-server dispatcher")

    async def stop(self, grace_ms: int) -> None:
        """Stop claims immediately and signal remaining attempts after the grace period."""
        self._stop.set()
        self._wake.set()
        if self._task is None:
            return
        if grace_ms:
            done, _ = await asyncio.wait({self._task}, timeout=grace_ms / 1_000)
            if done:
                await self._task
                return
        self._interrupt.set()
        await self._task

    def notify(self) -> None:
        """Wake the coordinator after a submission or retry makes work available."""
        self._wake.set()

    ##############################
    # Claim scheduling and slots #
    ##############################

    async def _dispatch(self) -> None:
        """Claim jobs in order whenever a slot is free and storage permits it."""
        # One coordinator owns FIFO claims. Its task group keeps attempt
        # tasks alive through cleanup, even after the claim loop stops.
        claim_failed = False
        async with asyncio.TaskGroup() as attempts:
            while not self._stop.is_set():
                # Clear before checking slots or claiming so a completion or
                # submit during an asynchronous store operation is not lost.
                self._wake.clear()
                if self._terminal_blockers or len(self._active) >= self._max_concurrent_jobs:
                    await self._wake.wait()
                    continue
                try:
                    job = await self._events.commit(self._claim_next, status_event)
                except StoreUnavailable:
                    if not claim_failed:
                        logger.error("The store is unavailable. Job claiming is paused.")
                    claim_failed = True
                    await self._wait_for_store()
                    continue
                claim_failed = False
                if job is None:
                    await self._wake.wait()
                    continue
                task = attempts.create_task(self._run_claim(job), name=f"prompt-server job {job.id}")
                self._active.add(task)
                task.add_done_callback(self._release_slot)

    async def _claim_next(self) -> Job | None:
        """Check shutdown and storage gates before asking the store to claim a job."""
        # Another attempt can fail its terminal write while this claim waits
        # for the commit boundary. Recheck both gates before touching the store.
        if self._stop.is_set() or self._terminal_blockers:
            return None
        return await self._store.claim_next()

    def _release_slot(self, task: asyncio.Task[None]) -> None:
        """Return a completed attempt's slot to the scheduler."""
        # This runs after the entire attempt task, not just after the CLI
        # exits. Output drains and terminal persistence still occupy a slot.
        self._active.discard(task)
        self._wake.set()

    ################################
    # Attempt execution and output #
    ################################

    async def _run_claim(self, job: Job) -> None:
        """Resolve the assigned agent, run the claim, and persist its outcome."""
        agent = self._agents.get(job.agent)
        if self._stop.is_set():
            outcome = Outcome(error=_INTERRUPTED)
        elif agent is None:
            logger.error("Job %d references unregistered agent %r.", job.id, job.agent)
            outcome = Outcome(error=_MISSING_AGENT)
        else:
            outcome = await self._attempt(job, agent)
        await self._finish(job, outcome)

    async def _attempt(self, job: Job, agent: Agent) -> Outcome:
        """Supervise one runner and its output consumer through cleanup."""
        # The runner callback cannot await. A separate consumer drains its
        # queue, while the attempt owns cancellation and waits for cleanup.
        handoff = OutputHandoff(self._capacity)
        producer = asyncio.create_task(self._produce(job, agent, handoff))
        consumer = asyncio.create_task(self._consume(job, handoff))
        overflow = asyncio.create_task(handoff.overflow.wait())
        interrupt = asyncio.create_task(self._interrupt.wait())
        try:
            await asyncio.wait({consumer, overflow, interrupt}, return_when=asyncio.FIRST_COMPLETED)
            # Check the actual event as the producer can fill the buffer and exit
            # before the event-waiting task gets its next loop turn.
            interrupted = self._interrupt.is_set() and not producer.done()
            consumer_failed = consumer.done() and (consumer.cancelled() or consumer.exception() is not None)
            if handoff.overflow.is_set() or interrupted or consumer_failed:
                handoff.close()
                if not producer.done():
                    producer.cancel()

            (produced,) = await asyncio.gather(producer, return_exceptions=True)
            try:
                await consumer
            except StoreUnavailable:
                logger.error("The store could not save output for job %d.", job.id)
                return Outcome(error=_STORE_FAILED)
            except Exception:
                logger.error("The output consumer failed for job %d.", job.id)
                return Outcome(error=_RUNNER_FAILED)
            if handoff.overflow.is_set():
                logger.error("The runner output buffer filled up for job %d.", job.id)
                return Outcome(error=_OUTPUT_OVERFLOW)
            if interrupted or isinstance(produced, asyncio.CancelledError):
                return Outcome(error=_INTERRUPTED)
            if not isinstance(produced, str):
                return Outcome(error=_RUNNER_FAILED)
            return Outcome(response=produced)
        finally:
            for task in (producer, consumer, overflow, interrupt):
                if not task.done():
                    task.cancel()
            await asyncio.gather(producer, consumer, overflow, interrupt, return_exceptions=True)

    async def _produce(self, job: Job, agent: Agent, handoff: OutputHandoff) -> str:
        """Run the agent and close its output handoff when it exits."""
        try:
            return await agent.run(job.prompt, emit=handoff.emit)
        finally:
            handoff.close()

    async def _consume(self, job: Job, handoff: OutputHandoff) -> None:
        """Drain raw events, saving stdout before publishing or printing it."""
        while True:
            await handoff.ready.wait()
            while not handoff.queue.empty():
                event = handoff.queue.get_nowait()
                if event.stream == "stdout":
                    # Persist before SSE or console delivery. Stderr goes
                    # only to the console and never enters the job preview.
                    saved = await self._events.commit(
                        lambda: self._store.append_response(job.id, job.enqueue_sequence, event.chunk),
                        lambda written: Event(job.id, "output", {
                            "id": job.id, "stream": event.stream, "chunk": event.chunk,
                        }) if written else None,
                    )
                    if not saved:
                        raise StoreUnavailable("The attempt could not save its output.")
                await self._console(job.id, event)
            if handoff.closed:
                return
            handoff.ready.clear()

    ##########################################
    # Terminal persistence and store retries #
    ##########################################

    async def _finish(self, job: Job, outcome: Outcome) -> None:
        """Save the outcome, retrying the write rather than rerunning the job."""
        reported = False
        while True:
            try:
                saved = await self._events.commit(
                    lambda: self._save_terminal(job, outcome),
                    lambda written: outcome_event(job.id, outcome.response, outcome.error) if written else None,
                )
            except StoreUnavailable:
                if not reported:
                    logger.error("The store could not save the outcome for job %d. New claims are paused.", job.id)
                    reported = True
                if self._stop.is_set():
                    # Shutdown cannot wait indefinitely for a failed store.
                    # The durable backend recovers the still-processing row.
                    return
                await self._wait_for_store()
            else:
                if not saved:
                    logger.error("The terminal write was rejected for job %d's attempt.", job.id)
                    # A rejected attempt must never advance the dispatcher.
                    await self._stop.wait()
                return

    async def _save_terminal(self, job: Job, outcome: Outcome) -> bool:
        """Attempt the terminal write and update the barrier on new claims."""
        # Update the claim barrier inside the same commit boundary. A claim
        # already waiting there must see a failed terminal write before it runs.
        key = (job.id, job.enqueue_sequence)
        try:
            saved = await self._store.finish(
                job.id, job.enqueue_sequence, response=outcome.response, error=outcome.error,
            )
        except StoreUnavailable:
            self._terminal_blockers.add(key)
            raise
        if saved:
            if key in self._terminal_blockers:
                self._terminal_blockers.remove(key)
                self._wake.set()
        else:
            self._terminal_blockers.add(key)
        return saved

    async def _wait_for_store(self) -> None:
        """Delay the next storage attempt unless shutdown starts first."""
        try:
            await asyncio.wait_for(self._stop.wait(), _STORE_RETRY_SECONDS)
        except TimeoutError:
            pass
