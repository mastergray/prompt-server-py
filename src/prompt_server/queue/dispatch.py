"""Agent Proc execution and isolated attempt lifetimes."""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from threading import Lock

from agent_proc import AgentContext as DispatchContext
from agent_proc import AgentProc, AgentProcConfig, LLMRunner, LLMRunnerConfig, LLMRunnerResult, LLMRunnerRunConfig

from ..api.sse import Event, JobEvents, outcome_event, status_event
from ..storage.store import Job, JobError, PromptStore, StoreUnavailable
from .agents import Agent, AgentContext
from .runner_adapter import OutputEvent, Runner

ConsoleSink = Callable[[int, OutputEvent], Awaitable[None]]

logger = logging.getLogger(__name__)
_STORE_RETRY_SECONDS = 0.1
_INTERRUPTED = JobError("PROMPT_INTERRUPTED", "The job was interrupted.")
_RUNNER_FAILED = JobError("RUNNER_FAILED", "The runner failed.")
_OUTPUT_OVERFLOW = JobError("RUNNER_FAILED", "The runner output buffer filled up.")
_STORE_FAILED = JobError("STORE_FAILED", "The server could not save runner output.")
_MISSING_AGENT = JobError("AGENT_NOT_REGISTERED", "The assigned agent is not registered.")
_CONSOLE_LOCK = Lock()
_JOB_CHECK_WORKER = "check-for-jobs"


@dataclass(frozen=True, slots=True)
class CheckForJobs:
    """Ask the queue worker to claim the next stored job, without naming a job."""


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


class _DispatchOnlyRunner(LLMRunner):
    """Satisfy Agent Proc's runner binding for a worker that only dispatches."""

    def __init__(self) -> None:
        """Initialize the binding used by the internal execution actor only."""
        super().__init__(LLMRunnerConfig(command=sys.executable))

    async def run(self, prompt: str, config: LLMRunnerRunConfig | None = None) -> LLMRunnerResult:
        """Reject direct model invocation because the stored job selects its agent."""
        raise RuntimeError("Execution must use the stored job's registered agent.")


class PromptQueue:
    """Schedule stored jobs and run named agents with one shared runner."""

    def __init__(
        self, store: PromptStore, runner: Runner, agents: Mapping[str, Agent], console: ConsoleSink, capacity: int,
        events: JobEvents, *, max_concurrent_jobs: int = 1,
    ) -> None:
        """Bind the actor and initialize lifecycle and storage guards."""
        self._store = store
        self._runner = runner
        self._agents = agents
        self._console = console
        self._capacity = capacity
        self._events = events
        self._terminal_blockers: set[tuple[int, int]] = set()
        self._claim_failed = False
        self._stop = asyncio.Event()
        self._interrupt = asyncio.Event()
        self._settled = asyncio.Event()
        self._settled.set()
        self._queue = AgentProc(AgentProcConfig(
            concurrent=True, concurrency=max_concurrent_jobs, on_halt=self._on_halt,
        ))
        runner_id = "dispatch-only"
        self._queue.runner(runner_id, _DispatchOnlyRunner()).agent(
            _JOB_CHECK_WORKER, runner_id, self._handle_check_for_jobs,
        )

    ##################
    # Queue controls #
    ##################

    async def start(self) -> None:
        """Activate the worker with a check for recovered jobs."""
        await self._queue.start(_JOB_CHECK_WORKER, CheckForJobs())

    async def stop(self, grace_ms: int) -> None:
        """Halt dispatch, then drain or interrupt the already active attempts."""
        self._stop.set()
        await self._queue.halt(None)
        if grace_ms:
            try:
                await asyncio.wait_for(self._settled.wait(), timeout=grace_ms / 1_000)
            except TimeoutError:
                pass
            else:
                return
        self._interrupt.set()
        await self._settled.wait()

    def is_agent_registered(self, name: str) -> bool:
        """Check the same handler registry used to dispatch claimed jobs."""
        return name in self._agents

    def dispatch_check_for_jobs(self) -> None:
        """Send a store check to the worker unless one is already queued."""
        if not self._queue.is_active or self._stop.is_set() or self._terminal_blockers:
            return
        # A running check and a queued check are distinct. A submit after
        # the worker sees an empty snapshot must be able to queue a new check.
        if not self._queue.pending_count:
            self._queue.send(_JOB_CHECK_WORKER, CheckForJobs())

    async def _on_halt(self, cause: object) -> None:
        """Contain unexpected actor errors while normal shutdown keeps its grace period."""
        if cause is not None:
            self._stop.set()
            self._interrupt.set()
            logger.error("The execution actor halted unexpectedly (%s).", type(cause).__name__)

    ##############################
    # Claim scheduling and slots #
    ##############################

    async def _handle_check_for_jobs(self, ctx: DispatchContext) -> None:
        """Handle one check and dispatch the claimed job in the same slot."""
        self._settled.clear()
        try:
            if not isinstance(ctx.task.data, CheckForJobs):
                logger.error("The job check worker received an unexpected message (%s).", type(ctx.task.data).__name__)
                return
            try:
                job = await self._events.commit(self._claim_next, status_event)
            except StoreUnavailable:
                if not self._claim_failed:
                    logger.error("The store is unavailable. Job claiming is paused.")
                self._claim_failed = True
                await self._wait_for_store()
                self.dispatch_check_for_jobs()
                return
            self._claim_failed = False
            if job is None:
                return
            # A successful claim hints that other work may also be present.
            # Let spare slots check without waiting for this runner to finish.
            if self._queue.in_flight < self._queue.concurrency:
                self.dispatch_check_for_jobs()
            await self._dispatch_job(job)
            self.dispatch_check_for_jobs()
        finally:
            ctx.done()
            if not self._queue.in_flight:
                self._settled.set()

    async def _claim_next(self) -> Job | None:
        """Check shutdown and storage gates before asking the store to claim a job."""
        # Another attempt can fail its terminal write while this claim waits
        # for the commit boundary. Recheck both gates before touching the store.
        if self._stop.is_set() or self._terminal_blockers:
            return None
        return await self._store.claim_next()

    ################################
    # Attempt execution and output #
    ################################

    async def _dispatch_job(self, job: Job) -> None:
        """Deliver a claimed job to its registered handler without another queue hop."""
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
        producer = asyncio.create_task(self._invoke_agent(job, agent, handoff))
        consumer = asyncio.create_task(self._persist_output(job, handoff))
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

    async def _invoke_agent(self, job: Job, agent: Agent, handoff: OutputHandoff) -> str:
        """Run the agent and close its output handoff when it exits."""
        try:
            if self._stop.is_set():
                raise asyncio.CancelledError
            context = AgentContext(runner=self._runner, emit=handoff.emit)
            return await agent(job.prompt, context)
        finally:
            handoff.close()

    async def _persist_output(self, job: Job, handoff: OutputHandoff) -> None:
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
                    # A rejected attempt must never advance execution.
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
            self._terminal_blockers.discard(key)
        else:
            self._terminal_blockers.add(key)
        return saved

    async def _wait_for_store(self) -> None:
        """Delay the next storage attempt unless shutdown starts first."""
        try:
            await asyncio.wait_for(self._stop.wait(), _STORE_RETRY_SECONDS)
        except TimeoutError:
            pass
