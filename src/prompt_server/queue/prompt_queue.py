"""Claim stored jobs and hold their Agent Proc slot through the final write."""

# Let the queue refer to its private attempt result type declared below it.
from __future__ import annotations

import asyncio  # Coordinate attempt tasks, output draining, and shutdown.
import logging  # Record operator diagnostics under this module's name.
import sys  # Supply the interpreter path for the dispatch-only runner binding.
from collections.abc import Awaitable, Callable, Mapping  # Type the async drain callback and handler registry.
from dataclasses import dataclass  # Define the immutable attempt result.
from typing import ClassVar  # Mark configuration and diagnostics shared by all queue instances.

# This context is only for reading CheckForJobs and releasing the worker slot.
from agent_proc import AgentContext as DispatchContext
from agent_proc import AgentProc, AgentProcConfig  # Own and configure the single check worker.

# Agent Proc requires a runner binding even for a worker that only dispatches.
# These types implement that binding. Job handlers use the shared Runner below.
from agent_proc import LLMRunner, LLMRunnerConfig, LLMRunnerResult, LLMRunnerRunConfig

# Coordinate store commits and turn status, output, and outcomes into job events.
from ..api.sse import Event, JobEvents, outcome_event, status_event
from ..server.config import ConfigurationError  # Reject unresolved pending handlers at startup.

# Read and update claimed jobs, build saved failure records, and handle unavailable storage.
from ..storage.store import Job, JobError, JobFilters, JobStatus, PromptStore, StoreUnavailable
from .agents import Agent  # Type the named handler invoked for a stored job.

# Buffer streamed chunks, read them in order, and forward diagnostics to the console.
from .prompt_output import ConsoleSink, PromptOutput, PromptOutputEvent
from .prompt_queue_messages import CheckForJobs  # Ask the worker to check storage for a job.
from .runner.prompt_runner import Runner  # Type the shared runner supplied to job handlers.


class PromptQueue:
    """Schedule stored jobs and run named agents with one shared runner."""

    ################
    # Class Fields #
    ################

    _logger: ClassVar[logging.Logger] = logging.getLogger(__name__)
    _STORE_RETRY_SECONDS: ClassVar[float] = 0.1
    _JOB_CHECK_WORKER: ClassVar[str] = "check-for-jobs"

    ###############
    # Constructor #
    ###############

    def __init__(
        self, store: PromptStore, runner: Runner, agents: Mapping[str, Agent], console: ConsoleSink, capacity: int,
        events: JobEvents, *, max_concurrent_jobs: int = 1,
    ) -> None:
        """Bind the actor and initialize lifecycle and storage guards."""

        # Jobs shares this backlog, but the queue opens and closes it:
        self._store = store

        # Supply this runner to job handlers, not to the check worker:
        self._runner = runner

        # Resolve stored agent names for startup validation and job dispatch:
        self._agents = agents

        # Forward runner output to the console, including stderr that isn't saved:
        self._console = console

        # Bound the number of buffered output chunks for each attempt:
        self._capacity = capacity

        # Publish job events only after their corresponding store writes succeed:
        self._events = events

        # Close the store only if startup successfully acquired it:
        self._store_started = False

        # Block new claims while any attempt (job ID, enqueue sequence) has an unsaved outcome:
        self._terminal_blockers: set[tuple[int, int]] = set()

        # Log once per claim outage, then reset after a successful check:
        self._claim_failed = False

        # Stop new claims immediately. Interrupt active runners only when
        # grace expires or an unexpected halt requires it:
        self._stop = asyncio.Event()
        self._interrupt = asyncio.Event()

        # Let shutdown wait until all check workers have released their slots:
        self._settled = asyncio.Event()
        self._settled.set()

        # Agent Proc schedules CheckForJobs messages, not stored job payloads:
        self._queue = AgentProc(AgentProcConfig(
            concurrent=True, concurrency=max_concurrent_jobs, on_halt=self._on_halt,
        ))
        runner_id = "dispatch-only"
        self._queue.runner(runner_id, _DispatchOnlyRunner()).agent(
            self._JOB_CHECK_WORKER, runner_id, self._handle_check_for_jobs,
        )

    ###########################
    # Public Instance Methods #
    ###########################

    async def start(self) -> None:
        """Open the shared store and validate pending work before dispatch."""
        await self._store.start()
        self._store_started = True
        try:
            await self._validate_pending_agents()
            await self._queue.start(self._JOB_CHECK_WORKER, CheckForJobs())
        except BaseException:
            await self.stop(grace_ms=0)
            raise

    async def stop(self, grace_ms: int) -> None:
        """Halt dispatch, settle active attempts, and release the store."""
        await self._settle_attempts(grace_ms)
        if self._store_started:
            await self._store.close()
            self._store_started = False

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
            self._queue.send(self._JOB_CHECK_WORKER, CheckForJobs())

    ############################
    # Private Instance Methods #
    ############################

    async def _validate_pending_agents(self) -> None:
        """Reject startup with unrouteable work, independent of the storage backend."""
        # Historical jobs remain readable without their agent. Only pending
        # work must resolve against the startup registry before dispatch.
        filters = JobFilters(statuses=frozenset({JobStatus.PENDING}))
        missing: set[str] = set()
        before_id = None
        while True:
            page = await self._store.list_jobs(filters=filters, limit=200, before_id=before_id)
            missing.update(job.agent for job in page.items if not self.is_agent_registered(job.agent))
            before_id = page.next_before_id
            if before_id is None:
                break
        if missing:
            names = ", ".join(repr(name) for name in sorted(missing))
            raise ConfigurationError(f"Pending jobs reference unregistered agents: {names}.")

    # Worker lifecycle and job claims

    async def _settle_attempts(self, grace_ms: int) -> None:
        """Drain or interrupt attempts while the store is still open."""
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

    async def _on_halt(self, cause: object) -> None:
        """Contain unexpected actor errors while normal shutdown keeps its grace period."""
        if cause is not None:
            self._stop.set()
            self._interrupt.set()
            self._logger.error("The execution actor halted unexpectedly (%s).", type(cause).__name__)

    async def _handle_check_for_jobs(self, ctx: DispatchContext) -> None:
        """Handle one check and dispatch the claimed job in the same slot."""
        self._settled.clear()
        try:
            if not isinstance(ctx.task.data, CheckForJobs):
                self._logger.error(
                    "The job check worker received an unexpected message (%s).", type(ctx.task.data).__name__,
                )
                return
            try:
                job = await self._events.commit(self._claim_next, status_event)
            except StoreUnavailable:
                if not self._claim_failed:
                    self._logger.error("The store is unavailable. Job claiming is paused.")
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

    # Attempt execution and output

    async def _dispatch_job(self, job: Job) -> None:
        """Deliver a claimed job to its registered handler without another queue hop."""
        agent = self._agents.get(job.agent)
        if self._stop.is_set():
            outcome = _Outcome(error=JobError.interrupted())
        elif agent is None:
            self._logger.error("Job %d references unregistered agent %r.", job.id, job.agent)
            outcome = _Outcome(error=JobError.agent_not_registered())
        else:
            outcome = await self._attempt(job, agent)
        await self._finish(job, outcome)

    async def _attempt(self, job: Job, agent: Agent) -> _Outcome:
        """Supervise one runner and its output consumer through cleanup."""
        # The runner callback cannot await. A separate consumer drains its
        # queue, while the attempt owns cancellation and waits for cleanup.
        output = PromptOutput(self._capacity)
        producer = asyncio.create_task(self._invoke_agent(job, agent, output))
        consumer = asyncio.create_task(self._persist_output(job, output.read_next))
        overflow = asyncio.create_task(output.wait_for_overflow())
        interrupt = asyncio.create_task(self._interrupt.wait())
        try:
            await asyncio.wait({consumer, overflow, interrupt}, return_when=asyncio.FIRST_COMPLETED)
            # Check the actual event as the producer can fill the buffer and exit
            # before the event-waiting task gets its next loop turn.
            interrupted = self._interrupt.is_set() and not producer.done()
            consumer_failed = consumer.done() and (consumer.cancelled() or consumer.exception() is not None)
            if output.overflowed or interrupted or consumer_failed:
                output.close()
                if not producer.done():
                    producer.cancel()

            (produced,) = await asyncio.gather(producer, return_exceptions=True)
            try:
                await consumer
            except StoreUnavailable:
                self._logger.error("The store could not save output for job %d.", job.id)
                return _Outcome(error=JobError.output_store_failed())
            except Exception:
                self._logger.error("The output consumer failed for job %d.", job.id)
                return _Outcome(error=JobError.runner_failed())
            if output.overflowed:
                self._logger.error("The runner output buffer filled up for job %d.", job.id)
                return _Outcome(error=JobError.output_overflow())
            if interrupted or isinstance(produced, asyncio.CancelledError):
                return _Outcome(error=JobError.interrupted())
            if not isinstance(produced, str):
                return _Outcome(error=JobError.runner_failed())
            return _Outcome(response=produced)
        finally:
            for task in (producer, consumer, overflow, interrupt):
                if not task.done():
                    task.cancel()
            await asyncio.gather(producer, consumer, overflow, interrupt, return_exceptions=True)

    async def _invoke_agent(self, job: Job, agent: Agent, output: PromptOutput) -> str:
        """Run the agent and close its output buffer when it exits."""
        try:
            if self._stop.is_set():
                raise asyncio.CancelledError
            return await agent(job.prompt, runner=self._runner, emit=output.emit)
        finally:
            output.close()

    async def _persist_output(
        self, job: Job, read_next: Callable[[], Awaitable[PromptOutputEvent | None]],
    ) -> None:
        """Drain raw events, saving stdout before publishing or printing it."""
        while (event := await read_next()) is not None:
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

    # Terminal persistence and store retries

    async def _finish(self, job: Job, outcome: _Outcome) -> None:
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
                    self._logger.error(
                        "The store could not save the outcome for job %d. New claims are paused.", job.id,
                    )
                    reported = True
                if self._stop.is_set():
                    # Shutdown cannot wait indefinitely for a failed store.
                    # The durable backend recovers the still-processing row.
                    return
                await self._wait_for_store()
            else:
                if not saved:
                    self._logger.error("The terminal write was rejected for job %d's attempt.", job.id)
                    # A rejected attempt must never advance execution.
                    await self._stop.wait()
                return

    async def _save_terminal(self, job: Job, outcome: _Outcome) -> bool:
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
            await asyncio.wait_for(self._stop.wait(), self._STORE_RETRY_SECONDS)
        except TimeoutError:
            pass


@dataclass(frozen=True, slots=True)
class _Outcome:
    """The final response or public error to persist for an attempt."""

    response: str | None = None
    error: JobError | None = None


class _DispatchOnlyRunner(LLMRunner):
    """Satisfy Agent Proc's runner binding for a worker that only dispatches."""

    ###############
    # Constructor #
    ###############

    def __init__(self) -> None:
        """Initialize the binding used by the internal execution actor only."""
        super().__init__(LLMRunnerConfig(command=sys.executable))

    ###########################
    # Public Instance Methods #
    ###########################

    async def run(self, prompt: str, config: LLMRunnerRunConfig | None = None) -> LLMRunnerResult:
        """Reject direct model invocation because the stored job selects its agent."""
        raise RuntimeError("Execution must use the stored job's registered agent.")
