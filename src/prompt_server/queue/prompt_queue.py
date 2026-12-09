"""Claim stored jobs and hold their Agent Proc slot through the final write."""

# Resolve annotations lazily while wiring the queue and runner modules.
from __future__ import annotations

import asyncio  # Coordinate attempt tasks, output draining, and shutdown.
import logging  # Record operator diagnostics under this module's name.
from collections.abc import Awaitable, Callable  # Type the output drain.
from typing import ClassVar, Self  # Mark queue constants and preserve fluent registration types.

from agent_proc import AgentProc, AgentProcConfig  # Configure the single scheduling worker.

from ..jobs.job_error import JobError  # Construct the public error saved on failed jobs.
from ..jobs.prompt_job import JobStatus, PromptJob  # Read attempt snapshots and create typed wake-ups.
from ..server.config import ConfigurationError  # Reject unresolved pending handlers at startup.
from ..storage.store import JobFilters, PromptStore, StoreUnavailable  # Own claims and writes through the store.
from .agents import Agent, register_handler  # Validate and store named job handlers.
from .agents.prompt_agent import PromptAgent, RunPrompt  # Bind the worker to the runner and attempt callbacks.
from .prompt_output import OutputListener, OutputSink, PromptOutput, PromptOutputEvent  # Handle raw output.
from .prompt_queue_options import PromptQueueOptions  # Apply independent chunk and concurrency limits.
from .runner.agent_proc_runner import AgentProcRunner  # Connect the configured runner to Agent Proc.
from .runner.prompt_runner import Runner  # Type the shared runner supplied to job handlers.


class PromptQueue:
    """Schedule stored jobs and run named agents with one shared runner."""

    ################
    # Class Fields #
    ################

    _logger: ClassVar[logging.Logger] = logging.getLogger(__name__)
    _STORE_RETRY_SECONDS: ClassVar[float] = 0.1
    _RUNNER_ID: ClassVar[str] = "prompt_runner"

    ###############
    # Constructor #
    ###############

    def __init__(
        self, store: PromptStore, runner: Runner, *, options: PromptQueueOptions | None = None,
    ) -> None:
        """Bind the actor and initialize lifecycle and storage guards."""

        # Jobs shares this backlog, but the queue opens and closes it:
        self._store = store

        # Give explicit handlers the same runner instance that Agent Proc delegates to:
        self._runner = runner

        # Resolve stored agent names from one registry that freezes at startup:
        self._agents: dict[str, Agent] = {}
        self._registration_frozen = False

        # Set both attempt limits and hold optional operator-facing output listeners:
        self._options = options if options is not None else PromptQueueOptions()
        self._output_listeners: list[OutputListener] = []

        # Order claims against terminal writes so failed results block subsequent starts:
        self._transition = asyncio.Lock()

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

        # Bind this queue's execution callbacks to the prompt worker registration:
        self._queue = AgentProc(AgentProcConfig(
            concurrent=True, concurrency=self._options.max_concurrent_jobs, on_halt=self._on_halt,
        ))
        self._queue.runner(self._RUNNER_ID, AgentProcRunner(runner))
        PromptAgent.registerTo(
            self._queue, self._RUNNER_ID,
            claim_next=self._claim_next, run_attempt=self._run_attempt, slot_released=self._slot_released,
        )

    ###########################
    # Public Instance Methods #
    ###########################

    def agent(self, name: str, handler: Agent) -> Self:
        """Register a handler before startup without adding an execution worker."""
        if self._registration_frozen:
            raise ConfigurationError("Agent registration closes when queue startup begins.")
        register_handler(self._agents, name, handler)
        return self

    def listen_to_output(self, listener: OutputListener) -> None:
        """Register an operator-facing listener without exposing the attempt buffer."""
        self._output_listeners.append(listener)

    async def start(self) -> None:
        """Open the shared store and validate pending work before dispatch."""
        self._registration_frozen = True
        await self._store.start()
        self._store_started = True
        try:
            await self._validate_pending_agents()
            await self._queue.start(PromptAgent.AGENT_ID, PromptJob.check_for_work())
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
        """Check the same handler resolution used to dispatch claimed jobs."""
        return name == PromptAgent.HANDLER_ID or name in self._agents

    def check_for_jobs(self) -> None:
        """Request a job check without waiting for the worker."""
        if not self._queue.is_active or self._stop.is_set() or self._terminal_blockers:
            return
        # A running check and a queued check are distinct. A submit after
        # the worker sees an empty snapshot must be able to queue a new check.
        if not self._queue.pending_count:
            self._queue.send(PromptAgent.AGENT_ID, PromptJob.check_for_work())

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

    async def _claim_next(self) -> PromptJob | None:
        """Apply the claim guard and return the next job to the prompt agent."""
        self._settled.clear()
        try:
            async with self._transition:
                if self._stop.is_set() or self._terminal_blockers:
                    return None
                job = await self._store.claim_next()
        except StoreUnavailable:
            if not self._claim_failed:
                self._logger.error("The store is unavailable. Job claiming is paused.")
            self._claim_failed = True
            await self._wait_for_store()
            self.check_for_jobs()
            return None

        self._claim_failed = False
        if job is not None and self._queue.in_flight < self._queue.concurrency:
            # Spare slots can check for work while this job runs.
            self.check_for_jobs()
        return job

    def _slot_released(self) -> None:
        """Wake shutdown when the prompt agent releases the last slot."""
        if not self._queue.in_flight:
            self._settled.set()

    # Attempt execution and output

    async def _run_attempt(self, job: PromptJob, run_prompt: RunPrompt) -> None:
        """Supervise the claimed job and save its result before requesting more work."""
        handler = self._agents.get(job.agent)
        if self._stop.is_set():
            result = JobError.interrupted()
        elif handler is not None:
            async def run_custom(emit: OutputSink) -> str:
                """Call the explicitly registered handler with the configured runner."""
                return await handler(job.prompt, runner=self._runner, emit=emit)

            result = await self._execute_attempt(job, run_custom)
        elif job.agent == PromptAgent.HANDLER_ID:
            result = await self._execute_attempt(job, run_prompt)
        else:
            self._logger.error("Job %d references unregistered agent %r.", job.id, job.agent)
            result = JobError.agent_not_registered()

        await self._finish(job, result)
        self.check_for_jobs()

    async def _execute_attempt(self, job: PromptJob, run_prompt: RunPrompt) -> str | JobError:
        """Supervise one runner and its output consumer through cleanup."""
        # The runner callback cannot await. A separate consumer drains its
        # queue, while the attempt owns cancellation and waits for cleanup.
        output = PromptOutput(self._options.runner_output_capacity)
        producer = asyncio.create_task(self._invoke_prompt(run_prompt, output))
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
                return JobError.output_store_failed()
            except Exception:
                self._logger.error("The output consumer failed for job %d.", job.id)
                return JobError.runner_failed()
            if output.overflowed:
                self._logger.error("The runner output buffer filled up for job %d.", job.id)
                return JobError.output_overflow()
            if interrupted or isinstance(produced, asyncio.CancelledError):
                return JobError.interrupted()
            if not isinstance(produced, str):
                return JobError.runner_failed()
            return produced
        finally:
            for task in (producer, consumer, overflow, interrupt):
                if not task.done():
                    task.cancel()
            await asyncio.gather(producer, consumer, overflow, interrupt, return_exceptions=True)

    async def _invoke_prompt(self, run_prompt: RunPrompt, output: PromptOutput) -> str:
        """Execute the prompt and close its output buffer when it exits."""
        def on_prompt_output(event: PromptOutputEvent) -> None:
            """Hand the raw chunk to this attempt's private buffer."""
            output.emit(event)

        try:
            if self._stop.is_set():
                raise asyncio.CancelledError
            return await run_prompt(on_prompt_output)
        finally:
            output.close()

    async def _persist_output(
        self, job: PromptJob, read_next: Callable[[], Awaitable[PromptOutputEvent | None]],
    ) -> None:
        """Drain raw events, saving stdout before publishing or printing it."""
        while (event := await read_next()) is not None:
            if event.stream == "stdout":
                # Persist before SSE or console delivery. Stderr goes
                # only to the console and never enters the job preview.
                saved = await self._store.append_response(job.id, job.enqueue_sequence, event.chunk)
                if not saved:
                    raise StoreUnavailable("The attempt could not save its output.")
            for listener in tuple(self._output_listeners):
                await listener(job.id, event)

    # Terminal persistence and store retries

    async def _finish(self, job: PromptJob, result: str | JobError) -> None:
        """Save the outcome, retrying the write rather than rerunning the job."""
        reported = False
        while True:
            try:
                saved = await self._save_terminal(job, result)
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

    async def _save_terminal(self, job: PromptJob, result: str | JobError) -> bool:
        """Attempt the terminal write and update the barrier on new claims."""
        response = result if isinstance(result, str) else None
        error = result if isinstance(result, JobError) else None
        key = (job.id, job.enqueue_sequence)
        async with self._transition:
            try:
                saved = await self._store.finish(job.id, job.enqueue_sequence, response=response, error=error)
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
