"""Manage prompt jobs from admission through the final attempt write."""

# Resolve annotations lazily while wiring the queue and runner modules.
from __future__ import annotations

import asyncio  # Coordinate attempt tasks, output draining, and shutdown.
import logging  # Record operator diagnostics under this module's name.
from collections.abc import Awaitable, Callable  # Type the output drain.
from typing import ClassVar, Self  # Mark queue constants and preserve fluent registration types.

from agent_proc import AgentProc, AgentProcConfig  # Configure the single scheduling worker.

from ..jobs.prompt_job_record import PromptJobRecord  # Work with normalized job data.
from ..jobs.prompt_job_error import PromptJobError  # Construct the public error saved on failed jobs.
from ..jobs.prompt_job_manager import PromptJobManager  # Delegate job I/O and store lifecycle.
from ..server.config import ConfigurationError  # Reject unresolved pending handlers at startup.
from ..storage.prompt_store_filters import PromptStoreFilters  # Specify jobs to list.
from ..storage.prompt_store_page import PromptStorePage  # Type paginated job results.
from ..storage.prompt_store import StoreUnavailable  # Type the store boundary.
from .agents import Agent, register_handler  # Validate and store named job handlers.
from .agents.prompt_agent import CheckForWork, PromptAgent, RunPrompt  # Bind and wake the worker.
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
        self, job_manager: PromptJobManager, runner: Runner, *, options: PromptQueueOptions | None = None,
    ) -> None:
        """Bind the actor and initialize lifecycle and storage guards."""

        # Schedule job and lifecycle operations without holding the store:
        self._jobs = job_manager

        # Give explicit handlers the same runner instance that Agent Proc delegates to:
        self._runner = runner

        # Resolve stored agent names from one registry that freezes at startup:
        self._agents: dict[str, Agent] = {}
        self._registration_frozen = False

        # Set admission and attempt limits and hold optional operator-facing output listeners:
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
        await self._jobs.start()
        self._store_started = True
        try:
            await self._validate_pending_agents()
            await self._queue.start(PromptAgent.AGENT_ID, CheckForWork())
        except BaseException:
            await self.stop(grace_ms=0)
            raise

    async def stop(self, grace_ms: int) -> None:
        """Halt dispatch, settle active attempts, and release the store."""
        await self._settle_attempts(grace_ms)
        if self._store_started:
            await self._jobs.close()
            self._store_started = False

    def is_agent_registered(self, name: str) -> bool:
        """Check the same handler resolution used to dispatch claimed jobs."""
        return name == PromptAgent.HANDLER_ID or name in self._agents

    async def submit(self, *, agent: str, prompt: str) -> PromptJobRecord:
        """Validate admission, persist the job, and request a worker check."""
        self._ensure_accepting()
        self._require_agent(agent)
        self._validate_prompt(prompt)
        return await self._persist_and_check(self._jobs.create(prompt, agent=agent))

    async def read(self, job_id: int) -> PromptJobRecord:
        """Read the latest job snapshot or report that the job does not exist."""
        job = await self._jobs.get(job_id)
        if job is None:
            raise PromptJobError.prompt_not_found()
        return job

    async def list_jobs(
        self, *, filters: PromptStoreFilters, limit: int, before_id: int | None = None,
    ) -> PromptStorePage:
        """Read a page of snapshots without scheduling work."""
        return await self._jobs.list_jobs(filters=filters, limit=limit, before_id=before_id)

    async def cancel(self, job_id: int) -> PromptJobRecord:
        """Cancel a pending job if the store still permits the transition."""
        self._ensure_accepting()
        job = await self.read(job_id)
        return await self._jobs.cancel(job.id)

    async def retry(self, job_id: int) -> PromptJobRecord:
        """Requeue a failed job for its original handler before waking the worker."""
        self._ensure_accepting()
        job = await self.read(job_id)
        if job.status != PromptJobRecord.STATUS["ERROR"]:
            raise PromptJobError.retry_not_allowed()
        self._require_agent(job.agent)
        return await self._persist_and_check(self._jobs.retry(job.id))

    def check_for_jobs(self) -> None:
        """Request a job check without waiting for the worker."""
        if not self._queue.is_active or self._stop.is_set() or self._terminal_blockers:
            return
        # A running check and a queued check are distinct. A submit after
        # the worker sees an empty snapshot must be able to queue a new check.
        if not self._queue.pending_count:
            self._queue.send(PromptAgent.AGENT_ID, CheckForWork())

    ############################
    # Private Instance Methods #
    ############################

    # Job admission

    def _ensure_accepting(self) -> None:
        """Prevent new job mutations outside the queue's active lifetime."""
        if self._stop.is_set() or not self._queue.is_active:
            raise StoreUnavailable("The job queue is not accepting operations.")

    def _require_agent(self, name: str) -> None:
        """Reject an assignment if no handler can run it."""
        if not self.is_agent_registered(name):
            raise PromptJobError.agent_not_registered()

    def _validate_prompt(self, prompt: str) -> None:
        """Require nonblank UTF-8 text within the configured job size limit."""
        if not isinstance(prompt, str) or not prompt.strip() or "\x00" in prompt:
            raise PromptJobError.invalid_prompt("A nonblank prompt without NUL is required.")
        try:
            size = len(prompt.encode("utf-8"))
        except UnicodeError:
            raise PromptJobError.invalid_prompt("The prompt is not valid UTF-8 text.") from None
        if size > self._options.max_prompt_bytes:
            raise PromptJobError.invalid_prompt("The prompt exceeds the byte limit.")

    async def _persist_and_check(self, write: Awaitable[PromptJobRecord]) -> PromptJobRecord:
        """Request a worker check once the store write settles, even on cancellation."""
        try:
            saved = await write
        except asyncio.CancelledError:
            # An already-started write can commit before reporting cancellation.
            self.check_for_jobs()
            raise
        self.check_for_jobs()
        return saved

    async def _validate_pending_agents(self) -> None:
        """Reject startup with unrouteable work, independent of the storage backend."""
        # Historical jobs remain readable without their agent. Only pending
        # work must resolve against the startup registry before dispatch.
        filters = PromptStoreFilters(statuses=frozenset({"PENDING"}))
        missing: set[str] = set()
        before_id = None
        while True:
            page = await self.list_jobs(filters=filters, limit=200, before_id=before_id)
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

    async def _claim_next(self) -> PromptJobRecord | None:
        """Apply the claim guard and return the next job to the prompt agent."""
        self._settled.clear()
        try:
            async with self._transition:
                if self._stop.is_set() or self._terminal_blockers:
                    return None
                job = await self._jobs.claim_next()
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

    async def _run_attempt(self, job: PromptJobRecord, run_prompt: RunPrompt) -> None:
        """Supervise the claimed job and save its result before requesting more work."""
        handler = self._agents.get(job.agent)
        if self._stop.is_set():
            result = PromptJobError.interrupted()
        elif handler is not None:
            async def run_custom(emit: OutputSink) -> str:
                """Call the explicitly registered handler with the configured runner."""
                return await handler(job.prompt, runner=self._runner, emit=emit)

            result = await self._execute_attempt(job, run_custom)
        elif job.agent == PromptAgent.HANDLER_ID:
            result = await self._execute_attempt(job, run_prompt)
        else:
            self._logger.error("Job %d references unregistered agent %r.", job.id, job.agent)
            result = PromptJobError.agent_not_registered()

        await self._finish(job, result)
        self.check_for_jobs()

    async def _execute_attempt(self, job: PromptJobRecord, run_prompt: RunPrompt) -> str | PromptJobError:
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
                return PromptJobError.output_store_failed()
            except Exception:
                self._logger.error("The output consumer failed for job %d.", job.id)
                return PromptJobError.runner_failed()
            if output.overflowed:
                self._logger.error("The runner output buffer filled up for job %d.", job.id)
                return PromptJobError.output_overflow()
            if interrupted or isinstance(produced, asyncio.CancelledError):
                return PromptJobError.interrupted()
            if not isinstance(produced, str):
                return PromptJobError.runner_failed()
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
        self, job: PromptJobRecord, read_next: Callable[[], Awaitable[PromptOutputEvent | None]],
    ) -> None:
        """Drain raw events, saving stdout before publishing or printing it."""
        while (event := await read_next()) is not None:
            if event.stream == "stdout":
                # Persist before SSE or console delivery. Stderr goes
                # only to the console and never enters the job preview.
                saved = await self._jobs.append_output(job, event.chunk)
                if not saved:
                    raise StoreUnavailable("The attempt could not save its output.")
            for listener in tuple(self._output_listeners):
                await listener(job.id, event)

    # Terminal persistence and store retries

    async def _finish(self, job: PromptJobRecord, result: str | PromptJobError) -> None:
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

    async def _save_terminal(self, job: PromptJobRecord, result: str | PromptJobError) -> bool:
        """Attempt the terminal write and update the barrier on new claims."""
        response = result if isinstance(result, str) else None
        error = result if isinstance(result, PromptJobError) else None
        key = (job.id, job.enqueue_sequence)
        async with self._transition:
            try:
                saved = await self._jobs.finish(job, response=response, error=error)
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
