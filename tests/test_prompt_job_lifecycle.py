"""RC.2 Milestone 4.4 acceptance for job state and queue boundaries."""

from __future__ import annotations

import asyncio
from dataclasses import fields, is_dataclass
from importlib.util import find_spec
from inspect import signature

import pytest

from prompt_server import OutputSink, PromptOutputEvent, Runner, ServerSettings, create_server
from prompt_server.jobs.prompt_job_manager import PromptJobManager
from prompt_server.queue.prompt_queue import PromptQueue
from prompt_server.storage.mock_store import MockStore
from tests.support import TOKEN_ENV, ControlledRunner, local_client, submit, success, until_status, wait


def test_prompt_agent_module_owns_the_payload_free_wake_up() -> None:
    """A wake-up names neither a job nor the text that will be run."""
    from prompt_server.jobs.prompt_job_record import PromptJobRecord
    from prompt_server.queue.agents.prompt_agent import CheckForWork

    assert CheckForWork.__module__ == "prompt_server.queue.agents.prompt_agent"
    assert not hasattr(PromptJobRecord, "check_for_work")
    assert not fields(CheckForWork())
    assert find_spec("prompt_server.queue.prompt_queue_messages") is None


def test_queue_constructor_has_one_options_argument_and_no_observer_dependencies() -> None:
    """Only runtime dependencies and the typed options belong in the constructor."""
    from prompt_server.queue import prompt_queue
    from prompt_server.queue.prompt_queue_options import PromptQueueOptions

    assert is_dataclass(PromptQueueOptions)
    settings = PromptQueueOptions()
    assert (settings.runner_output_capacity, settings.max_concurrent_jobs) == (64, 1)
    assert set(signature(PromptQueue).parameters) == {"job_manager", "runner", "options"}
    assert callable(PromptQueue.check_for_jobs)
    assert not hasattr(prompt_queue, "_Outcome")
    assert not hasattr(prompt_queue, "_DispatchOnlyRunner")


@pytest.mark.parametrize(
    "invalid", [
        {"runner_output_capacity": 0}, {"runner_output_capacity": True},
        {"max_concurrent_jobs": -1}, {"max_concurrent_jobs": 1.5},
    ],
)
def test_queue_options_reject_non_positive_integer_limits(invalid: dict) -> None:
    """Protect queue limits for bare queues as well as server-launched ones."""
    from prompt_server.queue.prompt_queue_options import PromptQueueOptions

    with pytest.raises(ValueError):
        PromptQueueOptions(**invalid)


@pytest.mark.asyncio
async def test_queue_runs_without_console_or_sse_and_enforces_both_options() -> None:
    """A bare queue can run concurrent jobs with a one-chunk buffer per attempt."""
    from prompt_server.queue.prompt_queue_options import PromptQueueOptions

    class BurstRunner:
        """Send both chunks before the output drain can run."""

        async def run(self, prompt: str, *, emit: OutputSink) -> str:
            """Wait for both attempts, then overflow only the first attempt."""
            started.add(prompt)
            if len(started) == 2:
                concurrently_running.set()
            await wait(concurrently_running)
            emit(PromptOutputEvent("stdout", prompt))
            if prompt == "overflow":
                emit(PromptOutputEvent("stdout", "extra"))
            return prompt

    store = MockStore()
    started: set[str] = set()
    concurrently_running = asyncio.Event()
    queue = PromptQueue(
        PromptJobManager(store), BurstRunner(),
        options=PromptQueueOptions(max_concurrent_jobs=2, runner_output_capacity=1),
    )
    overflow = await store.create("overflow", agent="prompt")
    normal = await store.create("normal", agent="prompt")
    await queue.start()
    try:
        await wait(concurrently_running)
        async with asyncio.timeout(3):
            while True:
                failed, completed = await queue.read(overflow.id), await queue.read(normal.id)
                if failed.status_label == "ERROR" and completed.status_label == "DONE":
                    break
                await asyncio.sleep(0)
        assert failed.error.label == "RUNNER_FAILED"
        assert completed.response == "normal"
    finally:
        await queue.stop(grace_ms=0)


@pytest.mark.asyncio
async def test_retried_job_never_receives_chunks_from_old_callback() -> None:
    """A retained producer callback cannot write through a later attempt."""
    from prompt_server.jobs.prompt_job_record import PromptJobRecord

    runner = ControlledRunner()
    first = runner.script("same job", error=RuntimeError("first attempt"))
    second = runner.script("same job", result="second final")
    store = MockStore()
    callbacks: list[OutputSink] = []
    console_messages: list[tuple[int, PromptOutputEvent]] = []

    async def handler(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Keep the per-attempt callbacks to simulate a late first producer."""
        callbacks.append(emit)
        return await runner.run(prompt, emit=emit)

    async def console(job_id: int, event: PromptOutputEvent) -> None:
        """Record raw output seen by the server-side listener."""
        console_messages.append((job_id, event))

    from tests.test_composition import first_route

    server = (
        create_server(ServerSettings(bearer_token_env=TOKEN_ENV), store=store, runner=runner, console_sink=console)
        .agent("first", handler)
        .POST("/custom", first_route, status_code=202)
    )
    async with local_client(server) as client:
        job_id = (await submit(client, "same job", "/custom"))["id"]
        await wait(first.before)
        first.release()
        await until_status(client, job_id, "ERROR")
        failed = await store.get(job_id)
        assert type(failed) is PromptJobRecord

        assert success(await client.post(f"/prompt/{job_id}/retry"), 202)["id"] == job_id
        await wait(second.before)
        assert callbacks[0] is not callbacks[1]
        callbacks[0](PromptOutputEvent("stdout", "late first output"))
        await second.emit("stderr", "operator only")
        await second.emit("stdout", "new preview")
        second.release()
        assert (await until_status(client, job_id, "DONE"))["response"] == "second final"
        completed = await store.get(job_id)
        assert completed.enqueue_sequence != failed.enqueue_sequence
        assert console_messages == [
            (job_id, PromptOutputEvent("stderr", "operator only")),
            (job_id, PromptOutputEvent("stdout", "new preview")),
        ]
