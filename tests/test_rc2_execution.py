"""Acceptance tests for RC.2's store-to-execution handoff."""

from __future__ import annotations

import asyncio
from contextvars import ContextVar

import pytest
from agent_proc import AgentContext, AgentProc
from hive_queue import HIVE_QUEUE_CALLER, HiveQueueWorkerContext

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.storage.mock_store import MockStore
from tests.support import ControlledRunner, job_detail, local_client, make_server, submit, success, until_status, wait

pytestmark = pytest.mark.asyncio


async def test_http_controls_do_not_wait_for_the_single_execution_slot() -> None:
    """Accept and mutate stored jobs while the actor is busy, then drain in store order."""
    runner = ControlledRunner()
    failed = runner.script("retry me", error=RuntimeError("scripted failure"))
    retried = runner.script("retry me", result="retried")
    blocker = runner.script("occupy the slot")
    oldest = runner.script("oldest pending")

    async with local_client(make_server(runner)) as client:
        original = await submit(client, "retry me")
        await wait(failed.before)
        failed.release()
        await until_status(client, original["id"], "ERROR")
        await submit(client, "occupy the slot")
        await wait(blocker.before)

        # None of these requests may need the occupied slot to make progress.
        async with asyncio.timeout(3):
            waiting = await submit(client, "oldest pending")
            withdrawn = await submit(client, "cancel before claim")
            assert (await job_detail(client, waiting["id"]))["status"] == "PENDING"
            cancelled = success(await client.delete(f"/prompt/{withdrawn['id']}"))
            accepted = success(await client.post(f"/prompt/{original['id']}/retry"), 202)

        assert cancelled["status"] == "CANCELLED"
        assert (accepted["id"], accepted["status"]) == (original["id"], "PENDING")
        assert runner.calls == ["retry me", "occupy the slot"]
        blocker.release()
        await wait(oldest.before)
        assert not retried.before.is_set()
        oldest.release()
        await wait(retried.before)
        retried.release()
        assert (await until_status(client, original["id"], "DONE"))["response"] == "retried"
        assert (await job_detail(client, withdrawn["id"]))["status"] == "CANCELLED"

    assert runner.calls == ["retry me", "occupy the slot", "oldest pending", "retry me"]
    assert runner.max_active == 1


async def test_submit_after_empty_result_is_not_lost_while_slot_is_released() -> None:
    """Force a committed submit between the empty store snapshot and actor idling."""
    empty_snapshot, return_empty = asyncio.Event(), asyncio.Event()

    class GatedEmptyStore(MockStore):
        """Pause the first empty result after the store lock is free."""

        async def claim_next(self) -> PromptJobRecord | None:
            """Hold the empty snapshot so the next submission cannot be part of it."""
            job = await super().claim_next()
            if job is None and not empty_snapshot.is_set():
                empty_snapshot.set()
                await wait(return_empty)
            return job

    runner = ControlledRunner()
    run = runner.script("committed during empty check")
    async with local_client(make_server(runner, store_factory=GatedEmptyStore)) as client:
        try:
            await wait(empty_snapshot)
            saved = await asyncio.wait_for(submit(client, "committed during empty check"), timeout=3)
            assert saved["status"] == "PENDING"
            assert not run.before.is_set()
        finally:
            return_empty.set()

        # No second submission or synthetic wake should be necessary.
        await wait(run.before)
        run.release()
        await until_status(client, saved["id"], "DONE")
    assert runner.calls == ["committed during empty check"]


async def test_prompt_agent_consumes_the_wake_up_directly_and_tolerates_duplicate_wakes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Observe typed work delivery and replay it without duplicating a job."""
    from prompt_server.queue.agents.prompt_agent import CheckForWork
    registered: list[tuple[AgentProc, str]] = []
    delivered: list[HiveQueueWorkerContext] = []
    claims: list[tuple[int, str | None]] = []
    idle = asyncio.Event()
    current_actor: ContextVar[str | None] = ContextVar("execution_actor", default=None)
    register = AgentProc.worker
    runner_bindings: list[tuple[str, str]] = []
    register_agent = AgentProc.agent

    def observe_agent(proc: AgentProc, agent_id: str, runner_id: str, fn) -> AgentProc:
        """Record the registered runner and observe the native delivery context."""
        runner_bindings.append((agent_id, runner_id))

        async def observed(ctx: AgentContext) -> None:
            assert ctx.runner is proc.runners[runner_id]
            await fn(ctx)

        return register_agent(proc, agent_id, runner_id, observed)

    def observe_worker(proc: AgentProc, agent_id: str, fn) -> AgentProc:
        """Wrap the registered callback without replacing Agent Proc scheduling."""
        registered.append((proc, agent_id))

        async def observed(ctx: HiveQueueWorkerContext) -> None:
            """Track callback delivery and signal that the queue has settled."""
            delivered.append(ctx)
            marker = current_actor.set(agent_id)
            try:
                await fn(ctx)
            finally:
                current_actor.reset(marker)
                if not proc.in_flight and not proc.pending_count:
                    idle.set()

        return register(proc, agent_id, observed)

    class ObservedStore(MockStore):
        """Record successful store claims and which actor made them."""

        async def claim_next(self) -> PromptJobRecord | None:
            """Observe claims without substituting the store's FIFO logic."""
            job = await super().claim_next()
            if job is not None:
                claims.append((job.id, current_actor.get()))
            return job

    monkeypatch.setattr(AgentProc, "agent", observe_agent)
    monkeypatch.setattr(AgentProc, "worker", observe_worker)
    runner = ControlledRunner()
    held = runner.script("one stored attempt")
    async with local_client(make_server(runner, store_factory=ObservedStore)) as client:
        assert len(registered) == 1, "Expected a single registered queue entry point"
        proc, actor_id = registered[0]
        await wait(idle)
        assert actor_id == "prompt_agent" and len(proc.runners) == 1
        assert runner_bindings == [(actor_id, next(iter(proc.runners)))]
        assert proc.pending_count == 0
        assert proc.concurrent and proc.concurrency == 1
        assert not claims and not runner.calls
        assert [ctx.task.data for ctx in delivered] == [CheckForWork()]
        idle.clear()
        before = len(delivered)

        saved = await submit(client, "one stored attempt")
        await wait(held.before)
        assert len(delivered) == before + 1
        task = delivered[-1].task
        assert task.to == actor_id
        assert task.data == CheckForWork()
        assert claims == [(saved["id"], actor_id)]

        # Inject redundant real messages while the single invocation owns the slot.
        for _ in range(3):
            proc.send(actor_id, task.data, from_id=HIVE_QUEUE_CALLER)
        held.release()
        await wait(idle)
        assert (await job_detail(client, saved["id"]))["status"] == "DONE"
        assert claims == [(saved["id"], actor_id)]
        assert len(delivered) >= before + 4

    assert runner.calls == ["one stored attempt"]
