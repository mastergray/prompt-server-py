"""Lock down the commit and subscription boundary owned by the job manager."""

import asyncio

import pytest

from prompt_server.storage.mock_store import MockStore
from tests.support import wait


@pytest.mark.asyncio
async def test_manager_coordinates_a_racing_commit_without_a_store_wrapper() -> None:
    """A subscription racing a terminal write receives the committed snapshot."""
    from prompt_server.jobs.prompt_job_manager import PromptJobManager

    committed, release, subscribing = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class GatedStore(MockStore):
        async def finish(self, *args, **kwargs) -> bool:
            """Hold the successful write open until subscription has tried to start."""
            saved = await super().finish(*args, **kwargs)
            committed.set()
            await wait(release)
            return saved

    backend = GatedStore()
    manager = PromptJobManager(backend)
    assert manager._store is backend
    await manager.start()
    async with asyncio.TaskGroup() as tasks:
        try:
            job = await manager.create("race", agent="prompt")
            active = await manager.claim_next()
            assert active is not None
            _, existing = await manager.subscribe(job.id)
            assert existing is not None
            write = tasks.create_task(manager.finish(active, response="committed"))
            await wait(committed)
            assert existing.empty()

            async def subscribe():
                """Mark when the subscriber attempts to join during the write."""
                subscribing.set()
                return await manager.subscribe(job.id)

            joining = tasks.create_task(subscribe())
            await wait(subscribing)
            assert not joining.done()
            release.set()
            assert await write
            snapshot, listener = await joining
            assert snapshot.status_label == "DONE" and snapshot.response == "committed"
            assert listener is None
            assert existing.get_nowait().status == "DONE"
        finally:
            release.set()
            await manager.close()


@pytest.mark.asyncio
async def test_manager_drops_a_slow_subscriber_without_publishing_failed_writes() -> None:
    """Reject stale writes quietly and keep a slow listener off the write path."""
    from dataclasses import replace

    from prompt_server.jobs.prompt_job_manager import PromptJobManager

    manager = PromptJobManager(MockStore(), subscriber_capacity=1)
    await manager.start()
    try:
        await manager.create("stream", agent="prompt")
        active = await manager.claim_next()
        assert active is not None
        _, slow = await manager.subscribe(active.id)
        _, current = await manager.subscribe(active.id)
        assert slow is not None and current is not None

        stale = replace(active, enqueue_sequence=0)
        assert not await manager.append_output(stale, "discard")
        assert not await manager.finish(stale, response="discard")
        assert slow.empty() and current.empty()

        assert await manager.append_output(active, "first")
        assert current.get_nowait().chunk == "first"
        assert await asyncio.wait_for(manager.append_output(active, "second"), timeout=1)
        assert slow.get_nowait() is None
        assert current.get_nowait().chunk == "second"
        assert (await manager.get(active.id)).response == "firstsecond"
    finally:
        await manager.close()
