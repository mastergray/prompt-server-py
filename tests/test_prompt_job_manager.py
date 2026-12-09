"""Acceptance coverage for the store-bound job manager."""

from dataclasses import is_dataclass

import pytest

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.store import PromptStoreFilters, PromptStorePage


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["memory", "sqlite"])
async def test_manager_returns_normalized_jobs_and_the_store_page(backend, tmp_path):
    """Read detached job data and continue a filtered page through the manager."""
    from prompt_server.jobs.prompt_job_manager import PromptJobManager

    store = MockStore() if backend == "memory" else SQLitePromptStore(tmp_path / "manager.sqlite")
    manager = PromptJobManager(store)
    await manager.start()
    try:
        first = await manager.create("first", agent="prompt")
        second = await manager.create("second", agent="prompt")
        assert type(first) is PromptJobRecord and is_dataclass(first)
        assert type(await store.get(first.id)) is PromptJobRecord
        first.prompt = "local edit"
        assert (await manager.get(first.id)).prompt == "first"

        filters = PromptStoreFilters(statuses=frozenset({"PENDING"}))
        page = await manager.list_jobs(filters=filters, limit=1)
        assert type(page) is PromptStorePage
        assert page.items == (second,)
        assert page.next_before_id == second.id
        remaining = await manager.list_jobs(filters=filters, limit=1, before_id=page.next_before_id)
        assert [job.prompt for job in remaining.items] == ["first"]
        assert remaining.next_before_id is None
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_managers_isolate_stores_and_committed_changes():
    """Use identical job IDs without sharing data or output subscriptions."""
    from prompt_server.jobs.prompt_job_manager import PromptJobManager
    from prompt_server.jobs.prompt_job_manager_event import PromptJobManagerEvent

    left, right = PromptJobManager(MockStore()), PromptJobManager(MockStore())
    await left.start()
    await right.start()
    try:
        assert (await left.create("left", agent="prompt")).id == (await right.create("right", agent="prompt")).id
        snapshot, listener = await left.subscribe(1)
        assert snapshot.prompt == "left" and listener is not None
        active = await right.claim_next()
        assert active is not None and active.prompt == "right"
        assert await right.append_output(active, "right only")
        assert listener.empty()

        active = await left.claim_next()
        assert active is not None and active.prompt == "left"
        event = await listener.get()
        assert type(event) is PromptJobManagerEvent and event.status == "PROCESSING"
        assert await left.append_output(active, "committed")
        assert (await left.get(active.id)).response == (await listener.get()).chunk == "committed"
        left.unsubscribe(active.id, listener)
    finally:
        await left.close()
        await right.close()
