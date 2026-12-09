"""SQLite configuration and recovery without Docker or provider credentials."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path

import pytest

from prompt_server import OutputSink, Runner
from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.server.config import ConfigurationError, ServerSettings, load_settings
from prompt_server.storage.sqlite import SQLitePromptStore
from prompt_server.storage.store import JobError, PromptStoreFilters
from tests.support import (
    TOKEN_ENV, ControlledRunner, failure, job_detail, local_client, make_server, submit, until_status, wait,
)
from tests.test_config import config_file


def sqlite_settings(path: Path) -> ServerSettings:
    return ServerSettings(bearer_token_env=TOKEN_ENV, store_backend="sqlite", store_path=path, shutdown_grace_ms=0)


def test_sqlite_config_resolves_path_relative_to_config_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "config"
    directory.mkdir()
    path = config_file(directory, {"bearer_token_env": TOKEN_ENV, "store": {"backend": "sqlite", "path": "queue.db"}})
    monkeypatch.chdir(tmp_path)
    settings = load_settings(path)
    assert settings.store_backend == "sqlite"
    assert settings.store_path == directory / "queue.db"
    assert not settings.store_path.exists()


@pytest.mark.parametrize("path_value", [None, "", " ", 5])
def test_sqlite_config_requires_database_path(tmp_path: Path, path_value: object) -> None:
    path = config_file(tmp_path, {"bearer_token_env": TOKEN_ENV, "store": {"backend": "sqlite", "path": path_value}})
    with pytest.raises(ConfigurationError):
        load_settings(path)


@pytest.mark.asyncio
async def test_sqlite_is_wal_and_http_output_is_committed_before_console(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    runner = ControlledRunner()
    run = runner.script("persist", result="authoritative")
    observed = asyncio.Event()
    receipts: list[PromptJobRecord | None] = []

    async def console(job_id: int, event: object) -> None:
        async with SQLitePromptStore(path) as separate_reader:
            receipts.append(await separate_reader.get(job_id))
        observed.set()

    async with local_client(make_server(runner, settings=sqlite_settings(path), console=console)) as client:
        job = await submit(client, "persist")
        await wait(run.before)
        await run.emit("stdout", "committed preview")
        await wait(observed)
        assert receipts[0] is not None and receipts[0].response == "committed preview"
        with sqlite3.connect(path) as db:
            assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        # The running job must not hold an open write transaction.
        pending = await submit(client, "queued during execution")
        assert pending["status"] == "PENDING"
        run.release()
        await until_status(client, pending["id"], "DONE")
        assert (await job_detail(client, job["id"]))["response"] == "authoritative"

    async with local_client(make_server(ControlledRunner(), settings=sqlite_settings(path))) as restarted:
        assert (await job_detail(restarted, job["id"]))["response"] == "authoritative"


async def seed_interrupted(path: Path) -> tuple[PromptJobRecord, PromptJobRecord, PromptJobRecord, PromptJobRecord]:
    async with SQLitePromptStore(path) as store:
        done = await store.create("finished", agent="prompt")
        active = await store.claim_next()
        assert active is not None and active.id == done.id
        assert await store.finish(done.id, active.enqueue_sequence, response="durable result")
        lost = await store.create("interrupted", agent="removed-active-agent")
        active = await store.claim_next()
        assert active is not None and active.id == lost.id
        assert await store.append_response(lost.id, active.enqueue_sequence, "partial output")
        first = await store.create("first pending", agent="prompt")
        second = await store.create("second pending", agent="prompt")
        return done, lost, first, second


@pytest.mark.asyncio
async def test_startup_recovers_processing_before_dispatch_and_never_retries_it(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    done, lost, first, second = await seed_interrupted(path)
    runner = ControlledRunner()
    gate = runner.script(first.prompt)
    async with local_client(make_server(runner, settings=sqlite_settings(path))) as client:
        await wait(gate.before)
        recovered = await job_detail(client, lost.id)
        assert recovered["status"] == "ERROR"
        assert recovered["error"] == {"code": "PROMPT_INTERRUPTED", "message": "The job was interrupted."}
        assert recovered["response"] == "partial output"
        assert recovered["started_at"] and recovered["finished_at"]
        assert (await job_detail(client, done.id))["response"] == "durable result"
        assert (await job_detail(client, second.id))["status"] == "PENDING"
        failure(await client.post(f"/prompt/{lost.id}/retry"), 409, "AGENT_NOT_REGISTERED")
        assert await job_detail(client, lost.id) == recovered
        late = await submit(client, "new after restart")
        assert late["id"] > second.id
        gate.release()
        await until_status(client, late["id"], "DONE")
    assert runner.calls == [first.prompt, second.prompt, "new after restart"]


@pytest.mark.asyncio
async def test_agent_validation_preserves_pending_work_and_terminal_history(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    async with SQLitePromptStore(path) as store:
        finished = await store.create("history", agent="retired")
        attempt = await store.claim_next()
        assert attempt is not None
        assert await store.finish(finished.id, attempt.enqueue_sequence, response="old answer")
        pending = await store.create("pending", agent="restore-me")
    attempted = ControlledRunner()
    with pytest.raises(ConfigurationError, match="restore-me"):
        async with local_client(make_server(attempted, settings=sqlite_settings(path))):
            pytest.fail("Startup accepted durable work with no agent")
    assert attempted.calls == []
    async with SQLitePromptStore(path) as store:
        assert await store.get(pending.id) == pending

    restored = ControlledRunner()

    async def restore_agent(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
        """Restore the named handler while keeping its custom runner."""
        return await restored.run(prompt, emit=emit)

    server = make_server(attempted, settings=sqlite_settings(path)).agent("restore-me", restore_agent)
    async with local_client(server) as client:
        assert (await job_detail(client, finished.id))["response"] == "old answer"
        await until_status(client, pending.id, "DONE")
    assert restored.calls == [pending.prompt] and attempted.calls == []


@pytest.mark.asyncio
async def test_retry_queue_position_and_attempt_guard_survive_reopening(tmp_path: Path) -> None:
    path = tmp_path / "queue.db"
    async with SQLitePromptStore(path) as store:
        job = await store.create("first", agent="prompt")
        attempt = await store.claim_next()
        assert attempt is not None
        assert await store.finish(job.id, attempt.enqueue_sequence, error=JobError("RUNNER_FAILED", "Failure."))
        second = await store.create("second", agent="prompt")
        retry = await store.retry_failed(job.id)
    async with SQLitePromptStore(path) as reopened:
        page = await reopened.list_jobs(filters=PromptStoreFilters(), limit=5)
        assert [item.id for item in page.items] == [second.id, job.id]
        next_job = await reopened.claim_next()
        assert next_job is not None and next_job.id == second.id
        current = await reopened.claim_next()
        assert current is not None and current.id == job.id and current.status_label == "PROCESSING"
        assert current.enqueue_sequence == retry.enqueue_sequence > second.enqueue_sequence
        assert not await reopened.append_response(job.id, attempt.enqueue_sequence, "stale")
        third = await reopened.create("third", agent="prompt")
        assert third.id > second.id and third.enqueue_sequence > current.enqueue_sequence
