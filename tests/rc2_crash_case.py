"""Subprocess fixture that exits in the SQLite commit-to-wake window."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import sys
from unittest.mock import patch

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.server.config import ServerSettings
from prompt_server.storage.sqlite import SQLitePromptStore
from tests.support import TOKEN_ENV, ControlledRunner, make_server, wait

AFTER_COMMIT_EXIT = 86
INTERRUPTED = "active at crash"
OLDEST = "pending before crash"
UNSIGNALED = "committed without a wake"


async def crash_after_commit(path: Path) -> None:
    """Run the real job service, then kill the process before one submit can signal."""
    runner = ControlledRunner()
    interrupted = runner.script(INTERRUPTED)
    settings = ServerSettings(bearer_token_env=TOKEN_ENV, store_backend="sqlite", store_path=path)
    app = make_server(runner, settings=settings).build()
    create_job = SQLitePromptStore.create

    async def create(store: SQLitePromptStore, prompt: str, *, agent: str) -> PromptJobRecord:
        """Exit immediately after the target commit, bypassing all cleanup."""
        job = await create_job(store, prompt, agent=agent)
        if prompt == UNSIGNALED:
            os._exit(AFTER_COMMIT_EXIT)
        return job

    with patch.object(SQLitePromptStore, "create", create):
        async with app.router.lifespan_context(app):
            jobs = app.state.jobs
            await jobs.submit(agent="prompt", prompt=INTERRUPTED)
            await wait(interrupted.before)
            await jobs.submit(agent="prompt", prompt=OLDEST)
            await jobs.submit(agent="prompt", prompt=UNSIGNALED)
    raise AssertionError("The process did not exit at the commit boundary.")


if __name__ == "__main__":
    asyncio.run(crash_after_commit(Path(sys.argv[1])))
