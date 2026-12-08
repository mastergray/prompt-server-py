"""The single-reader interface for one attempt's streamed runner response."""

from __future__ import annotations

import asyncio

import pytest

from prompt_server.queue import prompt_output


@pytest.mark.asyncio
async def test_read_next_drains_accepted_chunks_in_fifo_order_after_close() -> None:
    """Closing the writer preserves queued chunks and ends only after draining."""
    output = prompt_output.PromptOutput(capacity=2)
    read_next = output.read_next
    first = prompt_output.PromptOutputEvent("stdout", "first")
    second = prompt_output.PromptOutputEvent("stderr", "second")
    output.emit(first)
    output.emit(second)
    output.close()
    output.emit(prompt_output.PromptOutputEvent("stdout", "too late"))

    async with asyncio.timeout(3):
        assert await read_next() == first
        assert await read_next() == second
        assert await read_next() is None
        assert await read_next() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("close_empty", [False, True], ids=["emit", "close"])
async def test_read_next_waits_on_an_open_empty_buffer_and_wakes(
    close_empty: bool,
) -> None:
    """An empty buffer pauses its reader until a chunk arrives or the owner closes it."""
    output = prompt_output.PromptOutput(capacity=1)
    read_next = output.read_next
    waiting = asyncio.Event()
    event = prompt_output.PromptOutputEvent("stdout", "chunk")

    async def read() -> prompt_output.PromptOutputEvent | None:
        waiting.set()
        return await read_next()

    reader = asyncio.create_task(read())
    try:
        await asyncio.wait_for(waiting.wait(), timeout=3)
        assert not reader.done()
        if close_empty:
            output.close()
            assert await asyncio.wait_for(reader, timeout=3) is None
        else:
            output.emit(event)
            assert await asyncio.wait_for(reader, timeout=3) == event
    finally:
        output.close()
        await asyncio.gather(reader, return_exceptions=True)
