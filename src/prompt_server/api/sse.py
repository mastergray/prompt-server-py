"""Project committed job changes into the HTTP event stream."""

# Allow stream methods to refer to the supporting SSE frame type.
from __future__ import annotations

import asyncio  # Wait for updates and send keep-alives while the stream is idle.
import json  # Encode an event frame's JSON payload.
from collections.abc import AsyncIterator  # Type the streamed frame sequence.
from dataclasses import dataclass  # Keep projected SSE frames immutable.
from typing import Self  # Preserve the response type when opening a subscription.

from fastapi import Request  # Resolve the application-owned change feed.
from starlette.responses import StreamingResponse  # Send frames without assembling a full response body.
from starlette.types import Receive, Scope, Send  # Release subscriptions when an ASGI response ends.

from ..jobs.prompt_job_record import PromptJobRecord  # Serialize job snapshots and state changes.
from ..jobs.prompt_job_manager_event import PromptJobManagerEvent  # Receive committed job changes.
from ..jobs.prompt_job_error import PromptJobError  # Encode public job errors.
from ..jobs.prompt_job_manager import PromptJobManager  # Subscribe without accessing storage.
from .routes import serialize_job  # Use the same snapshot as ordinary HTTP reads.

SUBSCRIBER_CAPACITY = 64
KEEPALIVE_SECONDS = 15.0


class JobEventResponse(StreamingResponse):
    """Stream one job and unregister its listener on close or disconnect."""

    ###############
    # Constructor #
    ###############

    def __init__(
        self, jobs: PromptJobManager, job: PromptJobRecord, listener: asyncio.Queue[PromptJobManagerEvent | None] | None,
    ) -> None:
        """Create the HTTP stream from a snapshot and its optional live subscription."""
        snapshot = Event(job.id, "snapshot", serialize_job(job), terminal=job.status in PromptJobRecord.TERMINAL_STATUSES)
        super().__init__(
            self._frames(snapshot, listener), media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

        # Retain the subscription identity so response teardown can release it:
        self._jobs = jobs
        self._job_id = job.id
        self._listener = listener

    ###########################
    # Public Instance Methods #
    ###########################

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve the HTTP stream and unregister it even when a client disconnects."""
        try:
            await super().__call__(scope, receive, send)
        finally:
            if self._listener is not None:
                self._jobs.unsubscribe(self._job_id, self._listener)

    #################
    # Class Methods #
    #################

    @classmethod
    async def open(cls, jobs: PromptJobManager, job_id: int) -> Self:
        """Acquire a committed job and render its snapshot."""
        job, listener = await jobs.subscribe(job_id)
        try:
            return cls(jobs, job, listener)
        except Exception:
            if listener is not None:
                jobs.unsubscribe(job_id, listener)
            raise

    ##################
    # Static Methods #
    ##################

    @staticmethod
    async def _frames(snapshot: Event, listener: asyncio.Queue[PromptJobManagerEvent | None] | None) -> AsyncIterator[str]:
        """Yield the snapshot, committed updates, and idle comments until the stream ends."""
        yield snapshot.encode()
        if listener is None:
            return
        while True:
            try:
                async with asyncio.timeout(KEEPALIVE_SECONDS):
                    change = await listener.get()
            except TimeoutError:
                yield ": keep-alive\n\n"
                continue
            if change is None:
                return
            event = _project(change)
            yield event.encode()
            if event.terminal:
                return


@dataclass(frozen=True, slots=True)
class Event:
    """An HTTP event frame and its terminal marker."""

    ###################
    # Instance Fields #
    ###################

    # Identify the job whose subscription produced this frame:
    job_id: int

    # Set the SSE event name and the payload encoded as JSON:
    name: str
    data: dict[str, object]

    # End the stream once the client receives this frame:
    terminal: bool = False

    ###########################
    # Public Instance Methods #
    ###########################

    def encode(self) -> str:
        """Serialize a single SSE frame terminated by a blank line."""
        payload = json.dumps(self.data, separators=(",", ":"))
        return f"event: {self.name}\ndata: {payload}\n\n"


def _project(change: PromptJobManagerEvent) -> Event:
    """Turn a transport-neutral change into the existing SSE payload."""
    if change.status is None:
        return Event(change.job_id, "output", {"id": change.job_id, "stream": "stdout", "chunk": change.chunk})
    return _status(change.job_id, change.status, change.response, change.error)


def _status(job_id: int, status: str, response: str | None, error: PromptJobError | None) -> Event:
    """Encode a state transition with only its existing public fields."""
    payload: dict[str, object] = {"id": job_id, "status": status}
    if status == "DONE":
        payload["response"] = response
    elif error is not None:
        payload["error"] = {"code": error.label, "message": error.message}
    return Event(job_id, "status", payload, terminal=PromptJobRecord.STATUS[status] in PromptJobRecord.TERMINAL_STATUSES)


async def stream_prompt_events(id: int, request: Request) -> StreamingResponse:
    """Subscribe to the job and stream its committed updates through HTTP."""
    jobs: PromptJobManager = request.app.state.job_events
    return await JobEventResponse.open(jobs, id)
