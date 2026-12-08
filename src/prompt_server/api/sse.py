"""Live job events with an atomic snapshot-to-subscription boundary."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
import json
from typing import TypeVar

from fastapi import Request
from starlette.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from .routes import serialize_job
from ..storage.store import Job, JobError, JobOperationError, JobStatus, PromptStore, StoreUnavailable

SUBSCRIBER_CAPACITY = 64
KEEPALIVE_SECONDS = 15.0
_TERMINAL = frozenset({JobStatus.DONE, JobStatus.ERROR, JobStatus.CANCELLED})
_T = TypeVar("_T")


@dataclass(frozen=True, slots=True)
class Event:
    """A named, job-scoped SSE payload and its terminal marker."""

    job_id: int
    name: str
    data: dict[str, object]
    terminal: bool = False

    def encode(self) -> str:
        """Serialize the event as one SSE frame terminated by a blank line."""
        payload = json.dumps(self.data, separators=(",", ":"))
        return f"event: {self.name}\ndata: {payload}\n\n"


def status_event(job: Job | None) -> Event | None:
    """Project a successful job transition to a status event."""
    if job is None:
        return None
    return _status(job.id, job.status, job.response, job.error)


def outcome_event(job_id: int, response: str | None, error: JobError | None) -> Event:
    """Project a committed terminal write without issuing an extra store read."""
    return _status(job_id, JobStatus.ERROR if error else JobStatus.DONE, response, error)


def _status(job_id: int, status: JobStatus, response: str | None, error: JobError | None) -> Event:
    payload: dict[str, object] = {"id": job_id, "status": status.value}
    if status is JobStatus.DONE:
        payload["response"] = response
    elif error is not None:
        payload["error"] = {"code": error.code, "message": error.message}
    return Event(job_id, "status", payload, terminal=status in _TERMINAL)


class JobEvents:
    """Coordinate committed mutations with snapshot reads, never socket writes."""

    def __init__(self, store: PromptStore) -> None:
        """Initialize the subscription registry and shared commit boundary."""
        self._store = store
        # Subscription must see each change either in its snapshot or as an
        # event. Reads for ordinary HTTP detail don't register a listener.
        self._boundary = asyncio.Lock()
        self._subscribers: dict[int, set[asyncio.Queue[Event | None]]] = {}
        self._closed = False

    ######################################
    # Committed writes and subscriptions #
    ######################################

    async def commit(
        self, operation: Callable[[], Awaitable[_T]], project: Callable[[_T], Event | None],
    ) -> _T:
        """Publish only after a successful store operation inside the snapshot boundary."""
        async with self._boundary:
            async def write() -> _T:
                saved = await operation()
                if event := project(saved):
                    self._publish(event)
                return saved

            # An HTTP client can disconnect while SQLite is committing. Let
            # the write and its publication settle together before unlocking.
            task = asyncio.create_task(write())
            cancelled = False
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    cancelled = True
                except Exception:
                    break
            if cancelled:
                if not task.cancelled():
                    task.exception()
                raise asyncio.CancelledError
            return task.result()

    async def open(self, job_id: int) -> JobEventResponse:
        """Read the snapshot and register its following events as one operation."""
        async with self._boundary:
            if self._closed:
                raise StoreUnavailable("Job events are shutting down.")
            job = await self._store.get(job_id)
            if job is None:
                raise JobOperationError("PROMPT_NOT_FOUND", "No job has that ID.")
            snapshot = Event(job.id, "snapshot", serialize_job(job), terminal=job.status in _TERMINAL)
            queue: asyncio.Queue[Event | None] | None = None
            if not snapshot.terminal:
                queue = asyncio.Queue(maxsize=SUBSCRIBER_CAPACITY)
                self._subscribers.setdefault(job_id, set()).add(queue)
            return JobEventResponse(self, snapshot, queue)

    ########################
    # Subscription cleanup #
    ########################

    def close(self) -> None:
        """End streams still open after the dispatcher has shut down."""
        self._closed = True
        for listeners in self._subscribers.values():
            for queue in listeners:
                self._end(queue)
        self._subscribers.clear()

    def leave(self, job_id: int, queue: asyncio.Queue[Event | None]) -> None:
        """Remove one subscriber without affecting its job or other listeners."""
        listeners = self._subscribers.get(job_id)
        if listeners is not None:
            listeners.discard(queue)
            if not listeners:
                del self._subscribers[job_id]

    ############################
    # Subscriber queue helpers #
    ############################

    def _publish(self, event: Event) -> None:
        """Queue an event without waiting for subscribers to read it."""
        for queue in tuple(self._subscribers.get(event.job_id, ())):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                # Don't deliver a partial sequence after dropping an event.
                self._end(queue)
                self.leave(event.job_id, queue)
            else:
                if event.terminal:
                    # An immediate manual retry belongs to a new stream.
                    # The old listener already has its terminal event queued.
                    self.leave(event.job_id, queue)

    ##################
    # Static methods #
    ##################

    @staticmethod
    def _end(queue: asyncio.Queue[Event | None]) -> None:
        """Discard buffered frames and signal that the subscriber should close."""
        while not queue.empty():
            queue.get_nowait()
        queue.put_nowait(None)


class JobEventResponse(StreamingResponse):
    """Unregister the listener even when the HTTP client disconnects mid-send."""

    def __init__(self, hub: JobEvents, snapshot: Event, queue: asyncio.Queue[Event | None] | None) -> None:
        """Build the SSE response from a snapshot and optional live queue."""
        super().__init__(
            self._frames(snapshot, queue), media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )
        self._hub = hub
        self._job_id = snapshot.job_id
        self._queue = queue

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve the HTTP stream and unregister it when the response ends."""
        try:
            await super().__call__(scope, receive, send)
        finally:
            if self._queue is not None:
                self._hub.leave(self._job_id, self._queue)

    ##################
    # Static methods #
    ##################

    @staticmethod
    async def _frames(snapshot: Event, queue: asyncio.Queue[Event | None] | None) -> AsyncIterator[str]:
        """Yield the snapshot, queued updates, and idle comments until the stream ends."""
        yield snapshot.encode()
        if queue is None:
            return
        while True:
            try:
                async with asyncio.timeout(KEEPALIVE_SECONDS):
                    event = await queue.get()
            except TimeoutError:
                # Comments keep HTTP intermediaries active without advancing
                # the job stream or defining a replay position.
                yield ": keep-alive\n\n"
                continue
            if event is None:
                return
            yield event.encode()
            if event.terminal:
                return


async def stream_prompt_events(id: int, request: Request) -> StreamingResponse:
    events: JobEvents = request.app.state.job_events
    return await events.open(id)
