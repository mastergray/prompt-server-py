"""Fluent composition and injection surfaces for Milestone 1A."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Annotated, Literal, Protocol, Self

from fastapi import Depends, FastAPI
from pydantic import BaseModel

from .config import RunnerSettings, ServerSettings
from .store import Job, PromptStore


@dataclass(frozen=True, slots=True)
class OutputEvent:
    stream: Literal["stdout", "stderr"]
    chunk: str


OutputSink = Callable[[OutputEvent], None]
ConsoleSink = Callable[[int, OutputEvent], Awaitable[None]]


class Runner(Protocol):
    """Raw runner boundary used by agents."""

    async def run(self, prompt: str, *, emit: OutputSink) -> str: ...


class Agent(Protocol):
    """Execute one attempt and return its final response."""

    async def run(self, prompt: str, *, emit: OutputSink) -> str: ...


@dataclass(frozen=True, slots=True)
class AgentContext:
    runner: Runner


AgentFactory = Callable[[AgentContext], Agent]
RunnerFactory = Callable[[RunnerSettings, Mapping[str, str]], Runner]
StoreFactory = Callable[[], PromptStore]
RouteHandler = Callable[..., object]


class JobService(Protocol):
    """Shared submission boundary exposed to route handlers."""

    async def submit(self, *, agent: str, prompt: str) -> Job: ...


class PromptRequest(BaseModel):
    prompt: str


class JobResponse(BaseModel):
    success: Literal[True]
    result: object


def get_job_service() -> JobService:
    """Resolve the job service for a bound route."""
    raise NotImplementedError("Milestone 1A: jobs dependency")


JobsDependency = Annotated[JobService, Depends(get_job_service)]


class PromptServer:
    """Compose a Prompt Server application without starting it during registration."""

    def __init__(
        self,
        settings: ServerSettings,
        *,
        runner_factory: RunnerFactory | None = None,
        store_factory: StoreFactory | None = None,
        console_sink: ConsoleSink | None = None,
        output_buffer_capacity: int = 64,
    ) -> None:
        self._settings = settings
        self._runner_factory = runner_factory
        self._store_factory = store_factory
        self._console_sink = console_sink
        self._output_buffer_capacity = output_buffer_capacity

    def agent(self, name: str, factory: AgentFactory) -> Self:
        raise NotImplementedError("Milestone 1A: register agent factory")

    def GET(self, path: str, handler: RouteHandler, **options: object) -> Self:
        raise NotImplementedError("Milestone 1A: register GET route")

    def POST(self, path: str, handler: RouteHandler, **options: object) -> Self:
        raise NotImplementedError("Milestone 1A: register POST route")

    def DELETE(self, path: str, handler: RouteHandler, **options: object) -> Self:
        raise NotImplementedError("Milestone 1A: register DELETE route")

    def build(self) -> FastAPI:
        raise NotImplementedError("Milestone 1A: build HTTP app and lifespan")

    def launch(self) -> None:
        raise NotImplementedError("Milestone 1A: launch app")


def create_server(
    settings: ServerSettings,
    *,
    runner_factory: RunnerFactory | None = None,
    store_factory: StoreFactory | None = None,
    console_sink: ConsoleSink | None = None,
    output_buffer_capacity: int = 64,
) -> PromptServer:
    """Compose the built-in prompt routes and agent."""
    raise NotImplementedError("Milestone 1A: compose built-in prompt service")
