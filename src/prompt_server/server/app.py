"""Compose routes and agents, then own their resources through ASGI lifespan."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from inspect import iscoroutinefunction
from typing import Self

import uvicorn
from fastapi import FastAPI

from ..api.routes import (
    RequestPolicy,
    cancel_prompt,
    install_error_handlers,
    list_prompts,
    read_prompt,
    retry_prompt,
    submit_prompt,
)
from ..api.sse import JobEvents, stream_prompt_events
from ..jobs.service import Jobs
from ..queue.agents import Agent
from ..queue.agents.prompt_agent import prompt_agent
from ..queue.prompt_output import ConsoleSink, print_output
from ..queue.prompt_queue import PromptQueue
from ..queue.runner.mock_runner import MockRunner
from ..queue.runner.prompt_runner import PromptRunner, Runner, RunnerFactory
from ..storage.sqlite import SQLitePromptStore
from ..storage.store import MemoryPromptStore, PromptStore
from .config import ConfigurationError, ServerSettings, child_environment, read_token, validate_settings

StoreFactory = Callable[[], PromptStore]
RouteHandler = Callable[..., object]


@dataclass(frozen=True, slots=True)
class _Route:
    """A deferred FastAPI route registration and its options."""

    method: str
    path: str
    handler: RouteHandler
    options: dict[str, object]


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
        """Initialize the server configuration and an empty agent and route registry."""
        if (
            not isinstance(output_buffer_capacity, int) or isinstance(output_buffer_capacity, bool)
            or output_buffer_capacity < 1
        ):
            raise ConfigurationError("The output buffer capacity must be positive.")
        self._settings = settings
        self._runner_factory = runner_factory
        self._store_factory = store_factory
        self._console_sink = console_sink or print_output
        self._output_buffer_capacity = output_buffer_capacity
        self._agents: dict[str, Agent] = {}
        self._routes: dict[tuple[str, str], _Route] = {}

    ################################
    # Agent and route registration #
    ################################

    def agent(self, name: str, handler: Agent) -> Self:
        """Bind an async job handler by name without invoking it."""
        if not name or name != name.strip():
            raise ConfigurationError("Agent names must be nonblank and have no surrounding whitespace.")
        if name in self._agents:
            raise ConfigurationError(f"Agent {name!r} is already registered.")
        if not (iscoroutinefunction(handler) or iscoroutinefunction(getattr(handler, "__call__", None))):
            raise ConfigurationError("An agent must be an async handler accepting prompt, runner, and emit.")
        self._agents[name] = handler
        return self

    def GET(self, path: str, handler: RouteHandler, **options: object) -> Self:
        """Register a GET handler and return the server for chaining."""
        return self._route("GET", path, handler, options)

    def POST(self, path: str, handler: RouteHandler, **options: object) -> Self:
        """Register a POST handler and return the server for chaining."""
        return self._route("POST", path, handler, options)

    def PUT(self, path: str, handler: RouteHandler, **options: object) -> Self:
        """Register a PUT handler and return the server for chaining."""
        return self._route("PUT", path, handler, options)

    def PATCH(self, path: str, handler: RouteHandler, **options: object) -> Self:
        """Register a PATCH handler and return the server for chaining."""
        return self._route("PATCH", path, handler, options)

    def DELETE(self, path: str, handler: RouteHandler, **options: object) -> Self:
        """Register a DELETE handler and return the server for chaining."""
        return self._route("DELETE", path, handler, options)

    def HEAD(self, path: str, handler: RouteHandler, **options: object) -> Self:
        """Register a HEAD handler and return the server for chaining."""
        return self._route("HEAD", path, handler, options)

    def OPTIONS(self, path: str, handler: RouteHandler, **options: object) -> Self:
        """Register an OPTIONS handler and return the server for chaining."""
        return self._route("OPTIONS", path, handler, options)

    #########################
    # Application lifecycle #
    #########################

    def build(self) -> FastAPI:
        """Create a FastAPI app without opening a listening socket."""
        settings = self._settings
        validate_settings(settings)
        # A built app gets a fixed registry. Handlers run only for claimed jobs.
        agents = dict(self._agents)

        @asynccontextmanager
        async def lifespan(app: FastAPI) -> AsyncIterator[None]:
            token = read_token(settings)
            runner = self._build_runner(settings)
            async with AsyncExitStack() as resources:
                store = await self._open_store(resources)
                events = JobEvents(store)
                queue = PromptQueue(
                    store, runner, agents, self._console_sink, self._output_buffer_capacity, events,
                    max_concurrent_jobs=settings.max_concurrent_jobs,
                )
                jobs = Jobs(
                    store, queue.is_agent_registered, queue.dispatch_check_for_jobs, settings.max_prompt_bytes, events,
                )
                # Durable recovery has already run. Don't publish the job
                # service or claim work until saved jobs can be routed.
                await jobs.validate_pending_agents()
                app.state.job_events = events
                app.state.jobs = jobs
                app.state.bearer_token = token
                await queue.start()
                try:
                    yield
                finally:
                    jobs.stop_accepting()
                    app.state.bearer_token = None
                    try:
                        # Keep the store and event hub alive for the final
                        # writes from jobs finishing during shutdown.
                        await queue.stop(settings.shutdown_grace_ms)
                    finally:
                        events.close()
                        del app.state.job_events
                        del app.state.jobs

        app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
        app.add_middleware(RequestPolicy, max_body_bytes=settings.max_body_bytes)
        install_error_handlers(app)
        for route in self._routes.values():
            app.add_api_route(route.path, route.handler, methods=[route.method], **route.options)
        return app

    def launch(self) -> None:
        """Build and serve in a single process until shutdown."""
        # Uvicorn waits for HTTP streams before entering lifespan shutdown.
        # Bound that drain independently of the runner's own shutdown grace.
        uvicorn.run(
            self.build(), host=self._settings.host, port=self._settings.port, workers=1,
            timeout_graceful_shutdown=1,
        )

    ##################
    # Internal setup #
    ##################

    def _build_runner(self, settings: ServerSettings) -> Runner:
        """Create the injected runner or the requested live or mock profile."""
        if self._runner_factory is not None:
            return self._runner_factory(settings.runner, child_environment(settings))
        if settings.runner.provider == "mock":
            return MockRunner()
        return PromptRunner(settings.runner, child_environment(settings))

    async def _open_store(self, resources: AsyncExitStack) -> PromptStore:
        """Open the selected store and recover abandoned durable attempts."""
        if self._store_factory is not None:
            return self._store_factory()
        if self._settings.store_backend == "memory":
            return MemoryPromptStore()
        path = self._settings.store_path
        assert path is not None  # Checked before opening the app lifespan.
        store = await resources.enter_async_context(SQLitePromptStore(path))
        await store.recover_interrupted()
        return store

    def _route(self, method: str, path: str, handler: RouteHandler, options: dict[str, object]) -> Self:
        """Record a route while rejecting duplicate method and path pairs."""
        key = (method, path)
        if key in self._routes:
            raise ConfigurationError(f"The {method} route {path!r} is already registered.")
        self._routes[key] = _Route(method, path, handler, options)
        return self


def create_server(
    settings: ServerSettings,
    *,
    runner_factory: RunnerFactory | None = None,
    store_factory: StoreFactory | None = None,
    console_sink: ConsoleSink | None = None,
    output_buffer_capacity: int = 64,
) -> PromptServer:
    """Compose the built-in prompt routes and agent."""
    return (
        PromptServer(
            settings, runner_factory=runner_factory, store_factory=store_factory,
            console_sink=console_sink, output_buffer_capacity=output_buffer_capacity,
        )
        .agent("prompt", prompt_agent)
        .POST("/prompt", submit_prompt, status_code=202)
        .GET("/prompt/{id}", read_prompt)
        .GET("/prompt/{id}/events", stream_prompt_events)
        .POST("/prompt/{id}/retry", retry_prompt, status_code=202)
        .DELETE("/prompt/{id}", cancel_prompt)
        .GET("/prompts", list_prompts)
    )
