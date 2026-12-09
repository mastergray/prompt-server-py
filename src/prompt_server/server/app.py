"""Compose routes and agents, then own their resources through ASGI lifespan."""

# Defer registration and lifespan annotations until they are needed.
from __future__ import annotations

from collections.abc import AsyncIterator, Callable  # Type the lifespan, factories, and route callbacks.
from contextlib import asynccontextmanager  # Tie startup and shutdown to the FastAPI lifespan.
from dataclasses import dataclass  # Store a deferred route registration.
from inspect import iscoroutinefunction  # Reject synchronous agent registrations.
from typing import Self  # Preserve the fluent builder type.

import uvicorn  # Run the ASGI server when launched directly.
from fastapi import FastAPI  # Build the HTTP application without opening a listener.

from ..api import sse  # Stream committed job changes through the HTTP adapter.
# Attach request policy, standard routes, and their error handlers.
from ..api.routes import (
    RequestPolicy,
    cancel_prompt,
    install_error_handlers,
    list_prompts,
    read_prompt,
    retry_prompt,
    submit_prompt,
)
from ..jobs.service import Jobs  # Wire HTTP job operations to storage and the queue.
from ..queue.agents import Agent  # Type the registered handler.
from ..queue.agents.prompt_agent import prompt_agent  # Register the built-in prompt behavior.
from ..queue.prompt_output import ConsoleSink, print_output  # Type and supply the console callback.
from ..queue.prompt_queue import PromptQueue  # Own dispatch and the store lifecycle.
from ..queue.prompt_queue_options import PromptQueueOptions  # Supply the queue's chunk and concurrency limits.
from ..queue.runner.mock_runner import MockRunner  # Supply the credential-free runner profile.
from ..queue.runner.prompt_runner import PromptRunner, Runner, RunnerFactory  # Build or inject a live runner.
from ..storage.mock_store import MockStore  # Supply the default in-memory store.
from ..storage.observed_store import ObservedPromptStore  # Share one committed-change boundary.
from ..storage.sqlite import SQLitePromptStore  # Supply durable SQLite storage.
from ..storage.store import PromptStore  # Type the store shared by jobs and the queue.
# Validate server settings and keep the bearer token out of child processes.
from .config import ConfigurationError, ServerSettings, child_environment, read_token, validate_settings

StoreFactory = Callable[[], PromptStore]
RouteHandler = Callable[..., object]


class PromptServer:
    """Compose a Prompt Server application without starting it during registration."""

    ###############
    # Constructor #
    ###############

    def __init__(
        self,
        settings: ServerSettings,
        *,
        store: PromptStore | None = None,
        runner: Runner | None = None,
        runner_factory: RunnerFactory | None = None,
        store_factory: StoreFactory | None = None,
        console_sink: ConsoleSink | None = None,
        output_buffer_capacity: int = 64,
    ) -> None:
        """Bind configured dependencies without opening them or registering routes."""
        if store is not None and store_factory is not None:
            raise ConfigurationError("Pass either store or store_factory, not both.")
        if runner is not None and runner_factory is not None:
            raise ConfigurationError("Pass either runner or runner_factory, not both.")
        if (
            not isinstance(output_buffer_capacity, int) or isinstance(output_buffer_capacity, bool)
            or output_buffer_capacity < 1
        ):
            raise ConfigurationError("The output buffer capacity must be positive.")

        # Keep listener, authentication, and execution settings until the app starts:
        self._settings = settings

        # Prefer configured instances to the compatibility factories at startup:
        self._configured_store = store
        self._configured_runner = runner
        self._runner_factory = runner_factory
        self._store_factory = store_factory

        # Register the operator output observer and configure the queue's chunk budget:
        self._console_sink = console_sink or print_output
        self._output_buffer_capacity = output_buffer_capacity

        # Gather fluent registrations before building the app:
        self._agents: dict[str, Agent] = {}
        self._routes: dict[tuple[str, str], _Route] = {}

    ###########################
    # Public Instance Methods #
    ###########################

    # Agent and route registration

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

    # Application lifecycle

    def build(self) -> FastAPI:
        """Create a FastAPI app without opening a listening socket."""
        settings = self._settings
        validate_settings(
            settings,
            use_store_profile=self._configured_store is None,
            use_runner_profile=self._configured_runner is None,
        )
        # A built app gets a fixed registry. Handlers run only for claimed jobs.
        agents = dict(self._agents)

        @asynccontextmanager
        async def lifespan(app: FastAPI) -> AsyncIterator[None]:
            """Make shared job services available only while the queue is running."""
            token = read_token(settings)
            runner = self._build_runner(settings)
            store = ObservedPromptStore(self._build_store(), subscriber_capacity=sse.SUBSCRIBER_CAPACITY)
            queue = PromptQueue(
                store, runner, agents, options=PromptQueueOptions(
                    runner_output_capacity=self._output_buffer_capacity,
                    max_concurrent_jobs=settings.max_concurrent_jobs,
                ),
            )
            queue.listen_to_output(self._console_sink)
            jobs = Jobs(store, queue.is_agent_registered, queue.dispatch_check_for_jobs, settings.max_prompt_bytes)
            await queue.start()
            # Do not publish HTTP dependencies until the queue can use the store.
            app.state.observed_store = store
            app.state.jobs = jobs
            app.state.bearer_token = token
            try:
                yield
            finally:
                jobs.stop_accepting()
                app.state.bearer_token = None
                try:
                    # The queue closes the shared store and its feed after the final writes.
                    await queue.stop(settings.shutdown_grace_ms)
                finally:
                    del app.state.observed_store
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

    ############################
    # Private Instance Methods #
    ############################

    def _build_runner(self, settings: ServerSettings) -> Runner:
        """Use the configured runner, falling back to the legacy startup path."""
        if self._configured_runner is not None:
            return self._configured_runner
        if self._runner_factory is not None:
            return self._runner_factory(settings.runner, child_environment(settings))
        if settings.runner.provider == "mock":
            return MockRunner()
        return PromptRunner(settings.runner, child_environment(settings))

    def _build_store(self) -> PromptStore:
        """Use the configured store or select an unopened legacy default."""
        if self._configured_store is not None:
            return self._configured_store
        if self._store_factory is not None:
            return self._store_factory()
        if self._settings.store_backend == "memory":
            return MockStore()
        path = self._settings.store_path
        assert path is not None  # Checked before opening the app lifespan.
        return SQLitePromptStore(path)

    def _route(self, method: str, path: str, handler: RouteHandler, options: dict[str, object]) -> Self:
        """Record a route while rejecting duplicate method and path pairs."""
        key = (method, path)
        if key in self._routes:
            raise ConfigurationError(f"The {method} route {path!r} is already registered.")
        self._routes[key] = _Route(method, path, handler, options)
        return self


@dataclass(frozen=True, slots=True)
class _Route:
    """A deferred FastAPI route registration and its options."""

    method: str
    path: str
    handler: RouteHandler
    options: dict[str, object]


def create_server(
    settings: ServerSettings,
    *,
    store: PromptStore | None = None,
    runner: Runner | None = None,
    runner_factory: RunnerFactory | None = None,
    store_factory: StoreFactory | None = None,
    console_sink: ConsoleSink | None = None,
    output_buffer_capacity: int = 64,
) -> PromptServer:
    """Compose the built-in prompt routes and agent with optional instances."""
    return (
        PromptServer(
            settings, store=store, runner=runner, runner_factory=runner_factory, store_factory=store_factory,
            console_sink=console_sink, output_buffer_capacity=output_buffer_capacity,
        )
        .agent("prompt", prompt_agent)
        .POST("/prompt", submit_prompt, status_code=202)
        .GET("/prompt/{id}", read_prompt)
        .GET("/prompt/{id}/events", sse.stream_prompt_events)
        .POST("/prompt/{id}/retry", retry_prompt, status_code=202)
        .DELETE("/prompt/{id}", cancel_prompt)
        .GET("/prompts", list_prompts)
    )
