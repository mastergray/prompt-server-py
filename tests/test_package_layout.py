"""The organized packages must preserve extension imports."""

from importlib import import_module
from types import ModuleType

import pytest

import prompt_server
from prompt_server import agents, api, server, sqlite_store, sse, store, worker


@pytest.mark.parametrize(
    ("legacy_path", "organized_path", "names"),
    [
        (agents, "queue.agents", ("Agent", "AgentContext", "Runner", "RunnerFactory")),
        (api, "api.routes", ("JobService", "JobsDependency", "PublicHTTPError", "serialize_job")),
        (sqlite_store, "storage.sqlite", ("SQLitePromptStore",)),
        (sse, "api.sse", ("JobEvents", "stream_prompt_events")),
        (store, "storage.store", ("Job", "JobStatus", "PromptStore", "MemoryPromptStore", "StoreUnavailable")),
        (worker, "queue.worker", ("Execution", "print_output")),
    ],
)
def test_legacy_imports_reexport_the_organized_implementation(
    legacy_path: ModuleType, organized_path: str, names: tuple[str, ...],
) -> None:
    """Extensions should see the same objects through old and new paths."""
    organized = import_module(f"prompt_server.{organized_path}")
    for name in names:
        assert getattr(legacy_path, name) is getattr(organized, name)


def test_top_level_server_remains_the_entry_point() -> None:
    """Keep the public class, factory, and types used by route and agent authors."""
    assert prompt_server.PromptServer is server.PromptServer
    assert prompt_server.create_server is server.create_server
    assert prompt_server.AgentContext is agents.AgentContext
    assert prompt_server.JobsDependency is api.JobsDependency
