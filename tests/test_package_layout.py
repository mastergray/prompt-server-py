"""Enforce component packages while keeping the public server entry point."""

from importlib import import_module
from pathlib import Path

import pytest

import prompt_server


@pytest.mark.parametrize(
    ("component", "modules"),
    [
        ("api", ("routes", "sse")),
        ("jobs", ("job_error", "prompt_job")),
        ("queue", (
            "prompt_queue", "prompt_queue_options", "prompt_output", "runner", "runner.prompt_runner",
            "runner.mock_runner", "agents", "agents.prompt_agent",
        )),
        ("server", ("app", "cli", "config")),
        ("storage", ("sqlite", "store")),
    ],
)
def test_system_component_has_its_own_package(component: str, modules: tuple[str, ...]) -> None:
    """Each component is importable even when it contains one implementation module."""
    package = import_module(f"prompt_server.{component}")
    assert hasattr(package, "__path__")
    for module in modules:
        import_module(f"prompt_server.{component}.{module}")


def test_no_legacy_modules_remain_at_package_root() -> None:
    """Keep the root for public exports rather than implementation or aliases."""
    root = Path(prompt_server.__file__).parent
    assert {path.name for path in root.glob("*.py")} == {"__init__.py"}


def test_top_level_server_remains_the_entry_point() -> None:
    """Keep the class and extension types available through the public interface."""
    api = import_module("prompt_server.api")
    agents = import_module("prompt_server.queue.agents")
    server = import_module("prompt_server.server")
    assert prompt_server.PromptServer is server.PromptServer
    assert prompt_server.create_server is server.create_server
    assert prompt_server.Agent is agents.Agent
    assert prompt_server.JobsDependency is api.JobsDependency


def test_prompt_server_does_not_export_a_second_agent_context() -> None:
    """Agent Proc alone exposes a context for its queue worker."""
    agents = import_module("prompt_server.queue.agents")
    assert not hasattr(prompt_server, "AgentContext")
    assert not hasattr(agents, "AgentContext")


def test_prompt_output_owns_the_public_output_types() -> None:
    """The output contract belongs to the handoff, not the live runner adapter."""
    output = import_module("prompt_server.queue.prompt_output")
    assert prompt_server.PromptOutputEvent is output.PromptOutputEvent
    assert prompt_server.PromptOutputEvent.__module__ == output.__name__
    assert prompt_server.OutputSink is output.OutputSink
    assert not hasattr(prompt_server, "OutputEvent")
