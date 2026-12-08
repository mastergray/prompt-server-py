"""Enforce component packages while keeping the public server entry point."""

from importlib import import_module
from pathlib import Path

import pytest

import prompt_server


@pytest.mark.parametrize(
    ("component", "modules"),
    [
        ("api", ("routes", "sse")),
        ("jobs", ("service",)),
        ("queue", ("agents", "agents.prompt", "dispatch", "runner_adapter")),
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
    assert prompt_server.AgentContext is agents.AgentContext
    assert prompt_server.JobsDependency is api.JobsDependency
