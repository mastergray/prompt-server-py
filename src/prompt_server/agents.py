"""Compatibility imports for agent contracts and runner adapters."""

from .queue.agents import (
    Agent, AgentContext, AgentFactory, AgentProcRunner, ConsoleSink, OutputEvent, OutputSink,
    Runner, RunnerFactory, build_prompt_agent,
)

__all__ = [
    "Agent", "AgentContext", "AgentFactory", "AgentProcRunner", "ConsoleSink", "OutputEvent", "OutputSink",
    "Runner", "RunnerFactory", "build_prompt_agent",
]
