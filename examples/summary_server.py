"""Add a summary agent and routes to the built-in prompt server."""

from __future__ import annotations

from argparse import ArgumentParser
from dataclasses import dataclass
from pathlib import Path

from prompt_server import (
    Agent, AgentContext, JobResponse, JobsDependency, OutputSink, PromptRequest,
    PromptServer, ServerSettings, create_server, serialize_job,
)
from prompt_server.agents import RunnerFactory
from prompt_server.config import load_settings


@dataclass(frozen=True, slots=True)
class SummaryAgent:
    """Turn a submitted prompt into a short summary using the configured runner."""

    context: AgentContext

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        """Request a three-point summary while forwarding raw runner output."""
        # Work on a local string so one invocation doesn't change the
        # original stored prompt or the next job's input.
        task = f"Summarize the following text in three concise bullet points.\n\n{prompt}"
        return await self.context.runner.run(task, emit=emit)


def build_summary_agent(context: AgentContext) -> Agent:
    return SummaryAgent(context)


async def submit_summary(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
    job = await jobs.submit(agent="summary", prompt=body.prompt)
    return JobResponse(success=True, result=serialize_job(job))


async def summary_info() -> JobResponse:
    return JobResponse(success=True, result={"agent": "summary", "submission_route": "/summaries"})


def build_summary_server(
    settings: ServerSettings, *, runner_factory: RunnerFactory | None = None,
) -> PromptServer:
    return (
        create_server(settings, runner_factory=runner_factory)
        .agent("summary", build_summary_agent)
        .POST("/summaries", submit_summary, status_code=202)
        .GET("/summary-info", summary_info)
    )


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="UTF-8 JSON startup settings")
    args = parser.parse_args()
    build_summary_server(load_settings(args.config)).launch()


if __name__ == "__main__":
    main()
