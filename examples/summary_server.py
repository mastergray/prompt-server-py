"""Add a summary agent and routes to the built-in prompt server."""

from __future__ import annotations

from argparse import ArgumentParser
from pathlib import Path

from prompt_server import (
    JobResponse, JobsDependency, OutputSink, PromptRequest,
    PromptServer, Runner, ServerSettings, create_server, serialize_job,
)
from prompt_server.queue.runner.prompt_runner import RunnerFactory
from prompt_server.server.config import load_settings


async def summarize(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
    """Request a three-point summary while forwarding raw runner output."""
    task = f"Summarize the following text in three concise bullet points.\n\n{prompt}"
    return await runner.run(task, emit=emit)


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
        .agent("summary", summarize)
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
