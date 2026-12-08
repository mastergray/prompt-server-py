# Prompt Server for Python

Prompt Server is a local HTTP job queue for AI services. Submit a job, watch
its output over Server-Sent Events (SSE), and retrieve its final result.
The built-in prompt agent uses Claude (Sonnet by default) or Codex through Agent Proc.
Custom routes and agents share the same queue, authentication, and job API.

See the [server spec](docs/spec.md) for the public contract and the
[RC.2 spec](docs/spec-rc2.md) for the execution changes. The
[RC.2 roadmap](docs/ROADMAP-rc2.md) tracks verification and deferred work.
See the [RC.2 release notes](docs/RELEASE-rc2.md) for the upgrade summary.

## Quick start

Use Linux, Python 3.11 or newer, and uv. Install from the lockfile:

```sh
uv sync --locked
```

Save this as `server.json`. Claude with the `sonnet` alias is the default, so
the example can omit the runner settings.

```json
{
  "bearer_token_env": "PROMPT_SERVER_TOKEN"
}
```

Make sure the selected CLI is installed and authenticated. Its credentials
are separate from the server token. Set the token and start the server:

```sh
export PROMPT_SERVER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
.venv/bin/prompt-server --config server.json
```

Set the **same** token value in the client shell before sending a request.
The following POST returns `202 Accepted` with a job ID under `result.id`:

```sh
curl -sS http://127.0.0.1:8000/prompt \
  -H "Authorization: Bearer $PROMPT_SERVER_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{"prompt":"Say hello in one sentence."}'
```

Every route requires the bearer token. Use the returned ID in the job
routes below.

| Method and route | What it does |
| --- | --- |
| `POST /prompt` | Queue text for the built-in prompt agent. |
| `GET /prompt/{id}` | Read the job, including its original prompt and current or final response. |
| `GET /prompt/{id}/events` | Open an SSE stream for the job. |
| `GET /prompts` | List job metadata without prompt or response text. Supports filters and cursors. |
| `DELETE /prompt/{id}` | Cancel a pending job. |
| `POST /prompt/{id}/retry` | Requeue a failed job with the same ID and original agent. |

To watch job `1`, for example:

```sh
curl -NsS http://127.0.0.1:8000/prompt/1/events \
  -H "Authorization: Bearer $PROMPT_SERVER_TOKEN"
```

The stream sends a `snapshot` first, then saved stdout chunks as `output`
events and lifecycle changes as `status` events. It closes at a terminal
state. On reconnect, read the fresh snapshot rather than expecting replay.
Stderr is console diagnostics only.

## How jobs run

The HTTP job service writes to `PromptStore` directly. Submit and retry
return `202` once the store write succeeds. They don't wait for an
execution slot or a runner result. Read, list, and cancel use the store
without going through the execution queue.

One Agent Proc instance uses Hive Queue to deliver work-available signals,
not job payloads. The execution actor claims the oldest pending job from
`PromptStore`, which is the only job backlog. A slot stays occupied until
the runner exits, output is saved, and the terminal write settles. The
default is one slot. Raising `max_concurrent_jobs` allows jobs to finish
out of order without changing FIFO claim order.

## Configuration reference

Configuration is read once at startup. Restart the server to apply changes.
The JSON names below are nested where shown, and unknown fields are rejected.

| JSON key | Default | Accepted values and effect |
| --- | --- | --- |
| `bearer_token_env` | Required | Name of a nonblank environment variable. The file never contains the token itself. |
| `host` | `127.0.0.1` | Listen address. The default binds only to loopback. |
| `port` | `8000` | Integer from 1 through 65535. |
| `max_concurrent_jobs` | `1` | Positive integer. Caps active jobs across all agents. Jobs are claimed in FIFO order but can finish out of order. |
| `shutdown_grace_ms` | `10000` | Nonnegative integer. Time for active jobs to finish before they are interrupted. Cleanup and final store writes still run when set to zero. |
| `max_body_bytes` | `1048576` (1 MiB) | Positive integer. Limits request body bytes read by a route. |
| `max_prompt_bytes` | `65536` (64 KiB) | Positive integer. Limits the submitted prompt's UTF-8 bytes. |
| `store.backend` | `memory` | `memory` or `sqlite`. Memory loses jobs on restart. |
| `store.path` | Required for `sqlite` | SQLite database file. Omit it when using memory. |
| `runner.provider` | `claude` | `claude` or `codex`. One runner profile is shared across registered agents. |
| `runner.model` | `sonnet` for Claude | Optional model override. Omit for Codex to use its CLI-configured model. |
| `runner.command` | Provider name | Executable name on the runner's `PATH` or an explicit path. |
| `runner.cwd` | Process working directory | Working directory for the runner. Use a Git workspace accepted by your Codex CLI when running Codex. |
| `runner.environment` | Inherit | A nonempty object of string values replaces the child environment. An omitted or empty object inherits it. In either case the server-token variable is removed. |
| `runner.timeout_ms` | `600000` (10 minutes) | Positive integer. Deadline for a runner invocation. |
| `runner.max_buffer_bytes` | `1048576` (1 MiB) | Positive integer. Capture limit per stdout or stderr pipe, not a cap on all stored jobs. |

Relative `store.path` and `runner.cwd` values are resolved against the JSON
file's directory. For example, this config runs up to two jobs through
Codex and keeps jobs durably in SQLite:

```json
{
  "bearer_token_env": "PROMPT_SERVER_TOKEN",
  "max_concurrent_jobs": 2,
  "store": {"backend": "sqlite", "path": "data/jobs.db"},
  "runner": {"provider": "codex", "cwd": "."}
}
```

Keep the SQLite database directory, including its WAL files, on persistent
storage. Use one server process per database. On restart, pending jobs keep
their queue positions, even if the process stopped after saving a job but
before signaling the actor. A job left processing becomes `ERROR` with
`PROMPT_INTERRUPTED` and retains its saved output. The server never retries
it automatically.

## Add an agent and routes

The [runnable summary example](examples/summary_server.py) keeps the built-in
routes and adds a `summary` agent, `POST /summaries`, and
`GET /summary-info`. Save the quick-start config, set the token, then launch
this script **instead of** the built-in CLI on the same port:

```sh
.venv/bin/python examples/summary_server.py --config server.json
```

### Define the agent

An agent executes one attempt. It receives text and an `emit` callback for raw
runner output, then returns the final response. The factory runs once per
startup and receives the server's configured runner through `AgentContext`.

```python
from dataclasses import dataclass

from prompt_server import Agent, AgentContext, OutputSink


@dataclass(frozen=True, slots=True)
class SummaryAgent:
    context: AgentContext

    async def run(self, prompt: str, *, emit: OutputSink) -> str:
        task = f"Summarize the following text in three concise bullet points.\n\n{prompt}"
        return await self.context.runner.run(task, emit=emit)


def build_summary_agent(context: AgentContext) -> Agent:
    return SummaryAgent(context)
```

Forwarding `emit` lets the server save and stream the runner output. The
agent can transform the text it sends to the runner without changing the
original prompt stored on the job. If concurrency is enabled, keep
per-attempt state local to `run()` because the same agent instance can be
called by multiple jobs at once.

### Bind routes and select the agent

Route handlers use normal FastAPI signatures. `JobsDependency` injects the
shared job service, so the POST handler saves a job and returns without
waiting for execution.
The route chooses the agent by its registered name. Clients don't need to
supply an agent name. A route like `summary_info` can respond without queuing
anything.

```python
from pathlib import Path

from prompt_server import (
    JobResponse, JobsDependency, PromptRequest, create_server, serialize_job,
)
from prompt_server.config import load_settings


async def submit_summary(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
    job = await jobs.submit(agent="summary", prompt=body.prompt)
    return JobResponse(success=True, result=serialize_job(job))


async def summary_info() -> JobResponse:
    return JobResponse(success=True, result={"agent": "summary", "submission_route": "/summaries"})


settings = load_settings(Path("server.json"))
server = (
    create_server(settings)
    .agent("summary", build_summary_agent)
    .POST("/summaries", submit_summary, status_code=202)
    .GET("/summary-info", summary_info)
)
server.launch()
```

Use `server.build()` instead of `.launch()` to get the FastAPI app for an ASGI
host or tests without opening a port. You can also create `ServerSettings`
and `RunnerSettings` directly in Python instead of loading JSON. If you want
to register every route yourself, start with `PromptServer(settings)`
instead of `create_server(settings)`.

Submit to the new route with the same token:

```sh
curl -sS http://127.0.0.1:8000/summaries \
  -H "Authorization: Bearer $PROMPT_SERVER_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{"prompt":"SQLite keeps job history on disk. Pending work survives a restart."}'
```

Use the standard `/prompt/{id}` and `/prompt/{id}/events` routes for this job.
Extension routes inherit the same bearer authentication and error handling.
When using SQLite, keep an agent name registered while pending jobs still
reference it. The server won't substitute a different agent.

## Code map

- [server.py](src/prompt_server/server.py) composes the app and owns startup and shutdown.
- [api.py](src/prompt_server/api.py) handles HTTP authentication, validation, and response formatting.
  [jobs.py](src/prompt_server/jobs.py) resolves agent names and invokes atomic store operations.
- [worker.py](src/prompt_server/worker.py) adapts the Agent Proc execution actor to the store
  and supervises each attempt through cleanup and persistence. [agents.py](src/prompt_server/agents.py)
  adapts the selected CLI.
- [store.py](src/prompt_server/store.py) defines job state and the in-memory implementation.
  [sqlite_store.py](src/prompt_server/sqlite_store.py) implements the same contract with durable transactions.
- [sse.py](src/prompt_server/sse.py) coordinates snapshots and event publication with committed writes
  without waiting on subscribers.

## Verification

```sh
.venv/bin/python -m pytest
```

After installing dependencies, the default suite runs without network access
or provider credentials. It covers both stores with the same contract tests
and runs the summary example with a fake runner.

### Docker restart staging

With a local Docker daemon and Docker Compose available, run:

```sh
PROMPT_SERVER_DOCKER_STAGING=1 .venv/bin/python -m pytest -m docker_staging
```

Compose builds a local test image and exposes the server on a temporary
loopback port. It uses a fake CLI and requires no model credentials. The
tests replace the container while keeping its SQLite named volume, then
remove the temporary test project and volume. The build can require network
access to fetch base images and locked dependencies. No image is published.

### Opt-in live qualification

Use an authenticated CLI on your `PATH`. The flags are independent:

```sh
PROMPT_SERVER_LIVE_SONNET=1 .venv/bin/python -m pytest -m live_sonnet
PROMPT_SERVER_LIVE_CODEX=1 .venv/bin/python -m pytest -m live_codex
```

Both suites use synthetic prompts to verify saved stdout, final results,
deadlines, cleanup, and overlapping SSE streams. They check observable
behavior, not exact model wording. With either marker, add `-k live_sse`
for just streaming or `-k live_concurrency` for just overlapping executions.
The Codex tests require Git and use a temporary Git workspace.
