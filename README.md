# Prompt Server for Python

Prompt Server is a local HTTP job queue for AI services. Submit a job, watch
its output over Server-Sent Events (SSE), and retrieve its final result.
The built-in prompt agent uses Claude (Sonnet by default) or Codex through
Agent Proc. Choose the mock profile to try the same API locally without a
model provider. Custom routes and agents share the same queue,
authentication, and job API.

See the [server spec](docs/spec.md) for the public contract and the
[RC.2 spec](docs/spec-rc2.md) for the execution and composition changes. The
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

To try the server without a provider CLI or credentials, use this
`server.json` instead:

```json
{
  "bearer_token_env": "PROMPT_SERVER_TOKEN",
  "runner": {"provider": "mock"}
}
```

The mock streams and saves a deterministic echo prefixed with
`Mock response:`. It still uses the standard job API and bearer token.
For Claude or Codex, install and authenticate the selected CLI. Its
credentials are separate from the server token. Set the token and start
the server:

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

HTTP routes call `PromptQueue` through `JobsDependency`. The queue
manages job state through `PromptJobManager`, which owns access to
`PromptStore`. Submit and retry return `202` once the store write
succeeds. They don't wait for an execution slot or a runner result.
Read, list, and cancel don't schedule work.

`PromptQueue` sends a payload-free `CheckForWork` message to
`PromptAgent`. The agent claims the oldest pending `PromptJobRecord`
through the queue and runs its stored text using the runner Agent Proc
bound to it, or invokes an explicitly registered handler. It does
both in the same slot. The job record doesn't go through Hive Queue.
If the store is empty, the agent goes idle until the next wake-up.

A slot stays occupied until the runner exits, output is saved, and the
terminal write settles. The default is one slot. Raising
`max_concurrent_jobs` allows jobs to finish out of order without changing
FIFO claim order.

For live output, the runner emits a `PromptOutputEvent` for each text
chunk, labeled `stdout` or `stderr`. The handler gets only the
`emit` callback. `PromptQueue` owns the per-attempt buffer and gives its
single drain loop a `read_next()` callback. The server's console writer
is a queue output listener. SSE subscribes by job ID to committed
changes through `PromptJobManager`, not to the output buffer.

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
| `runner.provider` | `claude` | `claude`, `codex`, or `mock`. One runner profile is shared across registered agents. |
| `runner.model` | `sonnet` for Claude | Optional model override. Omit for Codex to use its CLI-configured model. |
| `runner.command` | Provider name for live CLIs | Executable name on the runner's `PATH` or an explicit path. The mock does not start a command. |
| `runner.cwd` | Process working directory | Working directory for the runner. Use a Git workspace accepted by your Codex CLI when running Codex. |
| `runner.environment` | Inherit | A nonempty object of string values replaces the child environment. An omitted or empty object inherits it. In either case the server-token variable is removed. |
| `runner.timeout_ms` | `600000` (10 minutes) | Positive integer. Deadline for a CLI runner invocation. |
| `runner.max_buffer_bytes` | `1048576` (1 MiB) | Positive integer. Capture limit per stdout or stderr pipe, not a cap on all stored jobs. |

Model, command, working directory, child environment, deadline, and pipe
capture settings apply to live CLI runners, not the mock.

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

## Supply a store and runner in Python

Pass configured instances directly. This example uses SQLite and the
credential-free mock runner with the built-in prompt routes.

```python
from pathlib import Path

from prompt_server import ServerSettings, create_server
from prompt_server.queue.runner.mock_runner import MockRunner
from prompt_server.storage.stores import SQLitePromptStore

settings = ServerSettings(bearer_token_env="PROMPT_SERVER_TOKEN")
store = SQLitePromptStore(Path("jobs.db"))
runner = MockRunner()

create_server(settings, store=store, runner=runner).launch()
```

Use `PromptServer(settings, store=store, runner=runner)` instead if you want
to register all agents and routes yourself. An omitted store uses
`MockStore` unless legacy settings select another backend. The queue opens
the supplied store before serving requests, then closes it after active
attempts and final writes settle. The job routes and queue share that
same instance. Building the app does not open the store.

A custom store implements `PromptStore`, including its async `start()`
and `close()` methods. A custom runner implements `Runner.run(prompt,
emit=...)`. Explicit instances replace the corresponding factory
arguments for that setup. The existing CLI and JSON format are unchanged.

## Add an agent and routes

The [runnable summary example](examples/summary_server.py) keeps the built-in
routes and adds a `summary` agent, `POST /summaries`, and
`GET /summary-info`. Save the quick-start config, set the token, then launch
this script **instead of** the built-in CLI on the same port:

```sh
.venv/bin/python examples/summary_server.py --config server.json
```

### Define the agent

An agent is an async handler that executes one job attempt. It receives
the original prompt and two keyword-only arguments, `runner` and `emit`.
The runner is shared across jobs. The output callback belongs to this
attempt. Register the handler directly. The server doesn't invoke it at
registration or startup.

```python
from prompt_server import OutputSink, Runner


async def summarize(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
    task = f"Summarize the following text in three concise bullet points.\n\n{prompt}"
    return await runner.run(task, emit=emit)
```

Forwarding `emit` lets the server save and stream the runner output.
The handler can transform the prompt without changing the stored text.
It can also return a response without calling the shared runner. If
concurrency is enabled, keep per-attempt state local to the handler.

### Bind routes and select the agent

Route handlers use normal FastAPI signatures. `JobsDependency` exposes
the queue's job operations, so the POST handler saves a job and returns without
waiting for execution.
The route chooses the agent by its registered name. Clients don't need to
supply an agent name. A route like `summary_info` can respond without queuing
anything.

```python
from pathlib import Path

from prompt_server import (
    JobResponse, JobsDependency, PromptRequest, create_server, serialize_job,
)
from prompt_server.server.config import load_settings


async def submit_summary(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
    job = await jobs.submit(agent="summary", prompt=body.prompt)
    return JobResponse(success=True, result=serialize_job(job))


async def summary_info() -> JobResponse:
    return JobResponse(success=True, result={"agent": "summary", "submission_route": "/summaries"})


settings = load_settings(Path("server.json"))
server = (
    create_server(settings)
    .agent("summary", summarize)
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

## System components

See the [coding guide](doc/code-gudie.md) for reusable Python style
and package organization conventions.

| Package | What it owns |
| --- | --- |
| [`server/`](src/prompt_server/server) | `PromptServer`, startup configuration, and the CLI. It wires the other components together. Bind agents and routes here, then call `.build()` for an ASGI app or `.launch()` to start the server. |
| [`jobs/`](src/prompt_server/jobs) | Detached `PromptJobRecord` snapshots, job errors, and `PromptJobManager`, which binds the configured store and exposes job operations and committed updates. |
| [`storage/`](src/prompt_server/storage) | The shared contract in `prompt_store.py` and its query types. Concrete backends live in `stores/` and own atomic transitions, filtering, and pagination. Both return normalized `PromptJobRecord` values. |
| [`queue/`](src/prompt_server/queue) | `PromptQueue` owns job admission, wake-ups, and attempts. `PromptAgent` receives `CheckForWork` and processes built-in prompts, `PromptQueueOptions` holds queue limits, and `PromptOutput` buffers unsaved chunks per attempt. |
| [`api/`](src/prompt_server/api) | HTTP authentication, routes, request and response models, and SSE. Routes use queue job operations rather than calling the runner. |

The package root contains only public exports. Use
`from prompt_server import PromptServer` to compose a server. If an extension
imports from an older top-level module, see the [RC.2 import migration guide](docs/RELEASE-rc2.md#python-import-migration).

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
