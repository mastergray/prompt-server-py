# Prompt Server for Python

Prompt Server is a local HTTP job queue for prompt-driven services. See the
[spec](docs/spec.md) for the server contract and the [roadmap](docs/ROADMAP.md)
for milestone scope.

## Run locally

Use Linux, Python 3.11 or newer, and uv. Install from the lockfile:

```sh
uv sync --locked
```

Save this configuration as `server.json`:

```json
{
  "bearer_token_env": "PROMPT_SERVER_TOKEN",
  "runner": {"provider": "claude", "model": "sonnet"}
}
```

Set a bearer token and start the server. The configured environment variable
is removed from the runner's environment. The selected CLI uses its own
credentials and must be available on the runner's `PATH`.

```sh
export PROMPT_SERVER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
.venv/bin/prompt-server --config server.json
```

The server selects one runner at startup. Claude/Sonnet is the default. To
use Codex, set `"runner": {"provider": "codex"}` and start in a Git workspace
accepted by your Codex CLI, or set `runner.cwd` to one. Codex uses its own
configured model unless you provide `runner.model`.

In another terminal with the same token set, submit a job:

```sh
curl -sS http://127.0.0.1:8000/prompt \
  -H "Authorization: Bearer $PROMPT_SERVER_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{"prompt":"Say hello in one sentence."}'
```

Use the returned ID with `GET /prompt/{id}` to poll for the current response.
`GET /prompts` lists metadata without prompt or response text.
`DELETE /prompt/{id}` cancels a pending job, and `POST /prompt/{id}/retry`
requeues a failed job under the same ID. Jobs run one at a time by default. The in-memory
store loses all jobs when the server restarts.

To allow overlapping jobs, add `"max_concurrent_jobs": 2` to the top level of
the JSON config and restart. The limit applies across all agents. Jobs are
claimed in queue order, but can finish in any order. An agent instance can run
multiple jobs at once under this setting, so custom agents should keep
per-attempt state local to each invocation.

### Watch a job with Server-Sent Events

```sh
curl -NsS "http://127.0.0.1:8000/prompt/1/events" \
  -H "Authorization: Bearer $PROMPT_SERVER_TOKEN"
```

The stream starts with a `snapshot`, then sends `output` and `status` events.
It closes when the job reaches a terminal state. Reconnect for the latest
snapshot if a connection drops. The server does not replay events, and it
disconnects clients that fall behind their bounded buffer.

### SQLite durability

Memory is the default. To keep jobs across restarts, add a `store` setting
to the JSON configuration:

```json
{
  "bearer_token_env": "PROMPT_SERVER_TOKEN",
  "store": {"backend": "sqlite", "path": "data/jobs.db"}
}
```

The path is relative to the configuration file. Keep the database directory
on a persistent filesystem, including SQLite's WAL sidecar files. Use one
server process per database. At startup, pending jobs keep their queue
position and any job left processing becomes `ERROR` with
`PROMPT_INTERRUPTED`. Its saved output stays readable, and the server never
retries it automatically.

## Extend and test

`create_server(settings)` registers the built-in prompt routes. Chain
`.agent(name, factory)` and uppercase HTTP methods such as `.POST()` to add
your own. Route handlers use standard FastAPI signatures and can obtain the
shared job service through `JobsDependency`. Use `.build()` to get the app
without opening a socket or `.launch()` to serve it.

```sh
.venv/bin/python -m pytest
```

After installing dependencies, tests need no network access or provider
credentials. Most use a controlled fake runner. The adapter tests use a
temporary local executable in place of the provider CLI.

The `PromptStore` contract suite is parameterized so SQLite can run the same
cases in Milestone 2.

### Docker restart staging

With a local Docker daemon and Docker Compose available, run:

```sh
PROMPT_SERVER_DOCKER_STAGING=1 .venv/bin/python -m pytest -m docker_staging
```

Compose builds a local test image and exposes the server on a temporary
loopback port. It uses a fake CLI and requires no model credentials. Each
test replaces the container while keeping its SQLite named volume, then
removes the temporary test project and volume. Image builds may need network
access to fetch base images and locked dependencies. No image is published.

### Opt-in Sonnet qualification (1B, 3B, and 4B)

With an authenticated Claude Code CLI on your `PATH`, run:

```sh
PROMPT_SERVER_LIVE_SONNET=1 .venv/bin/python -m pytest -m live_sonnet
```

The tests send short, synthetic prompts through the server and check stdout,
saved results, process cleanup, and SSE over a local HTTP connection. The 4B
check verifies two live Sonnet processes overlap and keep their results
separate. The tests skip by default and do not check for exact model wording.
Use `-k live_sse` for just 3B or `-k live_concurrency` for just 4B.

### Opt-in Codex qualification (Milestone 5)

With an authenticated Codex CLI and Git on your `PATH`, run the same live
suite against Codex:

```sh
PROMPT_SERVER_LIVE_CODEX=1 .venv/bin/python -m pytest -m live_codex
```

The two opt-in flags are independent. The Codex checks use a temporary Git
workspace and exercise raw output, deadlines, cleanup, and overlapping SSE
streams without sending repository content.
