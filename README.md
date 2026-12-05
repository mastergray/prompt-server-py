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
is removed from the runner's environment. The Claude CLI uses its own
credentials and must be available on the runner's `PATH`.

```sh
export PROMPT_SERVER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
.venv/bin/prompt-server --config server.json
```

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
requeues a failed job under the same ID. Jobs run one at a time. The in-memory
store loses all jobs when the server restarts.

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
temporary local executable in place of the Claude CLI.

The `PromptStore` contract suite is parameterized so SQLite can run the same
cases in Milestone 2.

### Opt-in Sonnet qualification (1B)

With an authenticated Claude Code CLI on your `PATH`, run:

```sh
PROMPT_SERVER_LIVE_SONNET=1 .venv/bin/python -m pytest -m live_sonnet
```

The tests send short, synthetic prompts through the server and check stdout,
saved results, and process cleanup on normal completion and shutdown. They
skip by default and do not check for exact model wording.
