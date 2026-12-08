# Prompt Server for Python — v0.1.0-rc.2

This candidate replaces the custom dispatcher with one Agent Proc execution
actor. `PromptStore` remains the only job backlog. Hive Queue dispatches
`CheckForJobs` to the worker without job IDs or prompt text. The worker
dispatches each claimed prompt directly to its registered handler.

## What changed

- Submit and retry persist the job before returning `202 Accepted`. Neither
  waits for a runner slot or a runner result.
- The actor claims jobs in FIFO order and holds a slot through runner
  cleanup, output handling, and the terminal write. One slot remains the
  default, with higher concurrency still opt-in.
- SQLite startup finds pending work even if the previous process exited
  between saving a job and signaling the actor. Interrupted attempts
  become `ERROR` with `PROMPT_INTERRUPTED` and require a manual retry.
- The code is grouped into `server/`, `jobs/`, `storage/`, `queue/`, and
  `api/`. `PromptServer` remains the entry point for binding routes and
  agents. Root-level compatibility modules have been removed.
- `PromptServer.agent(name, handler)` now binds an async handler directly.
  `PromptQueue` supplies the shared runner and a fresh output context when
  a job runs. The built-in agent uses `PromptRunner` to call the configured
  Claude or Codex runner from Agent Proc.

## Upgrading from RC.1

No SQLite schema migration or configuration change is required. Use the
same database and keep agent names registered while pending jobs reference
them. The HTTP routes, custom route registration API, and SSE event
contract are unchanged. Python agent registration changes as described
below.

### Python import migration

Public imports such as `from prompt_server import PromptServer, JobsDependency`
still work. For code that imports directly from a former module, use the
corresponding package path.

| Old import path | RC.2 import path |
| --- | --- |
| `prompt_server.agents` for agent types | `prompt_server` or `prompt_server.queue.agents` |
| `prompt_server.agents` for runner types | `prompt_server.queue.runner_adapter` |
| `prompt_server.cli` | `prompt_server.server.cli` |
| `prompt_server.config` | `prompt_server.server.config` |
| `prompt_server.jobs` for `Jobs` | `prompt_server.jobs.service` |
| `prompt_server.server` for agent and route types | `prompt_server` for the public types, or the component that defines them |
| `prompt_server.sqlite_store` | `prompt_server.storage.sqlite` |
| `prompt_server.sse` | `prompt_server.api.sse` |
| `prompt_server.store` | `prompt_server.storage.store` |
| `prompt_server.worker` | `prompt_server.queue.dispatch` |

The installed CLI command is still `prompt-server`. Apps such as
`rag-db-py` need to update old imports and replace startup factories
when they adopt RC.2. Existing job-handler objects can be wrapped in an
async function:

```python
async def handle(prompt: str, context: AgentContext) -> str:
    return await existing_agent.run(prompt, emit=context.emit)

server.agent("custom", handle)
```

## Qualification

- Prompt Server passed 170 local tests and both Docker restart checks.
- Authenticated Claude Sonnet and Codex CLIs each passed five live tests
  covering saved output, final results, SSE, overlapping jobs, and cleanup.
- All 210 offline tests passed in a temporary copy of `rag-db-py` at
  `3c2fe25` after updating its imports and registering async handlers
  against this branch's Prompt Server source. The tracked RAG DB repository and its
  dependency pin were unchanged. The downstream PostgreSQL, browser, and
  live-host suites were not part of this check.
