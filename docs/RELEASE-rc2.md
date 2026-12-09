# Prompt Server for Python — v0.1.0-rc.2

This candidate replaces the custom dispatcher with one queue worker.
`PromptStore` remains the only job backlog. Hive Queue dispatches
`CheckForWork` to the `prompt_agent` entry point without job IDs or
prompt text. The entry point claims a `PromptJob` and invokes its
registered handler in the same slot.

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
  `PromptQueue` passes the shared runner and a per-attempt output callback
  as keyword arguments. Prompt Server no longer exports `AgentContext`.
  The queue-facing agent receives Agent Proc's native context with
  the real configured runner, not a dummy binding.
- Set `runner.provider` to `mock` to exercise the same prompt route, saved
  output, and SSE without a provider CLI or credentials. Claude Sonnet
  remains the default, and Codex remains opt-in.
- `PromptOutput` owns the streamed output types and gives the queue's
  drain loop a `read_next()` callback. The server registers the console
  writer as a listener. SSE follows committed job changes by ID without
  depending on the queue buffer. The SSE wire format is unchanged.
- `PromptQueueOptions` groups the prompt size and per-attempt chunk
  limits with worker concurrency without changing server configuration
  names.
- `PromptJobError` is used for saved failures and rejected operations.
  Python uses the stable integer `error.code`. Persistence, HTTP, and SSE
  continue to use `error.label`. The old error type names are aliases for
  this one class.
- `PromptServer` and `create_server()` accept configured `store=` and
  `runner=` instances. Explicit instances bypass legacy profile
  selection for that dependency.
- `PromptQueue` opens and closes the store and manages state through
  `PromptJob` operations. The separate `Jobs` implementation is gone.
  Built-in and custom routes continue to use `JobsDependency`.
  Startup recovers abandoned SQLite attempts before dispatch, and
  shutdown keeps the store available through the last terminal write.
- Python job snapshots use integer status codes from `PromptJob.STATUS`
  and expose `job.status_label` for the text label. HTTP, SSE, and
  SQLite still use the same labels. The older `JobStatus.DONE` style
  import from `storage.store` remains available for code comparisons,
  but no longer refers to an enum.
- `PromptJob` instances are mutable local records. A field assignment
  does not persist anything. Both built-in stores return detached
  records and apply changes through their guarded operations.
- `MockStore` is the default in-memory store. A new instance starts
  empty. Reusing an instance across sequential lifespans retains its
  in-process history.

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
| `prompt_server.agents` or `prompt_server.queue.runner_adapter` for runner types | `prompt_server.queue.runner.prompt_runner` |
| `prompt_server.cli` | `prompt_server.server.cli` |
| `prompt_server.config` | `prompt_server.server.config` |
| `prompt_server.jobs` for `Jobs` | `prompt_server.jobs.service` |
| `prompt_server.server` for agent and route types | `prompt_server` for the public types, or the component that defines them |
| `prompt_server.sqlite_store` | `prompt_server.storage.sqlite` |
| `prompt_server.sse` | `prompt_server.api.sse` |
| `prompt_server.store` | `prompt_server.storage.store` |
| `prompt_server.worker` or `prompt_server.queue.dispatch` for `PromptQueue` | `prompt_server.queue.prompt_queue` |
| `prompt_server.OutputEvent` | `prompt_server.PromptOutputEvent` |
| Internal queue wake-up modules, including `prompt_queue_messages` | `CheckForWork` in `prompt_server.queue.agents.prompt_agent` |

The installed CLI command is still `prompt-server`. Apps such as
`rag-db-py` need to update old imports and replace startup factories,
or handlers that used the earlier RC.2 `AgentContext`. Existing handler
objects can be wrapped in an async function:

```python
from prompt_server import OutputSink, Runner


async def handle(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
    return await existing_agent.run(prompt, emit=emit)

server.agent("custom", handle)
```

### Direct Python composition

| Earlier pattern | RC.2 direct composition |
| --- | --- |
| `runner_factory=build_runner` | Build the runner in your application and pass `runner=configured_runner`. |
| `store_factory=build_store` | Pass `store=configured_store` without opening it first. |
| `MemoryPromptStore` | Import `MockStore` from `prompt_server` or `prompt_server.storage.mock_store`. |
| Custom store | Implement the existing job operations plus async `start()` and `close()`. A durable store handles recovery in `start()`. |

The factory keywords remain available during this transition. Do not
supply both an instance and its corresponding factory. The existing
CLI configuration still works, and there is no new configuration
format for instances or handlers. HTTP, SSE, SQLite job records, and
the Python agent handler signature are unchanged.

## Qualification

- All 199 local Prompt Server tests and both Docker restart scenarios
  passed.
- All 10 opt-in live tests passed with authenticated Claude Sonnet
  and Codex CLIs.
- All 210 offline `rag-db-py` tests passed in a temporary copy based on
  `3c2fe25`, with updated imports and handler signatures, using the
  direct constructor. The downstream repository and dependency pin
  were not changed. Its PostgreSQL, browser, and live-host suites were
  not part of this check.
