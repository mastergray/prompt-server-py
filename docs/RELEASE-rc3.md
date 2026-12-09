# Prompt Server for Python — RC.3 qualification and migration notes

**Status** — Qualified locally. This candidate has not been tagged or released.

## What changed

- `PromptServer` and `create_server()` accept configured `store=` and
  `runner=` instances. Explicit instances bypass legacy profile
  selection for that dependency.
- `PromptQueue` opens and closes the store it shares with `Jobs`.
  Startup recovers abandoned SQLite attempts before dispatch. Shutdown
  keeps the store available through the last terminal write.
- `MockStore` is the default in-memory store. A new instance starts
  empty. Reusing an instance across sequential lifespans retains its
  in-process history.

## Migrate Python composition

| RC.2 pattern | RC.3 equivalent |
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

- All 190 local Prompt Server tests and both Docker restart scenarios
  passed.
- All 10 opt-in live tests passed with authenticated Claude Sonnet
  and Codex CLIs.
- All 210 offline `rag-db-py` tests passed in a temporary copy using
  the direct constructor. The downstream repository and dependency pin
  were not changed. Its PostgreSQL, browser, and live-host suites were
  not part of this check.
