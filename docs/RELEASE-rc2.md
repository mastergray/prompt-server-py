# Prompt Server for Python — v0.1.0-rc.2

This candidate replaces the custom dispatcher with one Agent Proc execution
actor. `PromptStore` remains the only job backlog. Hive Queue carries wake-up
signals without job IDs or prompt text.

## What changed

- Submit and retry persist the job before returning `202 Accepted`. Neither
  waits for a runner slot or a runner result.
- The actor claims jobs in FIFO order and holds a slot through runner
  cleanup, output handling, and the terminal write. One slot remains the
  default, with higher concurrency still opt-in.
- SQLite startup finds pending work even if the previous process exited
  between saving a job and signaling the actor. Interrupted attempts
  become `ERROR` with `PROMPT_INTERRUPTED` and require a manual retry.
- The code is grouped into `storage/`, `queue/`, and `api/`. `PromptServer`
  remains the entry point for binding routes and agents. Existing import
  paths still work.

## Upgrading from RC.1

No SQLite schema migration or configuration change is required. Use the
same database and keep agent names registered while pending jobs reference
them. The HTTP routes, custom route and agent registration APIs, and SSE
event contract are unchanged.

## Qualification

- Prompt Server passed 169 local tests and both Docker restart checks.
- Authenticated Claude Sonnet and Codex CLIs each passed five live tests
  covering saved output, final results, SSE, overlapping jobs, and cleanup.
- All 210 offline tests in `rag-db-py` at `3c2fe25` passed against this
  branch's Prompt Server source without changing the downstream dependency
  pin. The downstream PostgreSQL, browser, and live-host suites were not
  part of this check.
