# Prompt Server for Python — direct composition roadmap

**Status** — Follow-on to RC.2. The
[direct composition spec](spec-rc3.md) records the target design and
transition from RC.2. No release date is committed.

For each implementation milestone, commit the new acceptance tests first.
Commit the implementation separately after those tests and the relevant
regressions pass.

## Coding style for the refactor

Use the conventions established in
[PromptQueue's RC.2 refactor](spec-rc2.md#promptqueue-code-organization-and-job-errors)
for files changed by these milestones. Put the main class above its
private supporting classes. Within a class, order members as follows
and omit empty sections:

1. Class fields
2. Constructor
3. Properties
4. Public instance methods
5. Private instance methods
6. Class methods
7. Static methods

Give each class and method a short docstring. Comment imports by what
they do in the file, grouping related imports when the comment covers
their roles. This is part of reviewing the refactored files, not a
separate cleanup of unrelated modules.

## 4.1. Queue-owned store lifecycle

**Status** — Complete. Lifecycle acceptance tests landed in `4ba69d8`.
The store contract, server regression suite, and Docker restart checks
passed. An explicitly reused store keeps its history across sequential
lifespans.

Refactor these classes:

- `PromptStore` defines one async lifecycle for all stores.
- `PromptQueue` starts and closes the store and validates saved pending
  jobs before dispatch.
- `SQLitePromptStore` handles opening, recovery, and closing for SQLite.
- `MemoryPromptStore` becomes `MockStore`, the default in-memory store.
- `PromptServer` and `Jobs` stop owning store startup work.
  `PromptServer` waits for the queue before admitting HTTP requests.
  `Jobs` uses the same shared store for job operations.

Use a recording store to verify startup precedes any claims or HTTP
admission. Verify partial startup cleanup, shutdown after the last
write, and one shared instance for jobs and the queue. Reuse the store
contract and SQLite restart tests to protect recovery, FIFO ordering,
and attempt fencing.

## 4.2. Direct store and runner composition

**Status** — Complete. Tests landed in `e0c0b9f` before implementation.
Both the new constructor path and the existing compatibility paths
passed the local and Docker regression tests.

Refactor `PromptServer` to accept configured
`PromptStore` and `Runner` instances, and update the `create_server()`
helper to forward them. Keep agent handlers registered in Python.
Keep `ServerSettings` focused on server concerns rather than making
it responsible for constructing explicitly supplied dependencies.
Retain the RC.2 factory and settings paths during the transition.

`PromptRunner` and `MockRunner` remain concrete implementations of
`Runner`. Their execution behavior does not need a refactor. Custom
instances use the same interface.

Exercise a custom store and runner instance through the real prompt
route. Verify that the constructor and `.build()` do not start the
store, that an injected runner is used as supplied, and that a
Python-registered handler runs with those dependencies.

## 4.3. Qualify and document the candidate

**Status** — Complete for local review. See the
[qualification and migration notes](RELEASE-rc3.md) for the results.
Publishing or tagging the candidate is a separate step.

Run the shared store, HTTP, and SSE suites, the Docker restart checks,
and the opt-in live Claude and Codex checks. Verify the downstream
`rag-db-py` composition against the new constructor. Qualification
does not call for additional class refactors. Update the README and
provide migration examples for custom stores and runners before
proposing a release.
