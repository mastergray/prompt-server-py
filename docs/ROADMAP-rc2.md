# Prompt Server for Python — RC.2 roadmap

**Status** — Planned for `v0.1.0-rc.2`. The [RC.2 spec](spec-rc2.md)
defines the target behavior. The [original roadmap](ROADMAP.md) records
the milestones behind RC.1.

The goal is to replace Prompt Server's custom scheduling loop with one
Agent Proc execution actor. `PromptStore` remains the only job backlog.
HTTP persists job changes directly, and Hive Queue carries work-available
signals rather than a second copy of pending jobs. Neither Hive Queue nor
Agent Proc needs an upstream change.

For each milestone, commit any new acceptance tests before making runtime
changes. Keep implementation in a separate commit after those tests and
the relevant regression tests pass. Reuse existing coverage where it
already verifies the milestone's behavior.

## 1. Replace the dispatcher

**Status** — Complete. Acceptance tests landed in `6ce2541`, followed by
the verified implementation in `6842d5f`.

**Acceptance tests.** Keep the shared store contract for memory and SQLite.
Use a gated fake runner to verify
FIFO claims, idle wake-up, a submit racing an empty check or slot release,
cancellation of a pending job while a runner is busy, and same-ID manual
retry at the tail. Cover duplicate wake-ups and verify that HTTP acceptance
does not wait for execution.

**Implementation.** Wire the existing HTTP routes to persist changes and
signal work. Register an Agent Proc execution actor that receives the signal, calls
`PromptStore.claim_next()`, and runs the assigned agent. Use one execution
slot by default and preserve the existing opt-in concurrency setting.

This milestone passes when the old scheduling loop is gone, idle wake-ups
and FIFO claims work, and the actor holds its slot through output delivery,
runner cleanup, and the terminal write. An ordinary runner failure affects
only that job. Keep public HTTP and SSE behavior unchanged. The Python
extension API binds async handlers directly, replacing startup factories.

## 2. Verify recovery and shutdown

**Status** — Complete. Acceptance tests landed in `604f78d`. The SQLite
subprocess test verified an abrupt exit after commit but before notification,
and the Docker staging tests passed both graceful and abrupt container
replacement. The local regression suite passed without runtime changes.

Add and commit missing recovery and shutdown tests, then run the SQLite
and Docker acceptance scenarios, including an abrupt stop after a job is
saved but before its wake-up. Pending jobs must still run in
store order after startup, without copying them into Hive Queue.
Interrupted attempts become `ERROR` and require manual retry.

Verify external halt, graceful drain, and interruption when the grace
period expires. No new attempts start after halt. Active runners are
reaped, and a terminal-write failure blocks new starts without causing the
runner to execute again.

## 3A. PromptQueue Refactoring

**Status** — Complete. Acceptance tests landed in `8263fcf` before the
implementation. The mock profile, direct handler arguments, and new queue
layout passed verification.

**Acceptance tests.** Update the layout and composition tests to cover the
new queue module paths and handler signature. Verify that handlers are
called with the stored prompt and shared runner, receive a distinct
`emit` callback for each attempt, and can return a final answer without
emitting any chunks. Cover the `mock` JSON profile through `POST /prompt`
and SSE, with predictable saved chunks and a deterministic final result
without a provider CLI or credentials. Keep the Claude Sonnet and Codex
configuration tests.

**Implementation.** Organize the queue around `PromptQueue`,
`CheckForJobs`, `PromptOutput`, the runner package, and the built-in
`prompt_agent`, as defined in the [RC.2 spec](spec-rc2.md). Keep the
attempt lifecycle in `PromptQueue`. Replace Prompt Server's
`AgentContext` with keyword-only `runner` and `emit` arguments and add
the opt-in `MockRunner`. Preserve the stored agent name `"prompt"`,
existing HTTP and SSE behavior, and Agent Proc's worker context.

Reuse the existing regression tests for FIFO claims, duplicate
`CheckForJobs` messages, output overflow, persistence before SSE, slot
release, and recovery.

## 3B. PromptOutput Ownership and Read Interface

**Status** — Complete. The output ownership and read callback tests
landed in `421163c` before implementation. Local, Docker, live-runner,
and downstream checks passed after the changes.

Rename `OutputEvent` to `PromptOutputEvent` and move it and `OutputSink`
into `prompt_output.py` alongside `PromptOutput`, the handoff for the
streamed runner response. Have the live and mock runners use the output
module directly. Rename `queue_messages.py` to
`prompt_queue_messages.py`. Keep the handler signature, output ordering,
overflow behavior, and SSE contract unchanged.

Keep `PromptQueue` in charge of buffer lifetime. Give the single drain
loop an async `read_next()` callback instead of the `PromptOutput`
instance. The handler still gets only `emit`. Do not add a reader
subclass, another queue, or output fan-out.

Verify the public `PromptOutputEvent` and `OutputSink` exports resolve to
the types in the output module and that `CheckForJobs` uses the renamed
module. Test FIFO reads, an open empty buffer, draining after close,
and a waiting reader waking on close. Reuse the existing mock, live
adapter, console, overflow, and SSE regression tests.

## 3C. PromptQueue Structure and PromptJobError Ownership

**Status** — Complete. The error factory tests landed in `c648dbf`
before implementation. Local, Docker, live-runner, and downstream
verification passed with the existing saved codes and messages.

Reorganize `prompt_queue.py` using the class member order from the
[RC.2 spec](spec-rc2.md#promptqueue-code-organization-and-job-errors).
Document the purpose of its imports, classes, and methods. Keep a shared
private logger on `PromptQueue`.

Put the named factories for standard saved job errors on `PromptJobError`.
Have `PromptQueue` choose a factory when an attempt fails and have live
shutdown and SQLite recovery share `PromptJobError.interrupted()`. Verify the
factory values and reuse the existing failure, shutdown, recovery, and
SSE tests. Preserve saved error codes and messages, logging behavior,
and the queue, HTTP, and SSE contracts.

## 4. Direct composition, job lifecycle, and qualification

### Coding style for the refactor

See the [coding guide](../doc/code-gudie.md) for reusable Python style
and package organization conventions.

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
their roles. Document instance fields at initialization in the same
way, noting meaningful units, lifecycle ownership, or state transitions.
This is part of reviewing the refactored files, not a separate cleanup
of unrelated modules.

### 4.1. Queue-owned store lifecycle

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

### 4.2. Direct store and runner composition

**Status** — Complete. Tests landed in `e0c0b9f` before implementation.
Both the new constructor path and the existing compatibility paths
passed the local and Docker regression tests.

Refactor `PromptServer` to accept configured
`PromptStore` and `Runner` instances, and update the `create_server()`
helper to forward them. Keep agent handlers registered in Python.
Keep `ServerSettings` focused on server concerns rather than making
it responsible for constructing explicitly supplied dependencies.
Retain the existing factory and settings paths for RC.2.

`PromptRunner` and `MockRunner` remain concrete implementations of
`Runner`. Their execution behavior does not need a refactor. Custom
instances use the same interface.

Exercise a custom store and runner instance through the real prompt
route. Verify that the constructor and `.build()` do not start the
store, that an injected runner is used as supplied, and that a
Python-registered handler runs with those dependencies.

### 4.3. Qualify and document the candidate

**Status** — Complete for local review. See the
[qualification and migration notes](RELEASE-rc2.md#qualification) for the results.

Run the shared store, HTTP, and SSE suites, the Docker restart checks,
and the opt-in live Claude and Codex checks. Verify the downstream
`rag-db-py` composition against the new constructor. Qualification
does not call for additional class refactors. Update the README and
provide migration examples for custom stores and runners before
proposing a release.

### 4.4. PromptJob lifecycle and output observation

**Status** — Complete for local review. Acceptance tests landed in
`e10eadb` before implementation. All 211 Prompt Server tests passed,
including the Docker restart scenarios and the live Claude Sonnet and
Codex checks. All 210 downstream offline RAG DB tests passed against
this source in a temporary copy.

Refactor the existing `Job` record into `PromptJob`, the saved state
from HTTP submission to final response or error. Define `PromptJob`
and `CheckForWork` in `jobs/prompt_job.py`, and have
`PromptJob.check_for_work()` create the payload-free wake-up. Retire
`prompt_queue_messages.py` and update its internal imports and tests.
`PromptQueue` claims the job and owns the run, including its private
`PromptOutput` buffer and the attempt-bound `on_prompt_output`
callback. Pass that callback as the handler's existing `emit`
argument. Do not send a second copy of the job through Hive Queue.

Send `CheckForWork` to the queue-facing `prompt_agent` entry point.
Register that entry point through Agent Proc's inherited Hive Queue
worker API and remove the separate wake-up worker and
`_DispatchOnlyRunner`. Claim and invoke the job's assigned handler
in the same slot, keeping the existing handler signature and custom
agent registrations. Remove `_Outcome` from `prompt_queue.py` without
adding a replacement class. Save the returned response or `PromptJobError`
as the `PromptJob` terminal state. If a terminal write fails, retry
that write with the same result without rerunning the prompt.

Give `PromptQueue` one `options` parameter backed by
`PromptQueueOptions`, defined in its own `prompt_queue_options.py`
module. Move the per-attempt chunk limit to
`runner_output_capacity` and the execution limit to
`max_concurrent_jobs`, preserving their defaults. Keep the existing
server configuration names. Have `PromptServer` register the console
writer as an optional output listener instead of passing it to the
queue constructor.

Keep `PromptStore` authoritative for output and status. Refactor the
handoff currently handled by `JobEvents` so the queue saves progress
without depending on the SSE adapter. Use one notification path for
committed changes from both queue and HTTP operations. SSE subscribes
to those changes by job ID, not to the raw output callback or buffer.
Keep `PromptJob` passive, preserve stdout persistence and stderr
console delivery, and keep the existing HTTP and SSE contracts.

Commit acceptance tests before implementation. Cover the message
factory, the same job ID from submission to completion, streamed
preview followed by a final answer or failure, per-attempt callback
isolation, stale attempt writes after retry, and cancellation with no
runner output. Verify a racing write is visible in the SSE snapshot or
job-scoped stream and that a slow subscriber does not hold up the
runner. Verify the options independently control buffering and
concurrency, and that the queue works without a console listener.
Verify direct `CheckForWork` delivery, dispatch to both default and
custom handlers, and terminal write retry without runner re-execution.
Reuse FIFO, shutdown, and SQLite restart checks. Follow the class,
import, and instance-field documentation guidance above for files
changed by the refactor.

Include `prompt_output.py` in the style refactor. Review
`PromptOutput` and `PromptOutputEvent` for class section order,
docstrings, import comments, and field documentation. Reuse the
existing FIFO drain, overflow, and close tests to confirm the style
changes preserve behavior.

### 4.5. Queue handler and worker registration

**Status** — Implemented and committed. Worker binding tests landed in
`7b15905` and the implementation landed in `af2c2f2`.

Replace the constructor's handler mapping with
`PromptQueue.agent(name, handler)`. The queue owns the registry and
freezes it when startup begins. `PromptServer` registers handlers
from the built app's snapshot before starting the queue. Preserve the
public `PromptServer.agent(...)` flow and async handler signature.
Have `create_server()` register the HTTP routes without registering a
runner passthrough.

Register the queue's configured runner with its Agent Proc instance.
Define `AGENT_ID = "prompt_agent"` on `PromptAgent` in
`agents/prompt_agent.py`. Have `PromptAgent.registerTo` bind its
`worker` class method to that runner through Agent Proc's agent
registration. The worker receives Agent Proc's native context and
uses its bound runner. Keep per-queue callbacks on the binding and
out of the shared environment.

On a wake-up, the worker initiates a guarded claim. The store
atomically marks the job `PROCESSING` and returns the `PromptJob`
containing the text. The agent runs a built-in `"prompt"` job
directly from that text, or invokes its explicitly registered
handler. Keep output, cancellation, and persistence in the queue.
Do not add a separate process method, dummy runner, or another job
message.

Keep `CheckForWork` as the payload-free wake-up and
`PromptJob.check_for_work()` as its factory. Send it at startup and
use `PromptQueue.check_for_jobs()` after successful submissions or
explicit retries without waiting for the worker. After processing a
claimed job, check again to drain the backlog. After an empty check,
release the slot and stay idle until a new wake-up. Do not re-send a
wake-up after an empty check or add polling.

Commit acceptance tests first. Update the 4.4 constructor test to
remove `agents` from the signature. Verify explicit registration,
rejection of invalid or duplicate registrations, and rejection of
late registrations even while store startup is waiting. Verify that
the built app keeps its handler snapshot and that the queue uses the
same resolution for pending-job validation and dispatch. Verify a bare
server with an explicitly added route runs a built-in prompt without
registering a handler, and that an explicit handler still takes
precedence. Verify the class worker binds to the configured runner
through Agent Proc, reads the text from the job it claims, and
releases its slot on failure. Verify wake-ups and runner bindings
stay isolated across queue instances without shared environment state.
Verify the message has no job payload. Verify startup finds persisted
work, an empty check
does not trigger another, and a submission or retry can wake the
worker again even if it races with an empty check.

### 4.6. Manage job state through PromptJob

**Status** — Superseded by 4.8. This section records the earlier
implementation and local verification.
The job-operation tests landed in `2540d18`, and the record-boundary
acceptance tests landed before implementation in `2e20cd1`. All 237
Prompt Server tests passed, including Docker restarts and live Claude
and Codex checks. All 210 offline RAG DB tests passed in a temporary copy.

Move the job operations in `Jobs` onto `PromptJob` and retire
`jobs/service.py`. Use `create`, `get`, and `list_jobs` for record
operations and `claim_next` for the guarded claim. Use instance methods
to append output, finish, cancel, and retry an existing job. Pass
`PromptStore` explicitly and keep its
atomic transitions and attempt fencing intact. Do not add a generic
`.save()` or store references on job records.
Build jobs with a normal constructor. Change `PromptStore` to return
backend-neutral `PromptStoreRecord` values and record pages from SQLite
and memory. Add the static `PromptJob.from_record(record)` mapper. Use
it for label-to-code conversion and construction without store I/O or
scheduling. Have job operations return `PromptJob` objects or pages
of jobs to the queue and routes, preserving the pagination boundary.
Use the `PromptJob` prefix for job-facing errors, filters, and pages.
The store applies filters, ordering, and page limits. Its filter type
takes stable labels, and its page type carries records. The job-facing
counterparts use integer status codes and carry mapped jobs. Keep HTTP
cursors in the API and leave `limit` and `before_id` as explicit inputs.
Local job edits must not change stored state. Keep the SSE feed on the
committed-record boundary and document the return-type change for
custom stores.

Move `CheckForWork` next to `PromptAgent.worker` in
`agents/prompt_agent.py` and remove `PromptJob.check_for_work()`.
Have the queue send `CheckForWork()` directly. Empty checks still
leave the worker idle rather than scheduling another wake-up.

Replace the status enum with the `PromptJob.STATUS` label-to-code map.
Use `-1` for `ERROR` and keep HTTP, SSE, SQLite, and filter cursors
compatible with the existing labels.

Have `PromptQueue` use those job operations instead of calling the
store directly for job state. The queue still starts and closes the
store, validates handler bindings, manages admission and execution,
and wakes the worker after submit or retry commits. `PromptAgent`
still runs the claimed job in the same slot, and `CheckForWork` stays
a payload-free signal. Preserve `JobsDependency` for custom routes,
HTTP validation and response behavior, SSE, and SQLite compatibility.

Commit acceptance tests first. Cover the record contract and static
mapper against both stores, including status filters and pagination.
Verify the queue and routes receive jobs rather than records. Cover
stale writes after a retry, cancellation racing a
claim, and waking the worker after a committed write if HTTP disconnects.
Verify existing custom routes can submit, read, list, cancel, and retry
through `JobsDependency`. Reuse the queue lifecycle, restart, and SSE
regressions before qualifying the change.

### 4.7. Unify PromptJobError codes

**Status** — Implemented. The tests landed first in `3e2f041`.

Replace the separate `PromptJobOperationError` type with
`PromptJobError`. Define the `PromptJobError.CODE` class dictionary and
use the positive integer identifiers 1 through 8 specified in the
[RC.2 spec](spec-rc2.md#promptjoberror-codes). Preserve the existing
labels in SQLite, HTTP, and SSE. Save errors when attempts fail and
raise them when operations are rejected. Keep the HTTP response status
mapping in the API.

Commit tests before implementation. Cover the exact code map, saved
error round trips in both stores, and unchanged HTTP and SSE error
labels. Verify the existing HTTP rejection statuses and that rejection
does not mutate the job. Test `AGENT_NOT_REGISTERED` as both a saved
attempt failure and a raised rejection.

### 4.8. Put job persistence behind PromptJobManager

**Status** — Implemented and verified locally. Release qualification pending.
Supersedes the job and record split from 4.6. Acceptance tests landed
before implementation in `250f60e` and `9184fa9`. The offline suites
passed with 234 Prompt Server tests and 210 downstream RAG DB tests,
including the `PromptJobRecord` rename and legacy import checks.
Docker and live-runner qualification were not repeated for this milestone.

Construct one `PromptJobManager` per built server with the configured
`PromptStore`. Keep the store private to the manager. Pass the manager
to `PromptQueue` for lifecycle and job operations, and route SSE
subscriptions through the job-facing interface. Keep `JobsDependency`
for routes and preserve the queue's save-then-wake behavior.

Move the subscriber registry, snapshot-and-subscribe coordination, and
post-commit publication into `PromptJobManager`. Remove
`ObservedPromptStore` and let the manager call the configured store
directly. The store remains responsible for persistence and atomic
transitions. Keep `PromptJobManagerEvent` as the subscription payload
and leave the SSE wire format unchanged.

Group concrete store backends under `storage/stores/` and name the
shared contract module `storage/prompt_store.py`. Keep the previous
storage import paths as compatibility re-exports.

Rename the data-only `PromptJob` class to `PromptJobRecord`. It is the
single normalized data class returned by store adapters and used by
the manager, queue, and routes. Do not add a separate `PromptStoreRecord`
or a record-to-job mapping step. Preserve persisted status labels, attempt fencing, and
the HTTP and SSE response formats.

Keep `PromptStoreFilters` as the single listing filter type and
`PromptStorePage` as the single page type. The store filters, sorts,
and paginates. The manager returns the page of `PromptJobRecord` values with
its next-page boundary intact. Remove `PromptJobFilters` and
`PromptJobPage`. The route renders the data and encodes the HTTP cursor.

Commit acceptance tests before implementation. Verify isolated
manager/store binding across apps, lifecycle delegation and startup
recovery, equivalent normalized data and detached reads from both
stores, listing and cursor continuity, and rejection of stale attempt
writes. Verify a racing commit appears in the SSE snapshot or the live
feed, failed writes produce no event, and a slow or disconnected
subscriber cannot delay runner output. Verify built-in and custom
routes and the queue can use their job interfaces without direct
store access. Document the Python interface changes for custom stores.

Review and push the updated `rc.2` branch before merging into `main`. Once the
candidate is accepted, merge it, update the release version on `main`,
and tag the resulting commit `v0.1.0-rc.2`. Then push `main` and the tag.

## Future Considerations

- Multiple server processes sharing one durable store.
- Additional persistence backends.
- Buffered HTTP control commands, only if a concrete use case needs them.
