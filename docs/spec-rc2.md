# Prompt Server for Python — next release candidate

**Status** — Draft for `v0.1.0-rc.2`. This is an architecture delta to the
[RC.1 spec](spec.md), not a description of behavior already shipped. Keep
the RC.1 public HTTP, configuration, and SSE contracts unless this draft
explicitly changes them.

## Agreed topology

Use one Agent Proc instance over Hive Queue. The built-in
`prompt_agent` has a queue-facing entry point that receives a
`CheckForWork` wake-up, claims a job through the queue, and runs its assigned
handler in the same worker slot. HTTP routes, bootstrap, and event
publication stay outside that execution path.

| Component | Responsibility |
| --- | --- |
| HTTP routes and job dependency | Authenticate and validate requests. Use the queue's job operations through the existing `JobsDependency` interface. |
| `PromptStore` | Own the authoritative pending backlog, FIFO claim order, job history, and atomic attempt transitions. Return normalized `PromptJobRecord` data, not backend-specific rows. |
| `PromptJobRecord` | Carry the normalized data for one saved job. Hold no store reference and perform no I/O. |
| `PromptJobManager` | Hold the configured store privately and expose job reads, transitions, lifecycle, and observation. Do not schedule execution. |
| `PromptQueue` | Manage jobs through `PromptJobManager`, validate handler assignments, own admission and the attempt lifecycle, and send `CheckForWork` after committed submissions and retries. |
| `PromptAgent` | Claim the next job on wake-up, then run its stored prompt with the runner bound by Agent Proc or invoke its explicitly registered handler in the same slot. |
| Committed job observers | Observe saved job changes through a shared notification path. SSE projects those changes to HTTP frames. Slow subscribers do not occupy runner slots. |

Hive Queue schedules worker invocations, not stored jobs. The
`CheckForWork` wake-up carries no prompt, job ID, or second copy of the
pending backlog. The store is the only source of truth for what remains
runnable. The queue uses its handler registry to validate a job's
recipient without maintaining a separate list of agent names.
There is no control queue and no separate HTTP control actor. Do not
change or fork Hive Queue or Agent Proc.

## PromptJobRecord lifecycle

`PromptJobRecord` is a backend-neutral dataclass in `jobs/prompt_job_record.py`.
It contains the stable ID, original prompt, assigned agent, status,
response, optional error, timestamps, and enqueue sequence. A job is
a detached value, so local edits cannot change persisted state. It has
no store reference or persistence methods. Use this one job data shape throughout. Do not add a separate
`PromptStoreRecord` or a second job model with the same fields.

The enqueue sequence determines FIFO position and identifies the
current attempt. A manual retry keeps the ID and assigns a new sequence.

`PromptJobRecord.STATUS` maps status labels to integer codes. Use
`ERROR = -1`, `PENDING = 0`, `PROCESSING = 1`, `DONE = 2`, and
`CANCELLED = 3`. Store the code on the Python snapshot and use a
stable label in store filters. Keep labels in HTTP, SSE, SQLite,
and HTTP cursor fingerprints. There is no separate
`JobStatus` type.

1. **Submit.** HTTP asks the queue to enqueue a pending `PromptJobRecord`
   before returning `202 Accepted`. After the write, the queue sends
   `CheckForWork`. A successful explicit retry sends the same wake-up.
2. **Claim.** `PromptAgent.worker` receives the wake-up and initiates
   the claim through the queue and `PromptJobManager.claim_next()`.
   The store atomically marks the oldest pending job `PROCESSING`
   and returns the normalized `PromptJobRecord`. If none is available,
   the agent releases
   the slot without sending another wake-up.
3. **Run the prompt.** The agent reads `job.prompt` from the claimed
   record and runs it with the runner supplied in Agent Proc's context,
   unless the job has an explicitly registered handler. The queue
   provides the attempt's `on_prompt_output` callback. The runner
   emits chunks without knowing the job ID or how output is stored.
4. **Complete or fail.** Save the returned text on the job as
   `DONE`, or save a `PromptJobError` as `ERROR` and retain any response
   preview. The outcome is the job's terminal state, not a separate
   `_Outcome` object. Keep the returned text or error while retrying a
   failed terminal write. Do not rerun the prompt or represent an
   unsaved result as a stored snapshot. Output and terminal writes
   must still match the active attempt.

The worker runs the prompt and the store manages its state. The job
record is not a runner, mutable output buffer, or message passed
between workers.

### PromptJobManager and persistence

Define the shared contract in `storage/prompt_store.py`. Keep concrete
backends in `storage/stores/`, with separate modules for the mock and
SQLite stores.

Construct one `PromptJobManager(store)` per built server. It holds the
configured `PromptStore` privately. Do not bind the store on a class
variable or attach it to individual jobs. Give the queue the manager,
not the store. Built-in and custom routes use `JobsDependency`, the
FastAPI dependency for the app's queue-facing job operations. SSE
subscribes through `PromptJobManager`. The subscription returns a
`PromptJobRecord` snapshot and, for a nonterminal job, a feed of committed
`PromptJobManagerEvent` values.

Use manager methods for `create`, `get`, `list_jobs`, `claim_next`,
`append_output`, `finish`, `cancel`, and `retry`. The store still
performs atomic transitions and resolves races such as claim versus
cancel. Append and terminal writes pass the claimed job's ID and
attempt sequence and return a boolean rather than rereading a record.
A false result means the write did not apply to the active attempt. The manager
does not expose a generic save method, choose a store backend, or wake
the worker.

Each store normalizes its backend data to `PromptJobRecord` before returning
it. SQLite translates its saved status labels to integer job codes.
The mock store returns the same detached job shape. Create, get,
claim, cancel, and retry use that shared shape, with `None` for a
missing lookup or an empty claim. The manager passes those records
through without converting them into another job model. The normalization does not change
persisted labels, the SQLite schema, or HTTP and SSE formats.

### List jobs

`PromptJobManager.list_jobs()` takes `PromptStoreFilters`, `limit`,
and an optional exclusive `before_id`. The store applies the label-based
filters, ordering, and page limit. It returns the single
`PromptStorePage` containing `PromptJobRecord` items and `next_before_id`.
The manager passes the page through without constructing another page
or returning a tuple. Remove `PromptJobFilters` and `PromptJobPage`.
The HTTP route renders the items with its response model and handles
cursor encoding and decoding. Neither the route nor the queue reads
the store directly.

`PromptQueue` owns admission, handler checks, and the save-then-wake
sequence for submit and retry. A client disconnect after a committed
write must not suppress the wake-up. Preserve `JobsDependency` and
its methods for built-in and custom routes. The dependency can adapt
HTTP concerns such as prompt size validation without becoming a
second job service or calling the store directly.

## Python agent binding

`PromptServer.agent(name, handler)` binds an async handler directly. Its
signature is:

```python
async def handler(prompt: str, *, runner: Runner, emit: OutputSink) -> str:
    ...
```

This replaces both the RC.1 agent startup factory contract and the
Prompt Server `AgentContext` used in earlier RC.2 drafts. Remove that
wrapper and its public export. Do not support both handler signatures.
The server snapshots the registry when building the app and does not
call a handler until its job is claimed.

### Queue-owned handler registration

Construct `PromptQueue(job_manager, runner, options=...)` without a
store or a handler mapping. The queue owns its registry and exposes
`queue.agent(name, handler)` for explicit registration before startup.
`PromptServer.agent(name, handler)` stays unchanged for callers. Each
built app keeps its registration snapshot and registers those handlers
on its queue before starting it. Later changes to the server builder
do not affect an app that has already been built.

Reject invalid or duplicate names and non-async handlers. Freeze
registration when queue startup begins, before awaiting store startup
or validating pending jobs. Use one handler lookup for pending job
validation, HTTP submissions and retries, and dispatch. The lookup
checks the frozen registry before resolving the built-in handler.
Registering a handler does not invoke it or create another worker.

### Queue-facing prompt agent

In Milestone 4.5, define `PromptAgent` in `agents/prompt_agent.py`.
The class owns `AGENT_ID = "prompt_agent"` and the `registerTo` and
`worker` class methods. At initialization, `PromptQueue` registers
its configured runner under an internal runner ID with
`agent_proc.runner(...)`. `PromptAgent.registerTo` binds its worker
and that runner ID through
`agent_proc.agent(agent_id, runner_id, worker)`. Jobs do not choose
a runner by ID.

Agent Proc calls the worker with its native `AgentContext`. The
context provides the bound runner and the slot controls. The only
supported message payload is `CheckForWork`, defined next to the worker in
`agents/prompt_agent.py`. The queue creates `CheckForWork()` directly
at startup and when `check_for_jobs()` schedules a wake-up. No job
instance or `PromptJobRecord` factory is involved. The worker initiates the
claim and gets the prompt text from the returned `PromptJobRecord`, not
from the message.
It runs the built-in prompt through the context runner directly in
that slot. Do not add a separate `process_prompt` method, a separate
wake-up worker, a dummy runner, or another job message.

Bind queue-specific callbacks at registration, not on the class or in
Agent Proc's shared environment. The queue guards claims during
shutdown or unresolved terminal writes and owns buffering,
cancellation, and saving results. The agent releases the slot even
if execution fails. No `PromptAgent` instance is required.

### Built-in agent and runner profiles

The worker address `"prompt_agent"` is not the job's stored handler
name `"prompt"`. The worker handles a claimed `"prompt"` job directly
unless the app registered an explicit handler under that name.
Custom handlers keep their existing signature and receive the
configured runner and the attempt's `emit` callback. They do not add
an Agent Proc worker.

`create_server()` adds the `POST /prompt` route without registering a
runner passthrough. A bare server can process a `"prompt"` job but
does not expose that route unless the app adds it.

Use the configured runner supplied to `PromptQueue`. Where Agent
Proc's runner contract differs from the public `Runner` contract,
adapt the same configured instance without creating a second runner
or changing streamed output and final responses.

| `runner.provider` | Profile |
| --- | --- |
| `claude` | Default. `PromptRunner` uses Agent Proc's Claude runner with the `sonnet` alias unless a model is configured. |
| `codex` | Opt in. `PromptRunner` uses Agent Proc's Codex runner and lets the CLI choose its model unless a model is configured. |
| `mock` | Opt in for local testing. `MockRunner` emits predictable chunks and returns deterministic text without starting a CLI, making network calls, or requiring provider credentials. |

All profiles work with the same built-in agent. The mock is a runner,
not a separate agent or a fallback for a failed live runner.

## Compose the server with instances

Let Python applications pass configured dependencies to `PromptServer`.

```python
server = PromptServer(settings, store=sqlite_store, runner=configured_runner)
```

`store` implements `PromptStore` and `runner` implements `Runner`.
Applications can supply their own implementations without registering a
backend name or writing a factory just to hand over an instance. The
server wires these instances into the app without opening the store or
running a job during construction or `.build()`. Listener settings,
authentication, and execution limits remain server settings.

If no store or legacy store profile is supplied, use a new `MockStore` from
`storage/stores/mock_store.py`. It is an in-memory `PromptStore` that implements
the same job operations, FIFO claims, and attempt guards as a durable
store. It needs no external I/O and does not persist across process
restarts. The store default does not select a runner.

Agent handlers are Python functions. Register them in Python with
`PromptServer.agent(name, handler)`. Direct Python composition is the
scope of this change. The existing JSON launcher continues to work.

Keep Claude, Codex, and mock runner support. Provider setup must still
keep the server's bearer token out of the child environment.

### Compatibility with settings and factories

`create_server()` accepts the same instances and forwards them to
`PromptServer`. For RC.2, retain `runner_factory`,
`store_factory`, and the existing settings-based defaults for callers
that do not supply an instance. The default live profile remains
Claude Sonnet. Do not pass both a runner and its factory, or both a
store and its factory. An explicit instance bypasses that dependency's
legacy profile selection. The caller remains responsible for configuring
any runner instance it supplies.

## One store, one lifecycle owner

`PromptJobManager` holds the configured `PromptStore` and uses it for
all job operations. HTTP job operations enter through the queue.
The agent initiates claims through the queue and processes the
claimed job. Hive Queue carries `CheckForWork` wake-ups, not job
payloads.

`PromptQueue` decides when to start and close the store by calling the
manager. Use one async lifecycle contract for memory, SQLite, and custom
stores. Each store implements its backend-specific setup and recovery.
The queue does not branch on backend type or hold a store reference.

An explicitly supplied store can be used across sequential server
lifespans, with only one queue owning it at a time. Reopening the same
`MockStore` retains its history in process. A new instance is empty.

1. **Startup.** The server validates its settings and token. The queue
   starts the store through the manager, checks pending handler bindings,
   and starts dispatch. A durable store recovers abandoned attempts as
   interrupted without retrying them. HTTP becomes ready only after
   startup succeeds. If validation or queue startup fails after the
   store opens, close it and leave pending jobs unclaimed.
2. **Running.** The store remains available to the manager.
   A successful submit or retry is still committed before the queue is
   signaled. No HTTP mutation executes an agent inline.
3. **Shutdown.** Stop admitting HTTP mutations and new claims. Let the
   queue drain or interrupt active attempts under the existing grace
   policy. Keep the store open through output and terminal writes, then
   close it through the manager.

## Queue layout and live output

Use the following component layout under `src/prompt_server/queue/`.
Keep supporting types next to the interface they describe rather than
adding standalone `contracts.py` modules.

| File | Responsibility |
| --- | --- |
| `prompt_queue.py` | Define `PromptQueue`. Own Agent Proc startup and shutdown, the handler registry, claim guards, and attempt bookkeeping through the terminal write. |
| `prompt_queue_options.py` | Define the `PromptQueueOptions` dataclass and its queue-owned settings. |
| `prompt_output.py` | Define `PromptOutputEvent` and `OutputSink` alongside `PromptOutput`, the private, bounded handoff for one attempt's streamed runner response. |
| `runner/prompt_runner.py` | Define `PromptRunner`, the adapter over Agent Proc's existing Claude and Codex CLI runners, alongside the shared `Runner` interface. Do not implement separate live provider runners. |
| `runner/mock_runner.py` | Define `MockRunner`, the local profile that implements the same runner interface without using a model provider. |
| `agents/__init__.py` | Define the `Agent` handler signature without a Prompt Server context wrapper. |
| `agents/prompt_agent.py` | Define the `CheckForWork` wake-up and `PromptAgent`, the class that receives it and processes claimed built-in prompts. |

A `PromptOutputEvent` is one chunk of a runner's streamed response. It
contains a `stdout` or `stderr` stream label and the chunk text.
`OutputSink` is the synchronous callback that accepts it. Both the live
and mock runners import these types from `prompt_output.py`. The output
module does not import either runner, and the mock does not import the
live adapter. Replace the public `OutputEvent` name with
`PromptOutputEvent` and keep the public `OutputSink` name.

`PromptQueue` owns each `PromptOutput` instance and controls when it
closes. For each claimed attempt, the queue creates a synchronous
`on_prompt_output(event: PromptOutputEvent)` callback that hands raw
chunks to that attempt's buffer. It passes the callback to the handler
as `emit`, and the handler can forward it to the runner without
accessing the buffer. This is an attempt-local callback, not a
job-ID subscription or a new handler argument. The queue's one output
drain gets the async `read_next()` callback, not the buffer instance,
its internal queue, or its lifecycle methods. No reader class or
subclass is needed.

`read_next()` removes the next chunk in FIFO order and waits when the
buffer is open and empty. Closing the buffer wakes a waiting reader.
Chunks already accepted remain readable, and `read_next()` returns
`None` only once the buffer is closed and empty. There is one reader per
attempt. Reading is not a broadcast mechanism for agents or SSE.

The buffer carries what the runner emits while it is running. It is not
a Hive Queue message stream and does not assemble the final answer or
publish SSE. Buffer overflow fails the attempt rather than silently
dropping output and reporting success.

Define the `PromptQueueOptions` dataclass in its own module,
`prompt_queue_options.py`, next to `prompt_queue.py`. Pass it as
`options` to `PromptQueue` rather than adding individual constructor
parameters for queue limits.

| Field | Default | Meaning |
| --- | ---: | --- |
| `runner_output_capacity` | 64 | Maximum number of buffered chunks per active attempt. This does not limit bytes or SSE subscriber buffers. |
| `max_concurrent_jobs` | 1 | Maximum number of active job attempts. |
| `max_prompt_bytes` | 65,536 | Maximum UTF-8 byte size of a prompt admitted to the queue. The HTTP request body has a separate limit. |

These limits must be positive integers. `PromptServer` translates its
existing `output_buffer_capacity` argument and its
`max_concurrent_jobs` and `max_prompt_bytes` settings into these
options without changing their public names.

`PromptQueue` saves stdout as the job's response preview. Stderr goes
to the console and does not become part of the preview. `PromptServer`
registers the console writer as an optional queue output listener.
It observes stderr and receives stdout after it is saved. The queue
constructor requires neither a console callback nor a console setting.
This changes how the listener is attached, not how it is scheduled.
The handler's returned string supplies the final response, whether
or not the handler emitted any chunks. The queue settles output and
terminal persistence before releasing the slot.

Remove `ObservedPromptStore`. `PromptJobManager` owns the subscriber
registry and coordinates the initial snapshot and subscription with
writes. `PromptStore` handles persistence and guarded transitions
without tracking subscribers or publishing events. The manager publishes
an event only after the corresponding write succeeds, whether it saves
runner output or changes job status through operations such as
cancellation. Failed or rejected writes do not produce events.

SSE subscribes to that feed by job ID, not to
`PromptJobRecord` itself or to `on_prompt_output`. The record stays passive.
SSE never reads the raw buffer, and the queue does not build SSE
frames, manage job subscriptions, or depend on the HTTP streaming
adapter. Keep the snapshot and subscription boundary intact so a
racing change is reflected either in the initial snapshot or in the
stream that follows. A slow or disconnected subscriber must not delay
runner output handling. Do not add a second public channel for raw,
unsaved output or change the HTTP, SSE, or SQLite schema contracts.

### PromptQueue code organization and job errors

Start with `prompt_queue.py`. Keep the main `PromptQueue` class above
its private supporting classes. Within each class, use this order and
omit empty sections:

1. Class fields
2. Instance fields
3. Constructor
4. Properties
5. Public instance methods
6. Private instance methods
7. Class methods
8. Static methods

Comment imports by what they do in this file. Related imports may share
a comment that covers their roles. In particular, distinguish the
Agent Proc context used by the worker from the runner interface
that a job handler actually uses. Give each class and method a
short description of its responsibility.

Put instance fields declared in the class body, including dataclass
fields, in an `Instance Fields` section separate from shared class
fields. Document those fields at their declarations. Fields assigned
only in the constructor stay documented there. Use short comments that
explain what each field is for, including units, ownership, or what a
flag or event means when relevant.
Related fields may share a comment if it explains each field's role.
Describe how the class uses the field rather than repeating its name
or type. Keep each comment directly above its assignment or group, with
a blank line after the constructor docstring and between documented groups.

Apply these conventions to `prompt_output.py` in Milestone 4.4 as
well. Document the imports, the fields on `PromptOutputEvent`, and
the per-instance buffer and signals on `PromptOutput`. Order and label
the class sections consistently with `PromptQueue`. Preserve the
existing FIFO, overflow, and close behavior.

`PromptQueue` keeps a private class logger shared by all instances.
Keep the existing logger name and diagnostic behavior. Logging is for
operator diagnostics, not for constructing a job's saved error.

### PromptJobError codes

`PromptJobError` is the single type for saved attempt failures and rejected
job operations. Store the integer in its `code` field and keep a
client-safe `message`. Define a `PromptJobError.CODE` class dictionary
that maps stable labels to positive integers, following the pattern of
`PromptJobRecord.STATUS`. Error identifiers are independent of job statuses
and HTTP status codes.

| Error label | Integer code | Current use |
| --- | ---: | --- |
| `PROMPT_INTERRUPTED` | 1 | Saved attempt failure |
| `RUNNER_FAILED` | 2 | Saved attempt failure, including output overflow |
| `STORE_FAILED` | 3 | Saved attempt failure when runner output could not be written |
| `AGENT_NOT_REGISTERED` | 4 | Saved attempt failure or raised operation rejection (HTTP 409) |
| `INVALID_PROMPT` | 5 | Raised operation rejection (HTTP 400) |
| `PROMPT_NOT_FOUND` | 6 | Raised operation rejection (HTTP 404) |
| `CANCEL_NOT_ALLOWED` | 7 | Raised operation rejection (HTTP 409) |
| `RETRY_NOT_ALLOWED` | 8 | Raised operation rejection (HTTP 409) |

Replace the separate `PromptJobOperationError` type. Whether an error is
saved or raised depends on the call site, not its code. Saving a failed
attempt records the error and moves the job to `ERROR`. Raising an error
to reject a request does not change the job. The HTTP route maps raised
error labels to response statuses.

Use the existing string labels in persistence, HTTP, and SSE. Resolve
saved labels to integer codes when reading saved errors, with no SQLite
schema or wire-format change.

Define named static
factories on `PromptJobError` for `interrupted()`, `runner_failed()`,
`output_overflow()`, `output_store_failed()`, and
`agent_not_registered()`. A factory returns a `PromptJobError` rather than
raising an exception. If a factory needs runtime details, pass them as
arguments. The code that detects a failure chooses the factory. Both
live interruption in `PromptQueue` and SQLite startup recovery use
`PromptJobError.interrupted()`.

Preserve the existing saved codes and messages, including
`RUNNER_FAILED` for output overflow. Keep private diagnostics out of
saved errors and client responses. Do not add `PromptQueueError` unless
a separate queue-level exception needs to be caught by a caller.

## HTTP acceptance and execution

- A submit or retry returns `202` after its store operation succeeds.
  Request a wake-up after the commit without waiting for a claim, a runner
  slot, or a runner result. The response contains the saved job snapshot.
  Preserve existing error behavior for a failed store write. An HTTP
  disconnect after a committed change must not suppress the wake-up.
  `PromptQueue.check_for_jobs()` sends this request without waiting for
  the worker. A pending check may be coalesced, but an in-flight check
  cannot suppress a new request after a committed submission.
- Each queue-facing `prompt_agent` invocation attempts one atomic `claim_next()` when
  execution is allowed. The store chooses the oldest pending row or record
  by enqueue sequence and marks it `PROCESSING` in the same operation.
  FIFO order comes from the store, not from HTTP response timing or the
  order of wake-up messages.
- If the store has no pending job, release the slot without sending
  another wake-up. Wait for the next successful submit or explicit
  retry to wake the worker. If a job was claimed, arrange another check
  after its runner, output, and terminal write have settled so the
  backlog continues to drain. Wake-ups can be coalesced and should not
  grow with the number of pending jobs. A committed write racing an
  empty check or slot release must still be seen. Do not poll while idle.
- Use Hive Queue's wake-on-send mode with one execution slot by default.
  This gives serial execution and lets a new signal wake an idle queue.
  Preserve the existing concurrency setting as an opt-in. With more than
  one slot, claims remain FIFO and attempts can finish out of order.
- An ordinary runner failure records `ERROR` for that attempt without
  halting the queue. Scope output and terminal writes to the attempt
  sequence. If a terminal write fails, prevent new runner starts and
  retry only that write. Never rerun the agent to reconstruct an outcome.
- A manual retry retains the job ID and original agent, clears the old
  attempt as in RC.1, and assigns a fresh enqueue sequence at the tail.
  Never retry an `ERROR` job automatically.

## Cancel, halt, and recovery

`DELETE /prompt/{id}` still cancels one `PENDING` job. The queue calls
the job's cancel operation. This does not remove a message from Hive
Queue or interrupt an active runner. The store decides whether
cancellation or the claim wins.

A queue-wide halt is a separate external lifecycle action. Close admission
and prevent new claims before halting Hive Queue. Hive Queue stops dispatch
but does not cancel or await active workers. Prompt Server still owns the
configured grace period, interruption and reaping, and final writes. This
draft does not add a public halt endpoint or change job cancellation.

`PromptQueue` starts the store through the manager and validates agents for
saved pending jobs before starting the queue worker. SQLite startup recovers
interrupted attempts as `ERROR` with `PROMPT_INTERRUPTED`. If a pending job's agent is
missing, fail startup and leave that job pending. Activate Agent Proc
with an initial `CheckForWork` wake-up after recovery, before accepting new work.
Do not run an agent inline or copy pending jobs into Hive Queue.

If the process exits after saving a pending job but before it can signal
work, SQLite retains the job and the startup signal makes it discoverable
again in FIFO order. The in-memory store remains non-durable. Repeated
wake-ups must not cause duplicate claims or automatically restart a
previously interrupted attempt.

## Acceptance

1. Block a runner with the default single slot. Submit, read, cancel, and
   retry other jobs without waiting for that runner. Observe one execution
   at a time, with FIFO claims and retries at the tail. Also verify FIFO
   claims with overlapping execution when explicitly configured.
2. Exercise an idle queue and a submit racing an empty store check or slot
   release. Prove the job is picked up without polling. Exercise duplicate
   wake-ups and a claim-versus-cancel race. No attempt runs twice and a
   winning cancellation prevents a runner start.
3. Stop the process between a SQLite commit and its wake-up signal. On
   restart, find and run pending jobs in store order without copying them
   into Hive Queue. Verify interrupted processing jobs remain `ERROR`
   until explicitly retried.
4. Exercise external halt, grace-period expiry, and terminal-write failure.
   Verify no new claims after halt, active runners are reaped, and only a
   failed terminal write is retried.
5. Run the shared store, output, and SSE tests with memory and SQLite.
   Smoke-test a downstream app using the direct handler binding and
   existing route API. Verify registration and startup don't invoke
   handlers. Verify that handlers get the stored prompt and the shared
   runner, and that each attempt receives its own `emit` callback.
6. Verify that live stdout is committed before its SSE event, that
   overflow fails the attempt, and that a handler can return a final
   response without emitting any chunks. Confirm the worker retains the
   slot until output and the terminal write settle.
7. Start the server with the `mock` profile and no provider credentials.
   Submit to `POST /prompt` and verify predictable saved output, SSE
   events, and a deterministic final result. Confirm Claude Sonnet remains
   the default when no runner profile is selected.
8. Verify `prompt_output.py` owns `PromptOutputEvent` and `OutputSink` and
   that both public exports refer to those same types. Verify the read
   callback waits on an open, empty buffer, drains accepted chunks in
   order, and ends after close, including when a reader is already
   waiting. Keep the existing live and mock output behavior, including
   persistence before SSE, console diagnostics, and overflow handling.
9. Verify the `PromptJobError` factories return the existing codes and messages,
   and that live interruption and SQLite recovery still record the same
   error. Reuse the existing failure and SSE tests. Review the class order,
   import comments, and logger placement in `prompt_queue.py`.
10. Verify store startup finishes before requests or claims, and shutdown
    keeps the store open through the final write. Exercise a custom store
    and runner through the real prompt route and verify legacy launcher
    behavior remains intact.
11. Verify wake-ups use `CheckForWork` without carrying a job.
    Follow one job ID from submission through claim, streamed
    preview, and final response. Verify `on_prompt_output` is bound to
    one attempt and passed as `emit`, and that a stale attempt cannot
    write to a retried job. Exercise cancellation and a write racing
    SSE subscription to verify the job-ID feed covers committed changes
    even when there is no runner output.
12. Verify `PromptAgent` is bound to the actual configured runner
    through Agent Proc's agent registration. Verify `CheckForWork` causes the
    agent to claim a job and run its stored prompt through the context
    runner. Verify custom handlers retain the existing signature and
    run in the same slot.
    If a terminal write fails, verify the same response or error is
    saved on retry without running the handler again.
13. Verify routes, the queue, and SSE use job-facing operations without
    holding a store reference. Verify both stores return normalized
    `PromptJobRecord` data and a single page type, preserving label-based filters
    and pagination boundaries.
    Verify attempt writes use the snapshot's ID and
    sequence, and neither a stale snapshot nor a competing cancellation
    can bypass the store's transition guards. Verify built-in and
    custom routes retain the `JobsDependency` contract, and that
    committed submit or retry writes wake the worker even if the
    HTTP caller disconnects.

No multi-process scheduling, new persistence backend, or Hive Queue API
changes are in scope for this candidate.

## Future Considerations

- **JSON configuration for instances.** Consider a data-only format
  for constructing configured store and runner instances. Agent handlers
  would still be defined and registered in Python. JSON-based
  construction is not part of this candidate's milestones.
