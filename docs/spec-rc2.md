# Prompt Server for Python — next release candidate

**Status** — Draft for `v0.1.0-rc.2`. This is an architecture delta to the
[RC.1 spec](spec.md), not a description of behavior already shipped. Keep
the RC.1 public HTTP, configuration, and SSE contracts
unless this draft explicitly changes them.

## Agreed topology

Use one Agent Proc instance over Hive Queue, with a registered execution
agent that pulls jobs from `PromptStore`. In this spec, an **actor** is a
registered Agent Proc agent invoked by a queued message. HTTP routes,
bootstrap, and the event publisher are adapters, not actors.

| Component | Responsibility |
| --- | --- |
| HTTP routes and job service | Authenticate and validate requests, including the assigned agent where applicable. The job service uses `PromptStore` directly to submit, read, cancel, or retry. After a successful submit or retry, it signals that work is available. |
| `PromptStore` | Own the authoritative pending backlog, FIFO claim order, job history, and atomic attempt transitions. Keep `claim_next()` for both memory and SQLite. |
| `PromptQueue` | Own the handler registry and the Agent Proc worker. Dispatch `CheckForJobs` to that worker. The worker claims the oldest pending job and dispatches its prompt to the registered handler in the same slot. Record output and the terminal outcome before releasing the slot. |
| Event publisher | Publish committed state and output through the existing SSE adapter. Slow subscribers do not occupy runner slots. |

Hive Queue schedules worker invocations, not stored jobs. The
`CheckForJobs` message carries no prompt, job ID, or second copy of the
pending backlog. The store is the only source of truth for what remains
runnable. The job service uses the queue's registry lookup to validate a
job's recipient without maintaining a separate list of agent names.
There is no control queue and no separate HTTP control actor. Do not
change or fork Hive Queue or Agent Proc.

## Python agent binding

`PromptServer.agent(name, handler)` binds an async handler directly. Its
signature is `async def handler(prompt: str, context: AgentContext) -> str`.
This replaces the RC.1 startup factory contract. The server snapshots the
registry when building the app and does not call a handler until its job
is claimed.

`PromptQueue` creates a context for each attempt with the shared runner
and that attempt's output callback. `PromptRunner` adapts the configured
Agent Proc Claude or Codex runner to the common output interface. A
handler can use, reuse, or ignore that runner. The built-in `prompt`
handler passes the stored text through and forwards output to
`context.emit`. Registering a handler does not add an Agent Proc actor.

## HTTP acceptance and execution

- A submit or retry returns `202` after its store operation succeeds.
  Request a wake-up after the commit without waiting for a claim, a runner
  slot, or a runner result. The response contains the saved job snapshot.
  Preserve existing error behavior for a failed store write. An HTTP
  disconnect after a committed change must not suppress the wake-up.
- Each execution actor invocation attempts one atomic `claim_next()` when
  execution is allowed. The store chooses the oldest pending row or record
  by enqueue sequence and marks it `PROCESSING` in the same operation.
  FIFO order comes from the store, not from HTTP response timing or the
  order of wake-up messages.
- If the store has no pending job, complete the invocation and leave the
  actor idle. Release its slot after the claimed job's runner, output,
  and terminal write have settled, and arrange another check so the
  backlog continues to drain. Wake-ups can be coalesced and should not
  grow with the number of pending jobs. A committed write racing an
  empty check or slot release must still be seen. Idle operation does
  not require database polling.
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

`DELETE /prompt/{id}` still cancels one `PENDING` job. It changes the store
directly and does not remove a message from Hive Queue or interrupt an
active runner. The store decides whether cancellation or the claim wins.

A queue-wide halt is a separate external lifecycle action. Close admission
and prevent new claims before halting Hive Queue. Hive Queue stops dispatch
but does not cancel or await active workers. Prompt Server still owns the
configured grace period, interruption and reaping, and final writes. This
draft does not add a public halt endpoint or change job cancellation.

Bootstrap opens the store, recovers interrupted SQLite attempts as
`ERROR` with `PROMPT_INTERRUPTED`, validates the agents for saved pending
jobs, and registers the execution actor. If a pending job's agent is
missing, fail startup and leave that job pending. Activate Agent Proc and
signal work availability after recovery, before accepting new work.
Do not run an agent inline or copy pending jobs into Hive Queue.

If the process exits after saving a pending job but before it can signal
work, SQLite retains the job and the startup signal makes it discoverable
again in FIFO order. The in-memory store remains non-durable. Repeated
wake-ups must not cause duplicate claims or automatically restart a
previously interrupted attempt.

## Acceptance before replacing the dispatcher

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
   handlers and that each attempt has its own output context.

No multi-process scheduling, new persistence backend, or Hive Queue API
changes are in scope for this candidate.
