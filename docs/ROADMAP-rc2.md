# Prompt Server for Python — RC.2 roadmap

**Status** — Planned for `v0.1.0-rc.2`. The [RC.2 spec](spec-rc2.md)
defines the target behavior. The [original roadmap](ROADMAP.md) records
the milestones behind RC.1.

The goal is to replace Prompt Server's custom scheduling loop with one
Agent Proc execution actor. `PromptStore` remains the only job backlog.
HTTP persists job changes directly, and Hive Queue carries work-available
signals rather than a second copy of pending jobs. Neither Hive Queue nor
Agent Proc needs an upstream change.

## 1. Lock down the contract

**Status** — Complete. The acceptance tests were committed in `6ce2541`
before runtime changes.

Commit the acceptance tests before changing runtime code. Keep the shared
store contract for memory and SQLite. Use a gated fake runner to verify
FIFO claims, idle wake-up, a submit racing an empty check or slot release,
cancellation of a pending job while a runner is busy, and same-ID manual
retry at the tail. Cover duplicate wake-ups and verify that HTTP acceptance
does not wait for execution.

## 2. Replace the dispatcher

**Status** — Implemented and verified with the local regression suite.

Wire the existing HTTP routes to persist changes and signal work. Register
an Agent Proc execution actor that receives the signal, calls
`PromptStore.claim_next()`, and runs the assigned agent. Use one execution
slot by default and preserve the existing opt-in concurrency setting.

This milestone passes when the old scheduling loop is gone, idle wake-ups
and FIFO claims work, and the actor holds its slot through output delivery,
runner cleanup, and the terminal write. An ordinary runner failure affects
only that job. Keep public route, agent registration, and SSE behavior
unchanged.

## 3. Verify recovery and shutdown

**Status** — Not started.

Run the SQLite and Docker acceptance scenarios, including an abrupt stop
after a job is saved but before its wake-up. Pending jobs must still run in
store order after startup, without copying them into Hive Queue.
Interrupted attempts become `ERROR` and require manual retry.

Verify external halt, graceful drain, and interruption when the grace
period expires. No new attempts start after halt. Active runners are
reaped, and a terminal-write failure blocks new starts without causing the
runner to execute again.

## 4. Qualify and release

**Status** — Not started.

Run the full regression suite and the opt-in Claude and Codex smoke tests.
Verify the RAG DB integration still works through the existing custom-agent
and route APIs. Update the README and release notes with the verified
behavior, then tag the accepted commit `v0.1.0-rc.2` and push.

## Future Considerations

- Multiple server processes sharing one durable store.
- Additional persistence backends.
- Buffered HTTP control commands, only if a concrete use case needs them.
