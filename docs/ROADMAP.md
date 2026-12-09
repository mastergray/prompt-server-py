# Prompt Server for Python roadmap

For the next release candidate, see the [RC.2 roadmap](ROADMAP-rc2.md)
and [spec draft](spec-rc2.md). The proposed Agent Proc execution actor
pulls from `PromptStore`, and HTTP updates the store directly. These
documents do not change the shipped RC.1 contract.

For the proposed follow-on, see the [direct composition roadmap](ROADMAP-rc3.md)
and [spec draft](spec-rc3.md). That work is separate from RC.2.

The [spec](spec.md) defines the server contract. This roadmap sets the implementation order and the checks that show each milestone is ready. Release versions are separate from milestone numbers.

| Milestone | Build | Ready when |
| --- | --- | --- |
| **1A. In-memory queue** | FastAPI, JSON startup configuration, bearer authentication, an in-memory `PromptStore`, one job at a time, and raw console output. | A fake runner proves that submitted jobs start in FIFO order and that stdout is recorded before it reaches the console. Clients can read the full job record, cancel pending work, retry a failed job under its original ID, and list job metadata with filters and cursor pagination. A restart starts with an empty store. |
| **1B. Local Sonnet qualification** | Run the Milestone 1 server locally with the Claude Sonnet adapter. | An opt-in smoke test verifies raw stdout, storage of the final result, and runner cleanup. |
| **2. SQLite and Docker staging** | Add a selectable SQLite store. Keep memory as the default. Run staging in Docker Compose with a fake runner and a named volume for the database directory. | Both stores pass the same lifecycle and pagination contract tests. Replacing the server container with the volume intact preserves completed results and pending work. Interrupted jobs become `ERROR` with saved output intact and are never retried automatically. Check graceful stop and abrupt termination separately. Startup fails if a pending job names an unregistered agent, but completed records remain readable after their agents are removed. |
| **3A. SSE** | Add live job updates over HTTP. Begin with raw output and lifecycle events. | With a fake runner, a client receives the current snapshot and subsequent events in order. Output updates reach the store before publication. Reconnecting recovers current state without event replay, and a slow or disconnected client cannot stall the runner. |
| **3B. Live Sonnet SSE qualification** | Exercise the SSE endpoint with Claude Sonnet. | A local SSE client receives raw output from a live run and observes its terminal state. |
| **4A. Configurable concurrency** | Allow multiple in-flight jobs within a configured cap. Keep FIFO claim order. | Gated fake jobs prove the cap is enforced and jobs can finish out of order without mixing output, state, or SSE events. Timeout, retry, cancellation, and shutdown behavior stay isolated by job and attempt. |
| **4B. Live Sonnet concurrency qualification** | Run overlapping Claude Sonnet jobs on the local server. | Job output, final results, and SSE events stay isolated across overlapping live runs. |
| **5. Second-runner qualification** | Select Codex through startup configuration and run the same acceptance scenarios after qualifying Claude Sonnet. | Both runners satisfy the same server-visible behavior for output, final results, event delivery, deadlines, and cleanup. Tests do not depend on identical model prose. |

Milestone 1B passed on December 5, 2026 with Agent Proc 1.0.0 and Claude Code 2.1.336 using the `sonnet` alias. The server saved the live response and displayed raw stdout. The Claude process was reaped both after a successful run and after shutdown interrupted a separate active run. No runtime code changed for qualification.

Milestone 2 passed on December 5, 2026. The same store contract passed against memory and SQLite. Both Compose cases replaced the server container without replacing its volume. The graceful case saved the interrupted job before shutdown, and the abrupt case recovered it at startup. Both preserved completed results and pending FIFO order.

Milestone 3A passed offline on December 5, 2026. The SSE suite covers snapshot races, committed stdout, terminal closure, reconnects, and slow clients. An open stream also passed a local CLI shutdown check with a fake runner.

Milestone 3B passed on December 5, 2026 with Agent Proc 1.0.0 and Claude Code 2.1.336 using the `sonnet` alias. A client connected over loopback before the live runner started, received raw stdout followed by `DONE`, and verified that the stream closed and its output matched the final saved result. No runtime code changed for qualification.

Milestone 4A passed offline on December 5, 2026. Gated jobs verified bounded concurrency and FIFO claims with both memory and SQLite, out-of-order completion, and isolation of job output, SSE events, and shutdown outcomes. Both Docker restart tests still pass.

Milestone 4B passed on December 5, 2026 with Agent Proc 1.0.0 and Claude Code 2.1.336 using the `sonnet` alias. Two Claude processes were live at the same time. Separate HTTP streams delivered each job's own stdout and terminal SSE event, the saved responses matched their respective streams, and both processes were reaped. No runtime code changed for qualification.

Milestone 5 passed on December 5, 2026 with Agent Proc 1.0.0, Codex CLI 0.174.0 using its configured model, and Claude Code 2.1.336 using `sonnet`. Both providers passed the same five checks for raw stdout and saved results, shutdown cleanup, deadline cleanup, SSE delivery, and overlapping jobs. Offline and Docker restart tests also passed.

## Test strategy

- Write the `PromptStore` contract tests first. They cover job identity, claim versus cancel, same-ID retry ordering, and filtering and pagination. Reuse them for SQLite rather than copying the expected behavior into a second suite.
- Keep the default test suite offline. A fake runner drives HTTP and lifecycle tests, and Docker staging needs no provider credentials. Run live Claude Sonnet and Codex checks only when explicitly enabled.
- Use A for offline acceptance and B for live qualification when a milestone has both. Track them separately so offline acceptance can pass while live qualification is pending. Milestone 2 is offline only. Milestone 5 has no A/B split and reuses the same live acceptance scenarios for both providers.
- Review each milestone independently. A feature can pass its own tests without being promoted into an earlier milestone.

## Future Considerations

These items have been discussed but are not committed to a milestone.

- **Queue capacity.** Consider a cap on pending jobs if long backlogs become a problem. Pending job count measures queued work, not the number or size of records retained by the store.
- **Job history retention.** Consider age, count, or byte limits for retained terminal records if the service needs to run for long periods. Per-run output capture limits do not bound the combined size of saved prompts and responses. Milestone 1 adds neither a queue cap nor a history retention policy.
- **Additional storage and execution models.** PostgreSQL is a possible additional store, not a prerequisite for SQLite, SSE, or concurrency. Multiple server processes sharing one store are also unscheduled.
- **Other API features.** Provider-specific structured events, prompt and response text search, long polling, and submission idempotency keys remain unscheduled.
