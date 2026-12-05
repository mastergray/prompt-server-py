# Prompt Server for Python roadmap

The [spec](spec.md) defines the server contract. This roadmap sets the implementation order and the checks that show each milestone is ready. Release versions are separate from milestone numbers.

| Milestone | Build | Ready when |
| --- | --- | --- |
| **1. In-memory queue** | FastAPI, JSON startup configuration, bearer authentication, an in-memory `PromptStore`, one job at a time, and raw console output. | A fake runner proves that submitted jobs start in FIFO order and that stdout is recorded before it reaches the console. Clients can read the current state, cancel pending work, retry a failed job under its original ID, and list jobs with metadata filters and cursor pagination. A restart starts with an empty store. |
| **2. SQLite and Docker staging** | Add a selectable SQLite store. Keep memory as the default. Run staging in Docker Compose with a fake runner and a named volume for the database directory. | Both stores pass the same lifecycle and pagination contract tests. Replacing the server container with the volume intact preserves completed results and pending work. Interrupted jobs become `ERROR` with saved output intact and are never retried automatically. Check graceful stop and abrupt termination separately. |
| **3. SSE** | Add live job updates over HTTP. Begin with raw output and lifecycle events. | A client receives the current snapshot and subsequent events in order. Output updates reach the store before publication. Reconnecting recovers current state without event replay, and a slow or disconnected client cannot stall the runner. |
| **4. Configurable concurrency** | Allow multiple in-flight jobs within a configured cap. Keep FIFO claim order. | Gated jobs prove the cap is enforced and jobs can finish out of order without mixing output, state, or SSE events. Timeout, retry, cancellation, and shutdown behavior stay isolated by job and attempt. |
| **5. Second-runner qualification** | Run the same server acceptance scenarios with Codex after qualifying Claude Sonnet through serial execution, SSE, and concurrency. | Both runners satisfy the same server-visible behavior for output, final results, event delivery, deadlines, and cleanup. Tests do not depend on identical model prose. |

## Test strategy

- Write the `PromptStore` contract tests first. They cover job identity, claim versus cancel, same-ID retry ordering, and filtering and pagination. Reuse them for SQLite rather than copying the expected behavior into a second suite.
- Keep the default test suite offline. A fake runner drives HTTP and lifecycle tests, and Docker staging needs no provider credentials. Run live Claude Sonnet and Codex checks only when explicitly enabled.
- Review each milestone independently. A feature can pass its own tests without being promoted into an earlier milestone.

## Deferred

PostgreSQL is a possible additional store, not a prerequisite for SQLite, SSE, or concurrency. Provider-specific structured events, prompt and response text search, long polling, submission idempotency keys, and multiple server processes sharing one store have no scheduled milestone.
