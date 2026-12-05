# Prompt Server for Python

**Status:** Milestones 1A through 5 verified. The default suite remains offline.

Prompt Server accepts text prompts over HTTP, queues them, and runs them through one configured LLM runner. The first milestone stores jobs in memory and sends live runner output to the server console. Clients can fetch the current response over HTTP. SQLite durability and Server-Sent Events (SSE) are separate later milestones.

See the [roadmap](ROADMAP.md) for the milestone order and acceptance checks.

## First milestone

Milestone 1A implements and tests the in-memory server locally with a fake runner. Milestone 1B qualifies the Claude Sonnet adapter on that same local server with an opt-in live smoke test covering raw stdout, final-result storage, and runner cleanup. Passing 1A does not require provider credentials or a completed 1B check.

- Target Python 3.11 or newer on Linux. One server process owns one prompt store, one agent registry, and one configured runner. It processes one job at a time across all registered agents.
- Use FastAPI for HTTP. The application lifespan initializes the store, runs recovery if the store supports it, starts the dispatcher, and handles graceful shutdown. Job execution is not tied to any individual request.
- Use `agent-proc-py` v1.0.0 for the runner and its stream events. Pin the dependency to the release commit `e7b479f756721e0d446a4d5e3ab05388b66d4b4a`. Use a fake runner in the default test suite. Qualify Claude Sonnet as the first live runner, with live checks run only when opted in.
- The built-in prompt agent runs the submitted text directly with `LLMRunner.run()`. No prompt templating, per-request model choice, or multi-agent workflow is required. A server-side runner factory supplies the adapter and options.
- Use an in-memory `PromptStore` by default. Job IDs, states, and results exist only for the life of that process. HTTP acceptance does not promise survival across restart until a durable store is selected.
- SQLite, Docker staging, SSE, configurable concurrency, long polling, submission idempotency keys, provider-specific structured events, distributed execution, billing, accounts, scheduled work, multiple web workers, and HTTP cancellation of a running job are out of scope for this milestone.

## Server composition and extension points

`PromptServer` exposes fluent registration. Register agents directly on the server by stable name. Bind ordinary typed FastAPI handlers with uppercase HTTP methods such as `GET`, `POST`, and `DELETE`. Registration methods return the server for chaining. HTTP methods accept FastAPI route options such as `status_code`.

```python
(
    PromptServer(settings)
    .agent("prompt", build_prompt_agent)
    .POST("/prompt", submit_prompt, status_code=202)
    .GET("/prompt/{id}", get_prompt)
    .DELETE("/prompt/{id}", cancel_prompt)
    .launch()
)
```

`build()` returns the configured FastAPI app without binding a port. `launch()` builds and serves it until shutdown. The CLI uses `launch()`. Offline tests can build the same app in process and exercise its lifespan.

An agent factory has the signature `Callable[[AgentContext], Agent]`. The server calls it once during startup. `AgentContext` gives the factory access to the configured runner. Each job attempt calls the registered agent through this interface:

```python
class Agent(Protocol):
    async def run(self, prompt: str, *, emit: OutputSink) -> str: ...
```

`OutputSink` is a synchronous callback for decoded stdout or stderr chunks. The agent forwards output from its event loop through it and returns the authoritative final response. The server owns the output handoff, persistence, console writes, and job cancellation during shutdown. The first implementation accepts text as agent input. It does not add structured job payloads or a RAG service.

Route handlers use normal FastAPI request models, path parameters, and dependency injection. A typed `JobsDependency` gives a handler access to the shared job service. For example:

```python
async def submit_prompt(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
    job = await jobs.submit(agent="prompt", prompt=body.prompt)
    return JobResponse(success=True, result=serialize_job(job))
```

Any bound route can select a registered agent by name. The job service rejects an unknown agent before creating a job. Reject duplicate agent names and duplicate route method/path registrations before serving. Server-bound routes share the server's bearer authentication and error envelope. The HTTP client does not select an agent on `POST /prompt`. The dispatcher, not the request handler, invokes the selected agent. Routes that do not enqueue work need not select an agent.

## PromptStore and job lifecycle

`PromptStore` is the job storage interface shared by HTTP and the dispatcher. In-memory and durable backends implement the same interface. It owns job creation and lookup, pagination, FIFO claiming, response appends, finish, pending cancellation, and failed-job retry. Express changes as job operations such as `claim_next()` and `retry_failed()`, not arbitrary column updates. Each backend owns the atomicity of these operations. The dispatcher must not compose a claim or retry out of separate reads and writes. The in-memory implementation serializes transitions with a lock and uses no database.

Store the prompt ID, exact submitted text, status, current response, public error if any, UTC creation/start/finish timestamps, internal agent name, and internal enqueue sequence. New jobs start with an empty response. A retry preserves the ID, agent name, prompt, and creation time but gets a new enqueue sequence. Store updates complete before they become observable through HTTP or console output. For SQLite, that means the update must be committed.

| Status | Meaning |
| --- | --- |
| `PENDING` | Received and saved, but not yet started. A retried job becomes pending again. |
| `PROCESSING` | Claimed by the server. The runner is starting or running, or the server is recording its final outcome. |
| `DONE` | Runner succeeded and its final result has been stored. |
| `ERROR` | This attempt failed or was interrupted. Keep any saved response until the caller retries. |
| `CANCELLED` | Cancelled while pending. The runner will not start this job. |

1. **Submit.** Accept a nonblank string within the UTF-8 byte limit. Reject embedded NUL and invalid Unicode before enqueueing. Preserve the exact input without trimming it. Respond only after the store creates the pending record.
2. **Claim.** When the slot is free, atomically claim the oldest pending job by enqueue sequence and change it from `PENDING` to `PROCESSING`. Finish the store operation before invoking the runner. A claim and cancellation may contend, but only one may win.
3. **Run.** Keep the only slot until the runner has exited and queued output and terminal writes have settled. Jobs start FIFO, one at a time. An ordinary runner failure ends that job, not the dispatcher.
4. **Finish.** Store `DONE` with the final runner result, or `ERROR` with a stable public error code. Report the terminal outcome after the store update succeeds. The final result replaces the response preview. Do not append it a second time. Scope output and finish writes to the claimed enqueue sequence so a stale callback cannot change a later retry.
5. **Retry.** Allow retry only from `ERROR`. Atomically change the same job to `PENDING`, clear its response, error, and start/finish timestamps, and assign a new enqueue sequence at the back of the queue. The failed attempt is not stored separately. A missing ID returns `PROMPT_NOT_FOUND` and any other state returns `RETRY_NOT_ALLOWED`. Two simultaneous retry requests must not enqueue the job twice.
6. **Cancel.** Allow cancellation only from `PENDING`, including after a retry. A missing ID returns `PROMPT_NOT_FOUND`. A processing or terminal job returns `CANCEL_NOT_ALLOWED` without changing it. An error job has no queued work to cancel unless it is retried.

`PromptStore` records the assigned agent name without interpreting it. `PromptServer` validates that name against its startup registry. A new submission must name a registered agent. If a failed job's agent is no longer registered, reject manual retry with `AGENT_NOT_REGISTERED` and HTTP `409` without changing the job or clearing saved output. Terminal records stay readable without their agents. Never substitute a different agent.

A storage failure must not be reported as a successful update. If the server cannot record a terminal outcome, report the storage failure and stop claiming new jobs until that outcome is saved. When the store is usable again, retry only the terminal write for the same attempt. Do not invoke the runner again. An `ERROR` job runs again only after an explicit client retry.

## Console output

- Use Agent Proc's raw stdout and stderr events. An ordered per-job buffer hands output from the synchronous runner observer to an async consumer. The observer does not write to the prompt store or console. Agent Proc isolates observer exceptions, so handoff failures must reach job control explicitly.
- Append raw stdout chunks to the response preview in the store, then write the chunk to the server console. Show stderr as console diagnostics without appending it to the response. Label console output with the job ID and pipe.
- If a store write fails or the handoff buffer overflows, stop the affected runner through its owning task and surface the failure. Do not silently drop response text. HTTP reads return the latest successful update when the store is readable.

## Second milestone — SQLite and Docker staging

Add a selectable SQLite implementation without changing the HTTP or dispatcher contract. Use WAL and one short transaction per guarded transition. Never hold a write transaction while awaiting the runner. The store owns job identity, agent assignment, enqueue order, and response updates across restarts. In-memory stays the default. PostgreSQL is a possible future implementation, not part of this milestone and not a prerequisite for SSE.

Use Docker Compose staging with one server container, a fake runner, and a named volume mounted at the database directory. Exercise both graceful stop and abrupt container replacement with the same volume. Verify that completed jobs and saved output remain readable, pending jobs keep FIFO order, and an interrupted job becomes `ERROR` without automatic retry. Repeat the shared store contract tests against both memory and SQLite. Milestone 2 has no live qualification step and requires no model credentials.

Test that restarting with a pending job and without its agent fails before any claim, then restore the registration and verify that the pending job still runs with its original agent. Test separately that a completed job remains readable after its agent is removed.

## After SQLite — SSE

Add a live-only HTTP stream using the same successful store updates. Clients receive the latest snapshot on connect, followed by new events. Reconnecting clients can recover the current record from the selected store, but the server does not replay old events. Subscription races, per-client buffering, keep-alives, and terminal closure belong to this milestone. A slow or disconnected stream must not stall the runner or store. Provider-specific structured events can follow separately.

Use `GET /prompt/{id}/events` with the same bearer authentication as the other routes. Unknown IDs use the normal JSON `404` envelope. A successful response uses `text/event-stream` and `Cache-Control: no-cache`. Each named event carries one JSON object:

| Event | Data |
| --- | --- |
| `snapshot` | The full public job record, as in the result of `GET /prompt/{id}`. Always first. |
| `output` | The job `id`, `stream` set to `stdout`, and the new `chunk`. The preview update is committed before publication. Stderr stays in console diagnostics. |
| `status` | The job `id` and new `status`. A `DONE` event includes the authoritative `response`, and an `ERROR` event includes the public `error` while preserving the saved preview. |

There is no gap or duplicate between the snapshot and the updates that follow it. A terminal snapshot closes the stream immediately. Otherwise, send the terminal status and close. Reconnecting always starts with a fresh snapshot, even if the request supplies `Last-Event-ID`. Send comment keep-alives when idle. Bound each subscriber's queue and end an overflowed stream so the client can reconnect for a fresh snapshot.

An open stream does not extend server shutdown indefinitely. The CLI bounds HTTP connection drain before entering application lifespan shutdown. The configured job runner grace period still applies independently.

Milestone 3A verifies the SSE contract with a fake runner. Milestone 3B uses Claude Sonnet to verify that a local SSE client receives raw output and the terminal state from a live run.

## After SSE — configurable concurrency

Allow more than one job in progress under the `max_concurrent_jobs` limit. The default is one. Keep FIFO claim order, but allow jobs to finish in any order. Each job occupies a slot until its runner and output have settled and its terminal outcome is saved. If a terminal write fails, pause new claims even when another slot is free. Already running jobs may still finish independently. Verify that response writes, SSE messages, cancellation, and shutdown remain isolated by job and attempt. This does not add support for multiple server processes sharing one database.

Agent factories still run once per startup. If concurrency is enabled, a registered agent may be invoked by multiple jobs at once and must keep attempt-local state separate.

Milestone 4A verifies concurrency with gated fake jobs. Milestone 4B checks that overlapping live Sonnet jobs keep output, final results, and SSE events separate.

## After concurrency — second runner qualification

Keep the runner factory provider-neutral. Qualify Claude Sonnet for serial execution, then use it to verify SSE and configurable concurrency. After those features pass, run the same server acceptance scenarios with Codex. Check raw output and final-result persistence, SSE delivery, timeouts, cleanup, and overlapping jobs. Keep both providers out of the default hermetic suite. Provider parity means equivalent server behavior, not identical model prose.

Select Codex at startup with `"runner": {"provider": "codex"}`. Its command defaults to `codex`. If `runner.model` is omitted, use the Codex CLI's configured model. Use the pinned Agent Proc Codex profile, including an ephemeral session and a read-only sandbox. Claude with Sonnet remains the server default. Provider selection does not change the HTTP contract.

## HTTP surface

Every route requires the configured bearer token. For JSON responses, return `{"success": true, "result": ...}` on success and `{"success": false, "result": {"code": "...", "message": "..."}}` on error. Error messages must not include credentials, tracebacks, or command diagnostics.

Keep validation and response serialization in the FastAPI layer. Map request validation failures to the documented `400` response envelope rather than returning FastAPI's default validation response. Do not expose unauthenticated documentation or schema routes.

| Route | Contract |
| --- | --- |
| `POST /prompt` | Accept `{"prompt": "..."}` and return `202` with the stored job. Every accepted request creates a new job, even if the prompt matches an earlier submission. Survival across restart requires SQLite. |
| `GET /prompt/{id}` | Return the current job from the store immediately, regardless of status, or `404` for an unknown ID. Include saved output and any public error. Do not wait for the runner to finish. |
| `GET /prompt/{id}/events` | In Milestone 3A, open a live-only SSE stream for the job, or return `404` for an unknown ID. |
| `POST /prompt/{id}/retry` | Requeue an `ERROR` job under the same ID and return `202` with its pending record. Return `404` for an unknown ID and `409` if retry is not allowed. |
| `DELETE /prompt/{id}` | Cancel a pending job and return its terminal record. Return `404` for an unknown ID and `409` when cancellation is no longer allowed. |
| `GET /prompts` | List job metadata newest first, with status, error-code, and creation-time filters and cursor pagination. Omit prompt and response text. |

Proposed machine-readable codes include `UNAUTHORIZED`, `INVALID_PROMPT`, `INVALID_QUERY`, `PROMPT_NOT_FOUND`, `CANCEL_NOT_ALLOWED`, `RETRY_NOT_ALLOWED`, `AGENT_NOT_REGISTERED`, `PROMPT_INTERRUPTED`, `RUNNER_FAILED`, and `STORE_FAILED`. Use `401` for missing or invalid credentials, `400` for invalid requests, and `503` when the store is unavailable. An HTTP disconnect does not cancel the job.

A client that loses its submission response should not assume the job failed to queue. Repeating `POST /prompt` may create a duplicate. To requeue a known failed job under its existing ID, use the dedicated retry route instead.

### List filters and pagination

Apply filters before selecting a page. Different filters combine with AND. Repeated `status` values combine with OR.

| Query parameter | Behavior |
| --- | --- |
| `status` | Filter by any job status. Repeat this parameter to match several statuses, for example `?status=ERROR&status=CANCELLED`. Omit it to include all statuses. |
| `error_code` | Match the stored error code exactly, for example `PROMPT_INTERRUPTED`. Jobs without an error do not match this filter. |
| `created_from`, `created_before` | Filter by original creation time using timezone-aware RFC 3339 timestamps. The lower bound is inclusive and the upper bound is exclusive. Either may be omitted. |
| `limit` | Number of results per page. Defaults to 50 and accepts integers from 1 through 200. |
| `cursor` | Omit for the first page. Use the opaque `next_cursor` returned by the previous page with the same filters. |

Order results by descending job ID, independently of the FIFO enqueue sequence. A retry moves the job to the back of the execution queue without changing its position in the list. Return `items` and `next_cursor` inside `result`. Use `null` for `next_cursor` when no more jobs match. Reject invalid filters, time ranges, limits, and cursors with `INVALID_QUERY` and HTTP `400`.

Each list item includes the job ID, status, creation/start/finish timestamps, and public error if any. It does not include the submitted prompt, saved response, or internal enqueue sequence. Use `GET /prompt/{id}` for the full job record, including prompt and response text.

Each page reflects the store at the time it is read. Jobs whose state changes between requests can enter or leave the filter. The cursor prevents a job already returned in the walk from appearing again, but does not create a snapshot spanning multiple requests. Filtering is metadata-only. There is no prompt or response text search in this milestone.

## Configuration

Start the service with `prompt-server --config /path/to/server.json`. Read and validate the UTF-8 JSON file once, before initializing the store or accepting requests. Resolve relative runner working-directory paths and the SQLite database path from the config file's directory. Changes take effect on restart. Tests can supply the same settings through a typed config object.

```json
{
  "store": {"backend": "memory"},
  "host": "127.0.0.1",
  "port": 8000,
  "bearer_token_env": "PROMPT_SERVER_TOKEN",
  "runner": {
    "provider": "claude",
    "model": "sonnet"
  }
}
```

The JSON stores the environment variable name, not the token value. A missing or blank variable is a startup error. Do not accept the token through JSON or as a CLI argument. When building the runner's child environment, remove the named server-token variable from both inherited and explicitly configured environments. Claude authentication is separate and uses the CLI's own credentials.

| Option | Proposed default or requirement |
| --- | --- |
| `store.backend` | Defaults to `memory`. Milestone two adds `sqlite`, which requires `store.path` for the database file. Reject unsupported backends at startup. |
| `bearer_token_env` | Required environment variable name. The referenced value is the bearer token for all requests. There is no unauthenticated mode. |
| Listen address | Host defaults to loopback and port to `8000`. Both can be set in JSON. |
| Runner profile | One server-controlled runner per process. Set `runner.provider` to `claude` (the default) or `codex`. Claude defaults to `sonnet`, and Codex uses its CLI-configured model unless overridden. Runner provider, command, directory, environment, and model are not accepted from clients. |
| Runner command and environment | `runner.command` defaults to the selected provider's command. Set `runner.cwd` to override the working directory. A nonempty `runner.environment` replaces the inherited environment for the child. In both cases the server-token variable is removed. |
| Runner output | Raw stdout and stderr are displayed on the server console. No first-milestone streaming mode option. |
| Runner deadline and capture | 10-minute deadline by default. Use a 1 MiB capture cap per stdout and stderr stream unless configured otherwise. |
| Concurrent jobs | `max_concurrent_jobs` defaults to 1 and accepts positive integers. It is a process-wide limit across all registered agents. |
| Shutdown grace period | `shutdown_grace_ms` defaults to 10 seconds. Zero skips the grace period but still allows time for runner cleanup and terminal writes. |
| Request and prompt limits | 1 MiB JSON body and 64 KiB of UTF-8 prompt text by default. A valid prompt can still hit platform argv limits, which is a runner failure. |
| Pagination | Default 50 rows, maximum 200. |

## Startup and shutdown

An in-memory store starts empty. With SQLite, open the database and mark any leftover `PROCESSING` rows as `ERROR` with `PROMPT_INTERRUPTED` before taking new work. Preserve their saved response previews until the caller retries. Do not retry automatically, because the previous runner may already have performed work before the crash. Jobs that were still `PENDING` keep their queue positions. Newly submitted or retried jobs join behind them.

After any backend recovery and before accepting requests or starting the dispatcher, verify that every `PENDING` job names a registered agent. If an agent is missing, fail startup with a diagnostic that names it and leave the affected jobs pending. An agent referenced only by terminal records does not block startup.

On graceful shutdown, stop accepting new requests and claiming pending jobs. Let processing jobs finish during the configured grace period. When the period expires, cancel the remaining runner tasks. Reap their child processes, preserve saved output, and mark those jobs `ERROR` with `PROMPT_INTERRUPTED` before closing the store. The grace period bounds the wait before cancellation, not the additional cleanup time. Only SQLite preserves records on process exit and can recover a terminal write that did not commit.

If a terminal write still fails during shutdown, report the storage failure without claiming more work or reporting a successful terminal update. Durable startup recovery handles any record left in `PROCESSING`.

## First testable slice

Use the in-memory store, a fake runner, and a captured console sink. Submit through HTTP, claim the job atomically, emit two stdout chunks, and verify that each response update is visible through HTTP before its chunk reaches the console. Finish the run and verify that retrieving the job returns the authoritative final response.

Add hermetic tests for JSON validation and relative paths, missing bearer-token configuration and its exclusion from the runner environment, claim-versus-cancel, same-ID retry ordering and competing retry requests, one-at-a-time processing, and store failure before console display. Verify that the list omits prompt and response text while job detail includes both. Check combined list filters, cursor boundaries, invalid queries, and that retries preserve list order. Test a job that completes during graceful shutdown and a job that is interrupted and cleaned up after the grace period. Test restart persistence and recovery in the SQLite milestone, including an abrupt Docker restart. Live CLI checks remain optional.

Test that a failed terminal write pauses new claims. When the store recovers, verify that the server saves the outcome without invoking the runner again and only then resumes claiming pending jobs.

In 1A, register test-only routes and two fake agents. Verify that two routes can use the same agent, another route can select the second agent, and all share one queue and dispatcher. Verify that manual retry uses the agent originally assigned to the job.
