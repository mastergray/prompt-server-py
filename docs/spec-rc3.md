# Prompt Server for Python — direct composition draft

**Status** — Follow-on to RC.2, with RC.3 as a working name. The
qualified [RC.2 spec](spec-rc2.md) is unchanged.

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
`storage/mock_store.py`. It is an in-memory `PromptStore` that implements
the same job operations, FIFO claims, and attempt guards as a durable
store. It needs no external I/O and does not persist across process
restarts. The store default does not select a runner.

Agent handlers are Python functions. Register them in Python with
`PromptServer.agent(name, handler)`. Direct Python composition is the
scope of this draft. It does not change existing RC.2 JSON behavior.

Keep Claude, Codex, and mock runner support. Provider setup must still
keep the server's bearer token out of the child environment.

### Transition from RC.2

`create_server()` accepts the same instances and forwards them to
`PromptServer`. For one transition, retain `runner_factory`,
`store_factory`, and the existing settings-based defaults for callers
that do not supply an instance. The default live profile remains
Claude Sonnet. Do not pass both a runner and its factory, or both a
store and its factory. An explicit instance bypasses that dependency's
legacy profile selection. The caller remains responsible for configuring
any runner instance it supplies.

## One store, one lifecycle owner

`Jobs` and `PromptQueue` share the same `PromptStore` instance and
interface. `Jobs` uses it for submission, reads, cancellation, and
retry. Only `PromptQueue` claims and executes jobs, saves output, and
writes attempt outcomes. Hive Queue still carries `CheckForJobs`, not
job payloads.

`PromptQueue` owns starting and closing the store. Use one async
lifecycle contract for memory, SQLite, and custom stores. The store
implements its backend-specific setup and recovery. `PromptQueue` does
not branch on the backend type.

An explicitly supplied store can be used across sequential server
lifespans, with only one queue owning it at a time. Reopening the same
`MockStore` retains its history in process. A new instance is empty.

1. **Startup.** The server validates its settings and token. The queue
   starts the store, checks that pending jobs have registered handlers,
   and starts dispatch. A durable store recovers abandoned attempts as
   interrupted without retrying them. HTTP becomes ready only after
   startup succeeds. If validation or queue startup fails after the
   store opens, close it and leave pending jobs unclaimed.
2. **Running.** The store remains available to the job service and queue.
   A successful submit or retry is still committed before the queue is
   signaled. No HTTP mutation executes an agent inline.
3. **Shutdown.** Stop admitting HTTP mutations and new claims. Let the
   queue drain or interrupt active attempts under the existing grace
   policy. Keep the store open through output and terminal writes, then
   close it.

## What stays unchanged

Keep the HTTP and SSE contracts, stored job names and error records,
agent handler signature, and FIFO claim behavior. Agent Proc's worker
context remains internal, and the `JobError` constructors are unrelated
to dependency injection. Multiple processes sharing a store and changes
to output buffering are out of scope.

## Future Considerations

- **JSON configuration for instances.** Consider a data-only format
  for constructing configured store and runner instances. Agent handlers
  would still be defined and registered in Python. JSON-based
  construction is not part of this candidate's milestones.
