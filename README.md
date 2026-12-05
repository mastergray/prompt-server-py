# Prompt Server for Python

Prompt Server is a local HTTP job queue for prompt-driven services. See the
[spec](docs/spec.md) for the server contract and the [roadmap](docs/ROADMAP.md)
for milestone scope.

## Milestone 1A development

Use Python 3.11 or newer and uv. Install from the lockfile, then run the suite:

```sh
uv sync --locked
uv run --no-sync pytest
```

This is the tests-first baseline. The package and public interfaces are
scaffolded, but the server does not run yet. The suite collects successfully
and fails at the unimplemented entry points. After installing dependencies,
tests need no network access or provider credentials. Most use a controlled
fake runner. The adapter tests use a temporary local executable in place of
the Claude CLI.

The `PromptStore` contract suite is parameterized so SQLite can run the same
cases in Milestone 2. Live Sonnet qualification is tracked separately in 1B.
