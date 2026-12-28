# Changelog

Notable changes to VS Agent Runtime. Versions follow [semantic versioning](https://semver.org/);
until 1.0 a minor version may change the API.

## 0.1.0 - 2026-12-27

The first release.

- **Durable execution.** Journaled steps with retries, sagas, steps that must
  never happen twice, and recovery after a worker dies.
- **Entities and workflows.** Keyed state with one writer per key; workflows
  that run once per key, with promises.
- **Calls, timers and signals.** Call, spawn, send, attach; durable sleep;
  signals; callbacks; `wait_any` and `wait_all`.
- **Flow control.** Limits on running and on starts per period, by scope.
- **Parallel steps.** Steps started together run at the same time.
- **Handler versions.** Several versions of a handler side by side;
  `ctx.patched`; `restart`.
- **Agents.** A durable model-and-tools loop with approval; adapters for
  Claude, OpenAI, Amazon Bedrock and Gemini; `durable_step` for any framework.
- **Operations.** Worker, `vsrt` command line, HTTP API, web console.
- **For an organisation.** Named tokens with roles, an audit trail, Prometheus
  metrics, readiness, a capped PostgreSQL connection pool, tables that upgrade
  themselves, a load test.
- SQLite and PostgreSQL. Apache 2.0.
