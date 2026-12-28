# Changelog

Notable changes to VS Agent Runtime. Versions follow [semantic versioning](https://semver.org/);
until 1.0 a minor version may change the API.

## 0.3.0 - 2026-12-28

No change to the tables. Roll the server before TypeScript workers on 0.3:
they use worker operations a 0.2 server does not have.

- **TypeScript SDK on a par with Python.** Workflows and promises, callbacks,
  `waitAny` and `waitAll`, timers and futures, `spawn` and `attach`, steps
  side by side with `Promise.all`, several versions of a handler side by
  side, `ctx.patched`, step timeouts, replay-safe `random`, `uuid` and `now`,
  and `onExhausted: "pause"`. The client can answer callbacks and promises.
  The futures are not awaitable themselves: `await future.result()`.
- **Parts of a step are remembered.** `ctx.memo(key, fn)` inside a running
  step runs `fn` once across the step's tries. A `durable_step` function
  called inside a running step does it by itself. So a tool called inside a
  Claude Agent SDK query, which is one step, is no longer repeated when the
  query is tried again. `at_most_once` parts pause for a decision:
  `resolve_step(..., memo=key)`, `vsrt resolve-step --memo`, and the console.
- **A cancellation cannot be absorbed.** If code around a step swallows
  `Cancelled`, a lost lease or a journal mismatch, as OpenAI Agents SDK and
  Microsoft Agent Framework do with a tool's exception, the next step raises
  it again and the invocation ends by it. `ctx.cancelled` is new.
  **Changed:** a handler that caught `Cancelled` and returned a result used
  to complete; it now ends as cancelled.
- **Every model adapter streams text as it arrives.** OpenAI Responses,
  Bedrock (`converse_stream`; `streaming=False` to keep to `converse`) and
  Gemini join Claude and OpenAI Chat.
- **npm.** A release workflow publishes the TypeScript SDK once the owner
  turns it on.

## 0.2.0 - 2026-12-28

Upgrading from 0.1: the tables upgrade themselves on first start; roll every
process to 0.2 together. See [docs/deploy.md](docs/deploy.md#from-01-to-02).

- **Namespaces.** Every invocation, key, schedule and audit entry belongs to
  a namespace. Tokens can be tied to namespaces; workers can be too. Each
  namespace has a limit scope of its own.
- **Encryption.** Inputs, results, journals, signals, state, promises and
  streamed events are encrypted with AES-256-GCM before they are stored, with
  keys you hold or data keys wrapped by your KMS (AWS KMS included).
- **A complete audit trail.** Changes made from Python and the command line
  are recorded as well as those made over HTTP. `acting_as` names the actor.
- **Retention and erasure.** A retention time for the runtime, a handler or
  one invocation; `erase` removes everything kept for one key.
- **Tracing.** OpenTelemetry spans for every run and every try of a step, one
  trace across parks, retries and calls. `ctx.record_usage` puts token counts
  and cost on the span and in the metrics.
- **Streaming.** `ctx.emit`, `rt.stream`, server-sent events, `vsrt tail`.
  `run_agent(stream=True)`; the Claude and OpenAI Chat adapters stream text
  as it arrives.
- **Schedules.** Cron lines and fixed gaps, fired once per due time.
- **Event sources.** Signed webhooks, SQS and Kafka.
- **TypeScript SDK.** A client and a worker that runs durable handlers
  written in TypeScript, over a worker protocol any language can speak.
  A `worker` role for its tokens.
- **Agent frameworks.** Recipes, examples and tests for LangGraph, OpenAI
  Agents SDK, Microsoft Agent Framework and Claude Agent SDK.
- **Bulk actions.** Resume, pause, cancel, kill or restart everything that
  matches a filter, from Python, the command line, HTTP and the console.
- **Alerts.** Failed and paused invocations are reported to a webhook or
  Slack, written with the change and retried until delivered.
- **Console.** A namespace picker, a Needs attention page, Schedules, bulk
  actions, live output, erase.
- **Deploying.** A container image, a Helm chart with autoscaling on the
  number of invocations waiting, and a documented upgrade path.
- **Packaging.** Built and checked for PyPI as `vs-agent-runtime`; extras
  `crypto`, `otel`, `aws`, `kafka`, `all`.

Changed:

- `vsrt worker` stops cleanly on `SIGTERM` and can serve a liveness address
  (`--health-port`).
- `/v1/counts` lists every status, with zero where nothing has it, and adds
  `due`. `/metrics` adds `vsrt_invocations_due` and token and cost counters.
- Audit entries for starts are named `start`, and for limits `limit set` and
  `limit remove`.
- An alert that one address refused is sent again to that address only.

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
