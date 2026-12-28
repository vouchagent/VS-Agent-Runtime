# VS Agent Runtime

[![tests](https://github.com/vouchagent/VS-Agent-Runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/vouchagent/VS-Agent-Runtime/actions/workflows/ci.yml)
[![licence: Apache 2.0](https://img.shields.io/badge/licence-Apache%202.0-blue.svg)](LICENSE)
![python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)

A durable execution runtime for agents and backends, written in Python.

You write ordinary async functions. The runtime writes every step they take to
a journal in SQLite or PostgreSQL, so an invocation:

- survives a crash or a deploy and carries on at the step it stopped on,
- never repeats a step that already finished,
- can wait for seconds or months (a timer, a person's approval, another
  service) while holding no worker,
- can be watched, paused, resumed, cancelled or killed from outside.

It has no dependencies beyond the Python standard library. PostgreSQL support,
the HTTP API and the model adapters use packages you install only if you want
them.

```python
import asyncio
from vsruntime import Runtime

rt = Runtime("sqlite:///runs.db")          # or "postgresql://user:pass@host/db"
orders = rt.service("orders")

@orders.handler()
async def place(ctx, order):
    receipt = await ctx.step("charge", charge_card, order)   # runs once, even across crashes
    await ctx.sleep(3 * 24 * 3600)                           # three days; no worker is held
    approved = await ctx.wait_signal("approved", timeout=7 * 24 * 3600)
    return await ctx.step("ship", ship, order, receipt)

async def main():
    async with rt.worker():
        invocation = await rt.submit(place, {"id": 42}, idempotency_key="order-42")
        await rt.signal(invocation, "approved", {"by": "sam"})
        print(await rt.result(invocation))

asyncio.run(main())
```

![The console's overview: counts by status, what needs a person, handlers and limits](docs/overview.png)

**Contents:** [Install](#install) · [What it gives you](#what-it-gives-you) · [How it works](#how-it-works) ·
[The handler context](#the-handler-context) · [Changing code that is in flight](#changing-code-that-is-in-flight) ·
[Flow control](#flow-control) · [Agents](#agents) · [Running it](#running-it) · [The console](#the-console) ·
[Running it for an organisation](#running-it-for-an-organisation) · [Scale](#scale) ·
[What is not built](#what-is-not-built) · [Tests](#tests)

## Install

```
pip install "vs-agent-runtime @ git+https://github.com/vouchagent/VS-Agent-Runtime"
pip install "vs-agent-runtime[postgres,http] @ git+https://github.com/vouchagent/VS-Agent-Runtime"
```

Python 3.11 or newer. `postgres` adds the PostgreSQL driver, `http` adds the
HTTP API.

## What it gives you

| Area | What you get |
|---|---|
| **Durable execution** | `ctx.step` journals each action and its result. Retries with backoff per step and per invocation. Failures you can catch, to undo earlier steps (sagas). Steps that must never happen twice (`at_most_once`). |
| **Keyed state (entities)** | Handlers that share state under a key. For each key one handler runs at a time, in order, so state is never written by two at once. Read-only handlers run beside them. |
| **Calls and queues** | Call another handler and wait, start several and wait for all or any, send without waiting, send later. Idempotency keys. Attach to an invocation that already exists. |
| **Workflows** | A process that runs once per key, with handlers beside it and named promises anyone can settle. |
| **Timers and signals** | Durable sleep, signals with payloads, one-time callback addresses for people and outside systems, time limits on every wait. |
| **Flow control** | Limits on how many invocations run at once, and how many start per period, by any scope you name: a tenant, a user, a model, a downstream system. Limits combine. |
| **Parallel steps** | Steps started together with `asyncio.gather` run at the same time and are journaled in a fixed order. |
| **Versions** | A handler can be registered in several versions. An invocation finishes on the version it started on; `ctx.patched` guards a small change inside one handler. |
| **Operations** | A worker you can run many of, a command line, an HTTP API, a web console, the full journal of every invocation, pause, resume, cancel with clean-up, kill, restart. |
| **For an organisation** | Named tokens with viewer, operator and admin roles, an audit trail of every change, Prometheus metrics, health and readiness addresses, a capped connection pool, and tables that upgrade themselves. |
| **Agents** | A durable model-and-tools loop with human approval, adapters for Claude, OpenAI, Amazon Bedrock and Gemini, and a decorator that makes any framework's tools and model calls durable. |

## How it works

When an invocation runs, its handler starts from the top. Each operation on
`ctx` looks at the journal first. If the operation already happened, it
returns the recorded result without acting. The first operation that has not
happened yet runs for real and is recorded. A wait that cannot be satisfied
yet parks the invocation and frees the worker; when the timer fires or the
signal arrives, a worker runs the handler again and it passes straight through
everything already done.

This gives two rules for handler code:

1. **Put every outside effect, and anything not deterministic, in a step.**
   Network calls, model calls, the current time (`await ctx.now()`), random
   values (`ctx.random`, `ctx.uuid()`).
2. **Keep the order of operations the same on every run.** If code changes
   while an invocation is in flight and asks for something different from what
   the journal recorded, the runtime stops that invocation with a
   `non_deterministic` error rather than guess.

Code between steps may run more than once. Code inside a step runs again only
if the process died before its result was recorded. Use `at_most_once=True`
where even that is not acceptable.

## The handler context

```python
# steps
value = await ctx.step("name", fn, *args, retry=RetryPolicy(max_attempts=5), timeout=30)
value = await ctx.step("send", send_email, to, body, at_most_once=True)

# waits
await ctx.sleep(seconds)
payload = await ctx.wait_signal("approved", timeout=3600)        # raises WaitTimeout
cb = ctx.callback(); give(cb.id); answer = await cb.result()     # answered with rt.resolve_callback(id, value)

# several things at once
approval = await ctx.signal_future("approved")
timer = await ctx.timer(3600)
if await ctx.wait_any(approval, timer) == 1: ...
results = await ctx.wait_all(handle_a, handle_b)

# other handlers
result = await ctx.call(other_handler, input, key="k")           # raises InvocationFailed
handle = await ctx.spawn(other_handler, input)                   # await handle later
inv_id = await ctx.send(other_handler, input, delay=600)         # do not wait
await ctx.signal(invocation_id, "name", payload)

# state, for entity and workflow handlers
n = await ctx.state.get("count", 0)
await ctx.state.set("count", n + 1)

# workflow promises
decision = await ctx.promise("decision")
await ctx.resolve_promise("decision", "approved")
```

### Three kinds of handler

```python
svc = rt.service("billing")            # no key; any number run at once
@svc.handler()
async def charge(ctx, order): ...

cart = rt.entity("cart")               # state per key; one writer per key, in order
@cart.handler()
async def add(ctx, item): ...
@cart.handler(shared=True)             # runs beside the writer; may only read
async def view(ctx, _): ...

review = rt.workflow("review")         # runs once per key
@review.run()
async def run(ctx, document): ...
@review.handler()                      # runs beside it for the same key
async def decide(ctx, verdict): ...
```

### Failures

| What happens | What the runtime does |
|---|---|
| A step raises | Tries again under its retry policy, then raises `StepFailed` in the handler. |
| A step raises `TerminalError` | No retry; recorded, and raised in the handler. |
| The handler raises `TerminalError` | The invocation ends as failed. Callers get `InvocationFailed`. |
| The handler raises anything else | The invocation is run again with backoff, up to its limit, then fails (or pauses, with `on_exhausted="pause"`). Finished steps are not repeated. |
| The worker dies | Its lease runs out and another worker takes the invocation over. A worker that comes back late cannot write: every write names the lease it holds. |
| An `at_most_once` step was started and its result never recorded | The invocation pauses. A person decides: `resolve_step(id, entry, "complete" \| "fail" \| "retry")`. It is never run again by itself. |

A handler undoes its work by catching the failure:

```python
try:
    await ctx.step("book flight", book_flight)
    await ctx.step("book hotel", book_hotel)
except TerminalError:
    await ctx.step("cancel flight", cancel_flight)
    raise
```

`rt.cancel(id)` raises `Cancelled` in the handler at its next step or wait,
so the same `except` block runs, and reaches the invocations it called.
`rt.kill(id)` ends it at once with no clean-up.

### Steps side by side

Steps started together run at the same time. Their places in the journal are
fixed in the order they were started, so a replay reads each result back to
the right one:

```python
pages = await asyncio.gather(*(ctx.step(f"fetch {u}", fetch, u) for u in urls))
```

A step that fails does not stop the others; use `return_exceptions=True` to
collect them. The built-in agent loop runs a model's tool calls this way when
it asks for several in one turn, unless one of them needs approval.

## Changing code that is in flight

An invocation replays its journal against the handler's code. If a new
deployment reorders, adds or removes a step **before the point an in-flight
invocation has reached**, the replay no longer matches. There are two ways to
change such code safely.

**Keep the old version beside the new one.** New invocations run the current
version; those already started finish on theirs. Delete the old function once
none are left (`vsrt show <id>` and the console give an invocation's version).

```python
@orders.handler("place", version="1", current=False)
async def place_v1(ctx, order): ...          # the code as it was

@orders.handler("place", version="2")
async def place(ctx, order): ...             # the code as it is now
```

**Or guard a small change inside one handler.** An invocation that reaches
the guard for the first time takes the new path and records that it did. One
that had already passed that point gets `False`, on every replay.

```python
await ctx.step("charge", charge, order)
if await ctx.patched("fraud-check"):
    await ctx.step("fraud check", check, order)
await ctx.wait_signal("approved")
```

What the runtime does in each case:

| Case | What happens |
|---|---|
| The invocation has not started yet | It runs on the current version, whatever it was submitted under. |
| It has started, and a worker has its version | It carries on, on that version. |
| It has started, and no worker has its version | It waits, untouched, until a worker that has that version is running. Nothing is lost. |
| Its version's code was changed without a new version or a guard | It fails with code `non_deterministic`, and the error says how to fix it. `rt.restart(id)` (or `vsrt restart`, or the console) starts it again from the beginning as a new invocation on the current code. |

Changes after the point every in-flight invocation has reached, and changes
inside a step's function, need neither.

## Flow control

```python
await rt.set_limit("tenant:*", max_concurrent=5)          # each tenant: five at once
await rt.set_limit("tenant:big", max_concurrent=50)       # one tenant's own limit
await rt.set_limit("model:large", rate=(100, 60))         # a shared model: 100 starts a minute

@svc.handler(limits=["model:large"])
async def summarize(ctx, doc): ...

await rt.submit(summarize, doc, limits=["tenant:acme"])
```

An invocation runs when every scope it names has room, so limits combine.
Invocations over a limit wait in order and do not hold up other work. A parked
invocation holds no place under `max_concurrent`, and coming back from a wait
is not counted as a new start under `rate`.

## Agents

### The built-in loop

```python
from vsruntime.agents import Tool, run_agent, approve, pending_approvals
from vsruntime.models import claude        # or openai_chat, openai_responses, bedrock_converse, gemini
import anthropic

tools = [
    Tool("lookup", lookup, "Find a customer's overdue invoices", parameters={...}),
    Tool("send_email", send_email, "Send an email", needs_approval=True, at_most_once=True),
]

@agents.handler()
async def chase(ctx, request):
    return await run_agent(ctx, model=claude(anthropic.AsyncAnthropic()), tools=tools,
                           messages=[{"role": "user", "content": request}])
```

Each model call and each tool call is a step. A crash in turn nine costs
nothing already paid for: turns one to eight are read back from the journal.
A tool marked `needs_approval` parks the run until someone answers
(`pending_approvals`, `approve`).

| Adapter | Client you pass in | API it uses |
|---|---|---|
| `claude(client, model="claude-opus-5-5")` | `anthropic.AsyncAnthropic()`, or the SDK's Bedrock, Vertex or Foundry clients | Messages |
| `openai_chat(client, model)` | `openai.AsyncOpenAI()`, Azure clients, or any service with this API through `base_url` | Chat Completions |
| `openai_responses(client, model)` | `openai.AsyncOpenAI()` | Responses |
| `bedrock_converse(client, model_id)` | `boto3.client("bedrock-runtime")` | Converse (any Bedrock model) |
| `gemini(client, model)` | `google.genai.Client()` | generateContent |

The adapters import none of these SDKs; they take the client you made. Each
keeps the provider's own blocks (reasoning, signatures) and sends them back
unchanged on the next turn. A reply the provider declines or cuts off is a
`TerminalError` and is not retried.

`claude` turns on the Messages API's server-side fallback by default, so a
request the model declines for safety reasons is run again on a fallback model
inside the same call. That uses a beta of the API; pass `fallbacks=None` to
turn it off.

For any other provider, a model is one async function:

```python
async def model(messages, tools):
    ...
    return {"content": "text or None", "tool_calls": [{"id": "...", "name": "...", "arguments": {...}}]}
```

### Any other framework

If a framework runs the loop for you, decorate the functions it calls. They
find the handler they are running under by themselves:

```python
from vsruntime import durable_step

@durable_step
async def search(query: str) -> list: ...

@durable_step(at_most_once=True)
async def send_email(to: str, body: str) -> str: ...

@durable_step(returns=ChatReply)             # a pydantic model or a dataclass
async def call_model(history) -> ChatReply: ...

@agents.handler()
async def run(ctx, question):
    return await some_framework.run(question, model=call_model, tools=[search, send_email])
```

For a replay to follow the same path, everything that decides what happens
next must be a step: wrap the model call as well as the tools. Where a
framework will not let you supply the model call, run its whole `run()` as one
step instead; you keep durable waits, approvals and retries around it, and
lose only the resume in the middle of a run. Steps started side by side (a
framework running tools in parallel) are run one after another in a fixed
order.

## Running it

```
vsrt worker app:rt                      # run handlers; start as many as you like
vsrt serve app:rt --worker              # HTTP API (needs VSRT_API_TOKEN), and run handlers too

export VSRT_DATABASE_URL=postgresql://...
vsrt ls --status suspended
vsrt journal <id>
vsrt signal <id> approved --payload '{"by": "sam"}'
vsrt pause <id> | resume <id> | cancel <id> | kill <id>
vsrt resolve-step <id> <entry> complete --value '"sent"'
vsrt limit-set 'tenant:*' --max-concurrent 5
vsrt purge --older-than 30
```

The HTTP API mirrors this, so a service in any language can start, watch and
answer invocations:

| | |
|---|---|
| `POST /v1/invoke/{service}/{handler}?key=&wait=&delay=&limit=` | Start a handler. The body is its input. `Idempotency-Key` header supported. |
| `GET /v1/invocations`, `/v1/invocations/{id}`, `/{id}/journal` | List, read (with `?wait=` to wait for the end), and see what it did. |
| `POST /v1/invocations/{id}/signals/{name}` | Send a signal. |
| `POST /v1/invocations/{id}/{pause\|resume\|cancel\|kill\|restart}` | Control it. |
| `POST /v1/invocations/{id}/steps/{entry}` | Decide a step whose outcome is unknown. |
| `POST /v1/callbacks/{id}/{resolve\|reject}` | Answer a callback. |
| `POST /v1/promises/{workflow}/{key}/{name}/{resolve\|reject}` | Settle a workflow promise. |
| `GET /v1/state/{service}/{key}` | Read a key's state. |
| `GET /v1/limits`, `PUT`/`DELETE /v1/limits/{scope}` | Manage limits. |
| `GET /v1/audit?target=&actor=` | Who changed what. |
| `GET /v1/whoami`, `/v1/handlers`, `/v1/counts` | The caller's name and role, the handlers and their versions, counts by status. |
| `GET /metrics`, `/health`, `/ready` | Prometheus metrics (needs a token), liveness, and whether the database answers. |

Every `/v1` address and `/metrics` needs `Authorization: Bearer <token>`. The
server refuses to start without a token unless you pass `--no-auth`, which is
allowed only on `127.0.0.1`. Put the API behind TLS.

To run inside an application you already have, start a worker with it:

```python
worker = await rt.worker(concurrency=20).start()
...
await worker.stop()        # hands work in flight back at once
```

## The console

`vsrt serve` also serves a console at `/`. Sign in with a token.

![One invocation in the console: why it is paused, the decision it needs, its input and its journal](docs/invocation.png)

- **Overview**: counts by status, the invocations that need a person,
  handlers with their versions, limits and their use.
- **Invocations**: filter by status, service and key; open one by id.
- **One invocation**: what it is waiting for, input, result or error, the
  journal, the invocations it called. Pause, resume, cancel, kill, start
  again as new, send a signal, and decide a step whose outcome is unknown.
- **Start one**, **State** for a key, **Limits**, and the **Audit trail**.

It shows only what the signed-in token's role allows. It is plain HTML, CSS
and JavaScript inside the package: no build step and no requests to anywhere
else. Its files hold no data and are served under a content policy that
allows only the page's own script and stylesheet. The token is kept for the
browser tab only. `create_app(..., console=False)` leaves it out.

## Running it for an organisation

**Access.** Give each person or system its own token and role in a file:

```json
{"tokens": [
  {"name": "dashboard", "role": "viewer",   "sha256": "<sha-256 of the token, in hex>"},
  {"name": "on-call",   "role": "operator", "sha256": "..."},
  {"name": "platform",  "role": "admin",    "sha256": "..."}
]}
```

```
vsrt serve app:rt --tokens-file tokens.json      # or VSRT_API_TOKENS_FILE
```

| Role | Can |
|---|---|
| `viewer` | Read invocations, journals, state, counts, limits and metrics. |
| `operator` | Also start invocations and act on them: signal, pause, resume, cancel, kill, restart, decide a step, settle a callback or promise. |
| `admin` | Also change limits and read the audit trail. |

With `sha256` the file holds no secret; `"token": "..."` is accepted too, and
must be at least 16 characters. A single `--token` is one admin.

**Audit.** Every change made through the API is recorded with the token's
name, its role, the action and what it was done to. Refused and failed calls
record nothing. Read it with `GET /v1/audit`, `vsrt audit`, or the console.
Changes made in Python or with the `vsrt` command line act on the database
directly and are not in the trail: record them yourself with `rt.audit(...)`
if you need them.

**Monitoring.** `/metrics` gives invocations by status, and what the server's
own worker has claimed, completed, failed, retried, parked and had taken
over. Alert on `vsrt_invocations{status="paused"}` (someone must decide) and
on a growing `ready` count (not enough workers, or a limit). `/ready` answers
503 when the database cannot be reached.

**Database.** Use PostgreSQL. Each process holds at most `pool_size`
connections (default 10; `Runtime(url, pool_size=...)` or `VSRT_POOL_SIZE`),
so `processes x pool_size` must stay under the server's connection limit, or
sit behind a pooler. The tables are created and upgraded by the first process
that opens them, under a lock; a process older than the tables refuses to
start. Roll out a new release to every process before relying on a new
feature. Back up the database as you would any other: it is the whole state.

**Upkeep.** Ended invocations stay until you remove them: run
`vsrt purge --older-than 30` on a schedule. It works in batches and keeps
entity state, workflow promises and the audit trail.

**Deploying.** Stop a worker with `SIGTERM`: it hands its work back at once
and another worker carries on. Read
[Changing code that is in flight](#changing-code-that-is-in-flight) before a
release that changes a handler.

## Scale

Every operation an invocation performs is one database transaction, so the
database sets the ceiling. `benchmarks/load.py` starts invocations that each
run three steps and call a second handler, runs them on several worker
processes, and then checks that every result is right and every step ran
exactly once.

| Database | Run | Result |
|---|---|---|
| PostgreSQL 17 in a container limited to 384 MB, on a laptop | 20,000 invocations, 40,000 steps, 4 worker processes | 20.7 s: about 960 invocations and 1,900 steps a second. None wrong, none run twice. |
| SQLite, same laptop | 4,000 invocations, 8,000 steps, 2 worker processes | 2.7 s: about 1,480 invocations and 2,950 steps a second. None wrong, none run twice. |

These are one run each on a developer's machine, not a server: run the script
against your own database before you size anything. What keeps it level as
the tables grow: workers find due work through an index that holds only work
that can come due, so ended and long-parked invocations cost nothing to skip
(about 1 ms a look with 20,000 ended rows); each worker extends all its
leases in one statement; and steps of one invocation can run side by side.
For a step whose work is slow, the model call or the outside system dominates
and the journal's cost does not matter.

It has not been tested beyond this: not with millions of rows, not for days,
not across regions.

## What is not built

- **Handlers in other languages.** Handlers are Python. Other languages can
  start, signal and control invocations over HTTP, but cannot define them.
- **Event sources.** Nothing reads from Kafka or other queues; start
  invocations with `submit` or the HTTP API from your own consumer.
- **Single sign-on.** Access is by token and role. There is no OIDC or SAML
  sign-in for the console; put it behind your own proxy if you need one.
- **Separation between tenants.** Limits can be set by tenant, but all
  invocations share one set of tables and a token sees all of them. Run one
  database for each tenant that must be kept apart.
- **Encryption of what is stored.** Inputs, results and state are stored as
  written. Use the database's own encryption, and do not put secrets in them.
- **Its own storage, sharding or more than one region.** One database holds
  everything; see [Scale](#scale).
- **Framework-specific adapters.** There are adapters for model providers, not
  for agent frameworks; those use `durable_step` as shown above.

Things to know: workers compare times using their own clocks, so keep clocks
in sync; values that cross a step, a call or a signal must be JSON data;
`purge` removes ended invocations and keeps entity state and workflow
promises.

## Tests

```
pip install -e ".[dev]"
pytest                                                    # SQLite
VSRT_TEST_POSTGRES_URL=postgresql://... pytest            # SQLite and PostgreSQL
```

The suite covers each feature on both databases, including a worker process
killed with `SIGKILL` in the middle of a step, four workers sharing one
store, a new deployment beside in-flight invocations, and an upgrade of
tables made by an earlier version. The console was checked by driving it in a
headless browser, which is not part of the suite. The model adapters are tested by driving the providers' real SDKs
against a local stand-in server; they have not been run against the providers
themselves.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
