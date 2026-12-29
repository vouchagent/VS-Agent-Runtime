# VS Agent Runtime

[![tests](https://github.com/vouchagent/VS-Agent-Runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/vouchagent/VS-Agent-Runtime/actions/workflows/ci.yml)
[![licence: Apache 2.0](https://img.shields.io/badge/licence-Apache%202.0-blue.svg)](LICENSE)
![python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)

A durable execution runtime for agents and backends. Handlers are written in
Python, or in TypeScript with the SDK in this repository.

You write ordinary async functions. The runtime writes every step they take to
a journal in SQLite or PostgreSQL, so an invocation:

- survives a crash or a deploy and carries on at the step it stopped on,
- never repeats a step that already finished,
- can wait for seconds or months (a timer, a person's approval, another
  service) while holding no worker,
- can be watched, paused, resumed, cancelled or killed from outside.

It has no dependencies beyond the Python standard library. PostgreSQL support,
the HTTP API, encryption, tracing and the model adapters use packages you
install only if you want them.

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
[Flow control](#flow-control) · [Agents](#agents) · [Streaming](#streaming) · [Schedules](#schedules) ·
[Event sources](#event-sources) · [Running it](#running-it) · [The console](#the-console) ·
[Running it for an organisation](#running-it-for-an-organisation) · [Other languages](#other-languages) ·
[Scale](#scale) · [What is not built](#what-is-not-built) · [Tests](#tests)

More: [deploying on Kubernetes](docs/deploy.md) · [agent frameworks](docs/frameworks.md) ·
[TypeScript SDK](sdk/typescript/README.md) · [changelog](CHANGELOG.md)

## Install

```
pip install "vs-agent-runtime[postgres,http]"
```

Python 3.11 or newer. The package is on
[PyPI](https://pypi.org/project/vs-agent-runtime/) from version 0.3.0. For
the code on `main` instead:
`pip install "vs-agent-runtime[postgres,http] @ git+https://github.com/vouchagent/VS-Agent-Runtime"`.

| Extra | Adds | For |
|---|---|---|
| `postgres` | `psycopg` | PostgreSQL |
| `http` | `starlette`, `uvicorn` | The HTTP API and the console |
| `crypto` | `cryptography` | [Encryption of what is stored](#running-it-for-an-organisation) |
| `otel` | `opentelemetry-api` | [Tracing](#running-it-for-an-organisation) |
| `aws` | `boto3` | SQS as an event source, AWS KMS for keys |
| `kafka` | `confluent-kafka` | Kafka as an event source |
| `all` | the first four | |

There is also a [container image and a Helm chart](docs/deploy.md).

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
| **Schedules** | Start a handler on a cron line or a fixed gap. Each due time starts it once, however many workers run. |
| **Event sources** | Signed webhooks, SQS, Kafka, Pub/Sub, Event Hubs, EventBridge and a database outbox table turn outside events into invocations, each event starting one invocation. |
| **Streaming** | `ctx.emit` sends partial output (a model's words, progress) to whoever is watching, over Python or server-sent events. |
| **Operations** | A worker you can run many of, a command line, an HTTP API, a web console, the full journal of every invocation, pause, resume, cancel with clean-up, kill, restart, and the same actions on everything that matches a filter. |
| **For an organisation** | Namespaces that keep teams apart, tokens with roles tied to namespaces, encryption of what is stored with your own keys, an audit trail of every change from any route, retention rules and erasure by key, OpenTelemetry traces with token and cost counts, alerts to a webhook or Slack, Prometheus metrics, a container image and Helm chart. |
| **Sagas and long-lived workflows** | `ctx.saga()` registers an undo for each step and runs them in reverse on failure or cancellation. `ctx.continue_as_new()` starts a fresh journal with the state carried over, for handlers that run for months. |
| **Human approval** | `ctx.approval()` puts a request in an inbox with who may decide, escalation when nobody answers, delegation and a time limit. Answered from the console, the API, Slack buttons, Teams or a signed link in an email. |
| **Memory and sessions** | `ctx.session(id)` is a durable conversation kept per user or case, summarised when it grows, with a retention time and erasure. `run_agent(session=)` uses it. |
| **Search and budgets** | Tag invocations with your own fields (customer, case number) and search by them in the API, console and command line. Limit the tokens or cost a namespace, scope or single invocation may use; the run pauses when it is reached. |
| **MCP** | Expose handlers as MCP tools, and call MCP servers (HTTP or standard input and output) as durable steps or as an agent's tools. |
| **Event sinks** | Publish an event when an invocation ends: signed webhook, SQS, SNS, EventBridge, Kafka, Pub/Sub, Event Hubs. |
| **Agents** | A durable model-and-tools loop with human approval and streamed output, adapters for Claude, OpenAI, Amazon Bedrock and Gemini, a decorator that makes any framework's tools and model calls durable, and worked recipes for LangGraph, OpenAI Agents SDK, Microsoft Agent Framework and Claude Agent SDK. |
| **Other languages** | A TypeScript SDK whose worker runs durable handlers written in TypeScript. Python and TypeScript handlers call each other by name. |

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

A long step can remember its parts. `await ctx.memo("charge", charge, order)`
inside a running step runs `charge` once; if the step is tried again, the
part gives back what it gave before. `at_most_once=True` works on a part as
it does on a step. A `durable_step` function called inside a running step
does this by itself, keyed by its name and arguments.

## The handler context

```python
# steps
value = await ctx.step("name", fn, *args, retry=RetryPolicy(max_attempts=5), timeout=30)
value = await ctx.step("send", send_email, to, body, at_most_once=True)

# partial output for whoever is watching, and what a model call used
ctx.emit({"type": "text", "text": "..."})
ctx.record_usage("model-name", input_tokens=120, output_tokens=30)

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
| An `at_most_once` step was started and its result never recorded | The invocation pauses. A person decides: `resolve_step(id, entry, "complete" \| "fail" \| "retry")`. It is never run again by itself. The same holds for an `at_most_once` part of a step (`memo=` names the part). |
| The invocation is cancelled and code around a step absorbs `Cancelled` | The invocation still ends as cancelled. A library that catches every exception cannot hide a cancellation, a lost lease or a journal mismatch: the next step raises it again, and the worker ends the run by it. Catching it yourself to undo work in further steps still works; `ctx.cancelled` tells you when the library never let you see it. |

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

## Sagas, approvals, sessions and the rest

### Sagas

```python
async with ctx.saga() as saga:
    charge = await saga.step("charge", charge_card, order, undo=refund)     # refund(charge) if anything later fails
    stock = await saga.step("reserve", reserve_stock, order, undo=release_stock)
    saga.add_undo("tell the customer", apologise, order["email"])           # an undo with no step of its own
    await ship(order)                                                      # if this raises, the undos run
```

`undo=fn` is called as `fn(result)`, where `result` is what the step returned. If the
block ends with an error, or the invocation is cancelled, the undos run in reverse
order, each as a durable step named `undo:<name>` (so one that fails is tried again,
and none runs twice). The original error then comes out. If an undo fails for good,
`CompensationFailed` (code `compensation_failed`) is raised, listing which failed and
the original cause, and the rest are still run. Any ordinary error in the block undoes its steps,
even if the handler is then tried again; waiting, a pause and a retry of a single step undo nothing.
Undo functions are registered again on each replay, so a handler that parks and runs again undoes
what its journal says it did.

### Long-lived workflows

```python
@svc.handler()
async def watch(ctx, state):
    await handle_event(ctx, state)
    if ctx.history_length > 500:               # journal entries used by this run
        await ctx.continue_as_new(state)       # a fresh journal, the same invocation
```

`continue_as_new(input)` ends the run and starts the invocation again with a fresh journal and
`input`. It keeps the id, key, keyed state, promises and signals not yet taken, so a caller waiting
for the result carries on waiting and `result()` follows it to the end. `ctx.generation` counts the
restarts. Wait for work the run started before calling it: what it started and did not wait for
is not carried over. Open approvals of the run are closed.

### Human approval

```python
decision = await ctx.approval(
    "Refund 4200 to Acme", assignees=["finance", "alice"], detail={"amount": 4200},
    escalation=[{"after": 3600, "to": ["managers"]}], timeout=86400)
if decision["approved"]: ...        # also "by", "comment", "decision", "at"
```

The run waits (durably) and the request appears in the inbox: `rt.approvals(identities=[...])`,
the console's **Approvals** page (also at `#/approvals/<id>` for a link), `GET /v1/approvals` and
`vsrt approvals`. Assignees are names or groups; a token lists its groups
(`"groups": ["finance"]` in the tokens file). Only an assignee may decide, an administrator may
decide any, and nobody assigned means anyone with the operator role. `rt.approve`/`reject`, `POST /v1/approvals/{id}/decide`,
`vsrt approve` decide; `rt.delegate_approval` hands one to someone else. When nobody answers
within `after` seconds (counted from the request, then from each earlier escalation) the request moves
up: the people in `to` are added and told. A delegation replaces the assignees. At `timeout`
the handler gets `WaitTimeout` and the request is closed as expired. Cancelling or ending the run
closes its requests. Each decision is in the audit trail with who made it.

Tell people where they already are:

```python
rt.public_url = "https://runs.example.com"
rt.alert_to("https://hooks.slack.com/...", format="slack", kinds=["approval"])    # Approve and Reject buttons
rt.alert_to("https://...office.com/webhookb2/...", format="teams", kinds=["approval"])    # a card that opens the request
rt.notify_email(host="smtp.example.com", sender="runs@example.com",
                directory={"finance": ["fin1@example.com", "fin2@example.com"]})
```

- **Slack.** Set the app's interactivity address to `https://<server>/v1/integrations/slack` and
  `VSRT_SLACK_SIGNING_SECRET` to its signing secret. Each call is checked against Slack's signature and
  its time; the person who pressed is `slack:<user id>`, so assign `slack:U123`, or delegate to it.
- **Email.** Needs `VSRT_APPROVAL_SECRET` and `public_url`. Each person gets their own message with
  signed *Approve* and *Reject* links to `/approve/<id>`. Opening a link only shows the request;
  the decision is made by pressing a button on that page, so a mail scanner cannot decide for anyone.
  `email:alice@example.com` assigns a person by address; a group is expanded with `directory=`.
  Whoever holds a link can decide as that person: send these only to the person.
- **Teams** has no buttons in a plain webhook, so its card opens the request in the console.

### Sessions

```python
s = ctx.session(f"user:{user_id}", retention=90 * 86400)          # kept 90 days after the last change
await s.append({"role": "user", "content": question})
history = await s.history()                                       # {"summary", "messages", "count"}
await s.compact(summarize, max_messages=40, keep=10)              # fold the older part into a summary
out = await run_agent(ctx, model=model, tools=tools, messages=[...], session=s)
```

A session belongs to a namespace and an id, and outlives any one invocation. Every read and write is
journaled, so a replay sees what the first run saw. `compact` calls `summarize(old_summary, old_messages)`
as a step of its own when there are more than `max_messages`. With `session=`, `run_agent` puts the
summary and the history after your system messages and saves the new turns. Outside a handler:
`rt.session_history`, `rt.sessions`, `rt.append_to_session`, `rt.erase_session`, `GET /v1/sessions`,
`DELETE /v1/sessions/{id}`, `vsrt session`. Erasure by key (`rt.erase`) is separate; erase a user's
sessions with `erase_session`. Messages are encrypted like other stored data when encryption is on.

### Search

```python
inv = await rt.submit(handler, data, tags={"customer": "acme", "case": "C-100"})
await ctx.tag("stage", "review")                       # from inside a handler; calls it makes carry the tags
await rt.list(tags={"customer": "acme"})               # exact value; "*" for any value
await rt.list(q="C-100")                               # id, key, handler, service or a tag value
```

Over HTTP: `?tag=customer:acme&tag=case` and `?q=` on `/v1/invocations`, `POST /v1/invoke/...?tag=name:value`,
`PUT /v1/invocations/{id}/tags`, `GET /v1/tags`. The console has a search box and clickable tags;
`vsrt ls --tag customer:acme -q C-100`. Up to 20 tags; a name is 1-40 letters, digits, `_`, `.` or `-`;
a value 1-200 characters. **Tags are not encrypted**, so that they can be searched: keep secrets out of them.

### Budgets

```python
await rt.set_budget("namespace:acme", tokens=2_000_000, cost=150.0, period="month")
await rt.set_budget("tenant:*", cost=20.0, period="day")          # every scope starting "tenant:"
inv = await rt.submit(handler, data, budget={"tokens": 50_000})    # this invocation only
```

Model calls report their use with `ctx.record_usage` (the built-in agent loop and adapters do);
`Runtime(prices={...})` turns tokens into cost. Use is counted by hour for every namespace (always) and every limit
scope the invocation names. When a run has reached a budget it **pauses at its next step**, with the reason and an
alert to your alert addresses; raise the budget (`rt.set_budget`, `rt.set_invocation_budget`, the console's
**Budgets** page, `vsrt budget-set`) and resume it. A step already running is not interrupted, so a run may
overshoot by one step. Periods are hour, day, week, month (UTC) or total. `rt.budgets()` and `rt.usage()` report.

### MCP

```python
rt.expose_mcp(lookup_customer, description="Find a customer", input_schema={...})   # served at POST /mcp
```

The HTTP application serves the tools at `/mcp` (Streamable HTTP, JSON replies, no streams), behind the
same tokens: the operator role is needed. A call starts an invocation (tagged `source:mcp`) and waits up to
25 seconds; if it takes longer the reply names the invocation and the tool `vsrt_get_result` collects it.

```python
from vsruntime.mcp import MCPClient
docs = MCPClient("https://tools.example.com/mcp", headers={"Authorization": "Bearer ..."})
local = MCPClient(command=["python", "server.py"])                 # a program on standard input and output

specs = await ctx.step("tool list", docs.tools)                    # recorded once
row = await docs.call_step(ctx, "lookup", {"id": 7}, at_most_once=True)     # a durable step: mcp:<server>:<tool>
out = await run_agent(ctx, model=model, tools=docs.as_tools(specs, needs_approval=["delete_record"]), messages=[...])
```

Servers that need to call back (sampling, elicitation) or push notifications are not supported.

### Event sinks

```python
from vsruntime.sinks import WebhookSink, SqsSink, EventBridgeSink, KafkaSink, PubSubSink, EventHubsSink
rt.sink(WebhookSink("https://example.com/hooks/runs", secret="..."), kinds=["completed", "failed"])
rt.sink(KafkaSink(producer, "runs"), namespaces=["prod"], include_result=False)
```

Each event is a CloudEvents 1.0 document (`vsrt.invocation.completed`, `.failed`, `.cancelled`, `.paused`) with the
invocation, namespace, tags, status and, unless left out, the result. The webhook sink signs the body with
`X-VSRT-Signature: sha256=<hmac>`. Delivery is at least once: the event is written with the end of the invocation
and sent by a worker, retried after a failure, and its `id` is the same on every attempt so the receiver can drop a
repeat. FIFO queues get the id as the deduplication id and the invocation as the group. Set the same sinks on
every process that runs a worker. A killed invocation sends no event.

More sources:

```python
from vsruntime.sources import consume_pubsub, consume_eventhubs, eventbridge, consume_outbox
await consume_pubsub(rt, "projects/p/subscriptions/s", on_message)       # acknowledged after the invocation is stored
await consume_eventhubs(rt, eventhub_client, on_event)                    # checkpoint after it is stored
eventbridge(rt, "bridge", on_event, api_key=KEY)                           # POST /v1/events/bridge, from an API destination
await consume_outbox(rt, lambda: sqlite3.connect("app.db"), on_row, table="outbox")
```

For changes in a database, write a row to an *outbox table* in the same transaction as the change and let
`consume_outbox` turn rows into invocations (the row id is the idempotency key); for the database's own log use Debezium
into Kafka and `consume_kafka`.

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
lose only the resume in the middle of a run.

[docs/frameworks.md](docs/frameworks.md) has a worked recipe, an example that
runs with no key and tests for each of **LangGraph**, **OpenAI Agents SDK**,
**Microsoft Agent Framework** and **Claude Agent SDK**, with what was checked
and what each one cannot do. Two of the frameworks turn a tool's exception
into a message for the model. The runtime does not let that hide a
cancellation: the invocation ends as cancelled whatever the framework did
with the error. With the Claude Agent SDK the whole query is one step, and
each of your tools it calls is remembered inside that step.

## Streaming

`ctx.emit` sends something to whoever is watching an invocation, at once:

```python
@agents.handler()
async def answer(ctx, question):
    async def ask():
        async with client.messages.stream(...) as stream:
            async for text in stream.text_stream:
                ctx.emit({"type": "text", "text": text})
            return (await stream.get_final_message()).content[0].text
    return await ctx.step("ask", ask)
```

```python
async for event in rt.stream(invocation_id):       # ends when the invocation ends
    print(event["data"])
```

Over HTTP it is server-sent events: `GET /v1/invocations/{id}/stream`, with
`Last-Event-ID` or `?after=` to carry on after a dropped connection.
`vsrt tail <id>` prints it. The console shows it on the invocation's page.

`run_agent(..., stream=True)` does this for you: it emits the model's text, each
tool call and each tool result. Every adapter passes the text on piece by
piece as the model writes it: Claude, OpenAI Chat, OpenAI Responses and
Gemini when given an async client, Bedrock through `converse_stream`. With a
blocking client, or `bedrock_converse(..., streaming=False)`, each turn's
text is emitted whole.

A stream is a live view, not part of the journal. A step that is tried again
sends its events again, marked with the step's name and the number of the try
(`event["step"]`, `event["attempt"]`), so a watcher can drop the earlier ones.
Events are kept with the invocation and removed with it.

## Schedules

```python
await rt.schedule("morning-report", report, cron="0 7 * * mon-fri", tz="Europe/London")
await rt.schedule("sweep", sweep, every=300, overlap="skip")
```

Call it when your application starts. A schedule is kept by name, so asking
again changes it and never doubles it. Each due time starts the handler once,
however many workers are running. Times missed while nothing was running are
not made up: the handler runs once, then the schedule carries on from now.
`overlap="skip"` leaves a time out if the last run has not ended. Cron lines
have five fields, with names, ranges, lists and steps, in the time zone you
give (UTC if none). `vsrt schedules`, `schedule-set`, `schedule-pause`,
`schedule-resume` and `schedule-rm`, the HTTP API and the console manage them.

## Event sources

Each of these starts one invocation for each event and uses the event's own id
as the idempotency key, so an event delivered twice starts nothing new.

```python
from vsruntime.sources import webhook, consume_sqs, consume_kafka

# POST /v1/events/billing  with the body's HMAC-SHA256 in X-Signature
webhook(rt, "billing", on_invoice, secret=os.environ["BILLING_SECRET"], id_field="event.id", key_field="customer")

await consume_sqs(rt, queue_url, on_message)        # deleted from the queue only after the invocation is stored
await consume_kafka(rt, consumer, on_record)        # offset committed only after the invocation is stored
```

A webhook needs no token: the signature is the check (`verify=` takes your own
function for systems that sign another way). `vsrt source-sqs` and
`vsrt source-kafka` run the two consumers as processes of their own.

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

vsrt ls --namespace team-a --handler place
vsrt bulk resume --status paused --service orders --dry-run     # then without --dry-run
vsrt tail <id>                                                  # what it streams
vsrt schedule-set nightly reports.build --cron '0 2 * * *' --app app:rt
vsrt erase customers <key>                                      # everything kept for one key
vsrt alerts
vsrt keygen                                                     # a key for VSRT_ENCRYPTION_KEYS
```

`vsrt worker` stops cleanly on `SIGTERM`: it hands its work back and another
worker carries on at once. `--health-port` gives it an address for a liveness
probe, and `--namespace` ties it to some namespaces.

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
| `GET /v1/invocations/{id}/stream` | What it emits, as server-sent events. |
| `POST /v1/bulk/{resume\|pause\|cancel\|kill\|restart}?status=&service=&handler=&key=&dry_run=` | Act on everything that matches. `status` is required. |
| `GET /v1/schedules`, `PUT`/`DELETE /v1/schedules/{name}`, `POST /v1/schedules/{name}/{pause\|resume}` | Manage schedules. |
| `POST /v1/events/{source}` | A signed webhook from an outside system. |
| `GET /v1/alerts` | Alerts raised and whether they were delivered. |
| `GET /v1/state/{service}/{key}`, `DELETE` | Read a key's state; erase everything kept for the key. |
| `GET /v1/limits`, `PUT`/`DELETE /v1/limits/{scope}` | Manage limits. |
| `GET /v1/audit?target=&actor=` | Who changed what. |
| `GET /v1/whoami`, `/v1/handlers`, `/v1/counts` | The caller's name, role and namespaces; the handlers and their versions; counts by status and `due`, the number waiting for a worker now. |
| `POST /v1/worker/{register\|claim\|heartbeat\|op}` | The protocol a worker in another language speaks. Needs the `worker` role. |
| `GET /metrics`, `/health`, `/ready` | Prometheus metrics (needs a token), liveness, and whether the database answers. |

Add `?namespace=` to work in one namespace. Every `/v1` address except
`/v1/events` and `/metrics` needs `Authorization: Bearer <token>`. The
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
- **Approvals**: the inbox. Approve, reject with a comment, or hand over; deep links at `#/approvals/<id>`.
- **Budgets**: what is set and used, usage over the last day, and a form to set one (administrators).
- **Needs attention**: everything paused and everything failed, with the
  reason, and one button to resume or start again all of them; the alerts
  raised and whether each was delivered.
- **Invocations**: filter by status, service, handler, key and tag, or search; open one by
  id. With a status chosen, act on every invocation that matches: the first
  press counts them, the second does it.
- **One invocation**: what it is waiting for, its live output as it is
  streamed, input, result or error, the journal, the invocations it called.
  Pause, resume, cancel, kill, start again as new, send a signal, and decide a
  step whose outcome is unknown.
- **Schedules**: what is set, when each runs next and its last run; hold,
  resume, remove, add.
- **Start one**, **State** for a key (with erase), **Limits**, and the
  **Audit trail**.
- A **namespace** picker when the token can see more than one.

It shows only what the signed-in token's role allows. It is plain HTML, CSS
and JavaScript inside the package: no build step and no requests to anywhere
else. Its files hold no data and are served under a content policy that
allows only the page's own script and stylesheet. The token is kept for the
browser tab only. `create_app(..., console=False)` leaves it out.

## Running it for an organisation

**Namespaces.** Every invocation, key, schedule and audit entry belongs to a
namespace. The same key or idempotency key in two namespaces are two different
things, and a handler's calls stay in its own namespace.

```python
rt = Runtime(url, namespace="team-a")                 # the default for this process
await rt.submit(place, order, namespace="team-b")     # or name one each time
await rt.worker(namespaces=["team-a"]).start()        # a worker that only takes one team's work
```

Each namespace also gets a limit scope, `namespace:<name>`, so
`vsrt limit-set 'namespace:*' --max-concurrent 50` stops one team from taking
every worker. Namespaces separate teams that share a deployment. They share
one database and one set of handlers: for tenants that must not share
hardware, run a deployment for each.

**Access.** Give each person or system its own token and role in a file:

```json
{"tokens": [
  {"name": "dashboard",  "role": "viewer",   "sha256": "<sha-256 of the token, in hex>"},
  {"name": "team-a-ops", "role": "operator", "sha256": "...", "namespaces": ["team-a"]},
  {"name": "platform",   "role": "admin",    "sha256": "..."},
  {"name": "ts-workers", "role": "worker",   "sha256": "..."}
]}
```

```
vsrt serve app:rt --tokens-file tokens.json      # or VSRT_API_TOKENS_FILE
```

| Role | Can |
|---|---|
| `viewer` | Read invocations, journals, state, counts, schedules, alerts, limits and metrics. |
| `operator` | Also start invocations and act on them, one or many: signal, pause, resume, cancel, kill, restart, decide a step, settle a callback or promise, hold a schedule. |
| `admin` | Also change limits and schedules, erase a key, and read the audit trail. |
| `worker` | Only the worker protocol, for workers in another language. |

A token with `namespaces` sees and changes only those: another namespace's
invocation does not exist for it, and it cannot read limits or metrics, which
cover everyone. With `sha256` the file holds no secret; `"token": "..."` is
accepted too, and must be at least 16 characters. A single `--token` is one
admin.

**Encryption.** With keys set, inputs, results, errors, journal entries,
signals, state, promises and streamed events are encrypted with AES-256-GCM
before they reach the database, and a reader of the database or its backups
sees none of them.

```
pip install "vs-agent-runtime[crypto]"
export VSRT_ENCRYPTION_KEYS="$(vsrt keygen)"          # name:base64; several, comma-separated: the first writes, all read
```

```python
from vsruntime.crypto import Encryption, EnvelopeKeys, aws_kms
rt = Runtime(url, encryption=Encryption(aws_kms("alias/vsrt")))      # or VSRT_KMS_KEY_ID
rt = Runtime(url, encryption=Encryption(EnvelopeKeys(wrap, unwrap))) # any KMS: two functions
```

With a KMS, the runtime asks it for a data key, keeps the wrapped copy beside
what it encrypts, and never stores the key itself. To rotate, put a new key
first and keep the old ones for reading. Every process that touches the
database needs the keys, the `vsrt` command line included. What stays
readable, because the runtime finds work by it: service and handler names,
keys, idempotency keys, headers, statuses, times, limit scopes and the audit
trail. Do not put secrets in those.

**Audit.** Every change is recorded with who made it, their role, the action,
what it was done to and its namespace, whichever way it was made: the HTTP API
(the token's name), the command line (`cli:<user>`) or Python
(`python:<user>@<host>`, or the name you set):

```python
from vsruntime import acting_as
with acting_as("billing-service"):
    await rt.cancel(invocation_id)
```

Pause, resume, cancel, kill, restart, bulk actions, deciding a step, limits,
schedules, purges and erasure are always recorded. Starts and signals are
recorded when someone is named (always over HTTP and the command line), so a
service that starts a million invocations in Python does not write a million
entries unless you ask. Refused and failed calls record nothing. Read the
trail with `GET /v1/audit`, `vsrt audit` or the console; trim it with
`vsrt purge-audit --older-than <days>`.

**Retention and erasure.** Say how long an ended invocation is kept:

```python
rt = Runtime(url, retention=30 * 86400)                    # the default for everything
@svc.handler(retention=7 * 86400)                          # for one handler
await rt.submit(place, order, retention=3600)              # for one invocation
```

Workers remove what is past its time, in batches, with its journal, signals
and streamed events. With none set, ended invocations stay until
`vsrt purge --older-than <days>`. Entity state and workflow promises are kept
either way, since they belong to the key. To delete a person's data,
`await rt.erase("customers", key)` (or `vsrt erase`, `DELETE /v1/state/...`,
the console) removes everything kept for one key: its ended invocations, their
journals, its state and its promises. It refuses while an invocation for the
key is still going.

**Tracing and cost.** With `opentelemetry-api` installed (`[otel]`) and a
tracer provider set up as in any application, each run of an invocation is a
span and each try of a step a span under it. An invocation and everything it
calls share one trace, across parks, retries, workers and days, and join the
trace of whatever started them. The trace context travels in the invocation's
headers.

```python
rt = Runtime(url, prices={"claude-opus-5-5": (5.00, 25.00)})   # per million tokens: input, output

await ctx.step("ask", ask)       # inside ask: ctx.record_usage(model, input_tokens=..., output_tokens=...)
```

`record_usage` puts the counts on the step's span (`gen_ai.usage.input_tokens`,
`gen_ai.usage.output_tokens`, `vsrt.cost`) and in the worker's metrics.
`run_agent` calls it for every model call.

**Alerts.** Tell an address when an invocation fails for good or stops for a
person to decide:

```
export VSRT_ALERT_SLACK_WEBHOOK=https://hooks.slack.com/services/...
export VSRT_ALERT_WEBHOOK=https://ops.example.com/vsrt        # JSON: kind, invocation_id, namespace, service, handler, reason, at, url
export VSRT_PUBLIC_URL=https://runs.example.com               # so the alert links to the console
```

or `rt.alert_to(url, kinds=("paused",), format="slack", namespaces=["team-a"])`.
The alert is written in the same transaction as the change and sent by a
worker. One that cannot be delivered is tried again with growing gaps (eight
tries, about two hours), and only to the address that failed. A pause an
operator asked for sends nothing. The console's **Needs attention** page lists
them with or without an address.

**Monitoring.** `/metrics` gives invocations by status
(`vsrt_invocations{status=}`), the number waiting for a worker now
(`vsrt_invocations_due`), what the server's own worker has claimed, completed,
failed, retried, parked and had taken over, and the tokens and cost it has
recorded (`vsrt_worker_total{what="tokens_in"}`, `vsrt_worker_cost_total`).
`/ready` answers 503 when the database cannot be reached.

**Database.** Use PostgreSQL. Each process holds at most `pool_size`
connections (default 10; `Runtime(url, pool_size=...)` or `VSRT_POOL_SIZE`),
so `processes x pool_size` must stay under the server's connection limit, or
sit behind a pooler. The tables are created and upgraded by the first process
that opens them, under a lock; a process older than the tables refuses to
start. Back up the database as you would any other: it is the whole state.

**Deploying.** [docs/deploy.md](docs/deploy.md) covers the container image,
the Helm chart (API and worker Deployments, probes, disruption budgets,
ingress), autoscaling workers on the number of invocations waiting (KEDA on
`due`), stopping pods, and the upgrade path release by release. Read
[Changing code that is in flight](#changing-code-that-is-in-flight) before a
release that changes a handler.

## Other languages

[`sdk/typescript`](sdk/typescript/README.md) is a TypeScript SDK with no
dependencies. Its `Worker` runs handlers written in TypeScript: it takes work
from `vsrt serve`, replays each invocation's journal and writes every new step
back, so a TypeScript handler is durable in the same way as a Python one.

```ts
import { Worker } from "vs-agent-runtime";

const worker = new Worker({ url: "https://runs.example.com", token: process.env.VSRT_TOKEN });
worker.service("orders").handler("place", async (ctx, order) => {
  const receipt = await ctx.step("charge", () => charge(order));
  const stock = await ctx.call("inventory", "reserve", order);      // a handler written in Python
  const approval = await ctx.waitSignal("approved", { timeout: 7 * 24 * 3600 });
  await ctx.sleep(60);
  return { receipt, stock, by: approval.by };
});
await worker.start();
```

It has what the Python context has: steps with retries, timeouts and
`atMostOnce`, steps side by side (`Promise.all`), timers, signals, callbacks,
`waitAny` and `waitAll`, call, spawn, send and attach, entities with state,
workflows with promises, several versions of a handler side by side,
`ctx.patched`, replay-safe `random`, `uuid` and `now`, streaming,
cancellation with clean-up, and pause. It does not have tracing spans,
`record_usage`, `memo`, or the agent loop and model adapters; see its README.
It is not on npm yet: the name `vs-agent-runtime` is free and a release
workflow is ready, but publishing needs the owner's npm account (see
[Releasing](CONTRIBUTING.md#releasing)). Until then build it from this
repository. The worker protocol is four HTTP calls (`/v1/worker/...`), so
another language can follow the same pattern.

## Scale

Every operation an invocation performs is one database transaction, so the
database sets the ceiling. `benchmarks/load.py` starts invocations that each
run three steps and call a second handler, runs them on several worker
processes, and then checks that every result is right and every step ran
exactly once.

| Database | Run | Result |
|---|---|---|
| PostgreSQL 17 in a container limited to 384 MB, on a laptop | 20,000 invocations, 40,000 steps, 4 worker processes | 23.9 s: about 840 invocations and 1,700 steps a second. None wrong, none run twice. |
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

- **Single sign-on.** Access is by token and role. There is no OIDC or SAML
  sign-in for the console; put it behind your own proxy if you need one.
- **Hard separation between tenants.** Namespaces keep teams apart in the API,
  the console and the workers, but they share one database, and code with the
  database address can read every namespace. Run a deployment for each tenant
  that must be isolated.
- **Search inside encrypted values.** With encryption on, the database cannot
  filter by what is inside an input or a result. Keys, names and statuses stay
  searchable.
- **Other languages beyond TypeScript.** In the TypeScript SDK: tracing
  spans, `record_usage`, `memo` and the agent loop are Python only, and so are
  sagas, `continue_as_new`, approvals, sessions, tags and budgets: a TypeScript
  handler cannot use them yet.
- **Search inside inputs and results** (tags and the `q` search cover ids, keys,
  handlers and tag values only).
- **Chat-tool decisions beyond Slack.** Teams cards open the console; Slack buttons need
  a Slack app set up by you. Single sign-on for the console is not built.
- **MCP features beyond tools.** Resources, prompts, sampling and streamed replies.
- **Replay of the model calls inside a Claude Agent SDK query.** Its loop
  runs in another program. A query that is tried again asks the model again;
  your own tools it calls are remembered and not repeated, but the tools
  built into that program are not. See [docs/frameworks.md](docs/frameworks.md).
- **Its own storage, sharding or more than one region.** One database holds
  everything; see [Scale](#scale).
- **The TypeScript SDK on npm.** The Python package is on PyPI and the
  container image on ghcr; the TypeScript SDK is built and checked in CI, and
  publishing it needs the repository owner's npm account
  (see [Releasing](CONTRIBUTING.md#releasing)).

Not exercised against the real thing: SQS, SNS, EventBridge, Kafka, Pub/Sub,
Event Hubs, Slack and AWS KMS were tested with stand-in clients and servers, the chart was rendered and validated but not installed on a
cluster, and the model adapters and framework recipes were run against local
stand-ins, not the providers.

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
store, a new deployment beside in-flight invocations, an upgrade of tables
made by an earlier version, a schedule fired once with three workers racing
for it, a worker stopped with `SIGTERM`, and a TypeScript worker killed in the
middle of an invocation and replaced. Parts of it skip when something is
missing: the TypeScript test needs Node 22.18 or newer, the tracing test the
OpenTelemetry SDK, the adapter and framework tests their packages. The console
was checked by driving it in a headless browser, which is not part of the
suite. The model adapters are tested by driving the providers' real SDKs
against a local stand-in server; they have not been run against the providers
themselves.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
