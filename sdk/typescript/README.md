# VS Agent Runtime: TypeScript SDK

A client for the runtime's HTTP API, and a worker that runs durable handlers
written in TypeScript. No dependencies. Needs `fetch`: Node 20 or newer, Deno
or Bun.

It is not on npm yet (publishing needs the repository owner's npm account;
see "Releasing" in CONTRIBUTING.md). Build it from this directory:

```
npm install        # only the TypeScript compiler
npm run build      # writes dist/
```

Node 22.18 and newer can also run `src/index.ts` directly.

## A worker

The worker talks to a server started with `vsrt serve`. The server needs no
Python handlers of its own: `Runtime(url)` in an otherwise empty module is
enough.

```ts
import { Worker, TerminalError } from "vs-agent-runtime";

const worker = new Worker({ url: "https://runs.example.com", token: process.env.VSRT_TOKEN });

worker.service("orders").handler("place", async (ctx, order: { id: number }) => {
  const receipt = await ctx.step("charge", () => charge(order));          // runs once, even across crashes
  const stock = await ctx.call("inventory", "reserve", order);            // any handler, in any language
  const approval = await ctx.waitSignal<{ by: string }>("approved", { timeout: 7 * 24 * 3600 });
  await ctx.sleep(3 * 24 * 3600);                                         // holds no worker
  return { receipt, stock, by: approval.by };
});

worker.entity("cart")
  .handler("add", async (ctx, item: string) => {
    const items = (await ctx.state.get<string[]>("items", [])) ?? [];
    await ctx.state.set("items", [...items, item]);
    return items.length + 1;
  })
  .handler("size", async (ctx) => ((await ctx.state.get<string[]>("items")) ?? []).length, { shared: true });

await worker.start();
process.on("SIGTERM", async () => { await worker.stop(); process.exit(0); });
```

Give the worker a token with the `worker` role. Such a token can take and
record work and nothing else.

The rules are the same as in Python: put every outside effect, and anything
that is not the same on every run, in a step; keep the order of operations the
same on every run; `await` every operation on `ctx`. Values that cross a step,
a call or a signal must be JSON data.

| | |
|---|---|
| `ctx.step(name, fn, { retry, atMostOnce, timeout })` | Run once and remember the result. Tried again on failure; a `TerminalError` is not retried. With `atMostOnce`, a step whose outcome is unknown pauses the invocation for a person to decide. |
| `Promise.all([ctx.step(...), ctx.step(...)])` | Steps side by side. Their places in the journal are fixed in the order they were started. |
| `ctx.sleep(seconds)`, `ctx.timer(seconds)` | A durable timer; `timer` gives a future. |
| `ctx.waitSignal(name, { timeout })`, `ctx.signalFuture(name)` | Wait for a signal; throws `WaitTimeout`. |
| `ctx.callback()` | A one-time address (`cb.id`) for an outside system or a person; `await cb.result(timeout)`. Answered with `resolveCallback` / `rejectCallback` on a context or a client, or over HTTP. |
| `ctx.waitAny(...futures)`, `ctx.waitAll(...futures)` | The position of the first to settle; the results of all. |
| `ctx.call(service, handler, input, { key, idempotencyKey })` | Call another handler and wait. |
| `ctx.spawn(...)`, `ctx.attach(invocationId)` | A handle on a call you started, or on an invocation that exists; `await handle.result()`. |
| `ctx.send(service, handler, input, { delay })` | Start another handler without waiting; gives its id. |
| `ctx.signal(invocationId, name, payload)` | Send a signal to another invocation, once. |
| `ctx.state.get / set / delete / clear / keys` | State of the key, in entity and workflow handlers. |
| `ctx.promise(name)`, `ctx.promiseFuture(name)`, `ctx.resolvePromise`, `ctx.rejectPromise`, `ctx.peekPromise` | Named promises of a workflow key. The first answer wins. |
| `ctx.patched(name)` | Guard a code change so invocations in flight keep their old path. |
| `ctx.random()`, `ctx.uuid()`, `ctx.now()` | The same on every replay. |
| `ctx.emit(data)` | Partial output for whoever is watching. |
| `ctx.key`, `ctx.namespace`, `ctx.headers`, `ctx.invocationId`, `ctx.attempt`, `ctx.version`, `ctx.replaying`, `ctx.cancelled` | |

A future (`Timer`, `SignalFuture`, `Handle`, `PromiseFuture`) is not itself
awaitable: `await` the function that makes it, then `await future.result()`,
or give several to `waitAny` / `waitAll`.

```ts
worker.workflow("order")                       // runs once for each key
  .run(async (ctx, order) => {
    const late = await ctx.timer(24 * 3600);
    const paid = await ctx.promiseFuture<{ ref: string }>("paid");
    if ((await ctx.waitAny(late, paid)) === 0) throw new TerminalError("not paid in time");
    const [a, b] = await Promise.all([ctx.step("pack", pack), ctx.step("label", label)]);
    return { ref: (await paid.result()).ref, a, b };
  })
  .handler("pay", async (ctx, ref: string) => ctx.resolvePromise("paid", { ref }));
```

Cancellation raises `Cancelled` at the next operation; catch it to undo work in
further steps, then rethrow. The worker uses control-flow errors of its own to
park and retry: in a `catch`, rethrow anything you did not expect.

### Changing code that is in flight

Register the old code beside the new. An invocation finishes on the version
it started on; new ones start on the current version.

```ts
worker.service("orders")
  .handler("place", placeV1, { version: "1", current: false })
  .handler("place", placeV2, { version: "2" });
```

An invocation pinned to a version no worker has waits until one does. If the
handler asks for something other than what its journal recorded, the
invocation fails with `non_deterministic` rather than guess. For a small
change, `if (await ctx.patched("name")) { ... }` keeps one handler.

Other handler options: `retry`, `shared`, `retention`, and
`onExhausted: "pause"` to pause for a person when the retries run out.

### What it does not have

Compared with Python: tracing spans, `record_usage`, `memo` (parts of a step
remembered across its tries), the `durable_step` decorator, and the agent
loop with its model adapters. Schedules, alerts and upkeep are run by Python
workers or by `vsrt serve --worker`: keep one running.

## A client

```ts
import { Client } from "vs-agent-runtime";

const client = new Client({ url, token, namespace: "team-a" });
const started = await client.submit("orders", "place", { id: 42 }, { idempotencyKey: "order-42" });
for await (const event of client.stream(started.id)) console.log(event.data);
await client.signal(started.id, "approved", { by: "sam" });
const result = await client.result(started.id, 60);
```

Also `get`, `journal`, `cancel`, `kill`, `pause`, `resume`, `restart`, `state`,
`resolveCallback`, `rejectCallback`, `resolvePromise`, `rejectPromise`, and
`request` for anything else in the API.

## Tests

`tests/test_typescript.py` in the repository root starts a real server, runs
`test/app.ts` as a worker process with Node, kills it in the middle of an
invocation, starts another and checks that the step ran once; it also covers
retries, failures, cancellation with clean-up, entities, calls in both
directions between Python and TypeScript, steps side by side, `waitAny` and
`waitAll`, callbacks, attach, a workflow and its promises, two versions of a
handler across a restart, `patched`, replay-safe ids, a step timeout, pause
when retries run out, and the client in `test/client.ts`.
