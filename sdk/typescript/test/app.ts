// A worker used by the Python test suite (tests/test_typescript.py). Run with Node 22.18 or newer:
//   VSRT_URL=http://127.0.0.1:8080 VSRT_TOKEN=... node test/app.ts
import { appendFileSync } from "node:fs";
import { Cancelled, Client, TerminalError, Worker } from "../src/index.ts";

const client = new Client({ url: process.env.VSRT_URL!, token: process.env.VSRT_TOKEN });
const worker = new Worker(client, { pollInterval: 0.05, lease: 1, inlineWait: 0.05, stepRetry: { initialDelay: 0.01 } });
const mark = (line: string) => appendFileSync(process.env.MARKS!, line + "\n");
let flaky = 0;

worker.service("ts")
  .handler("place", async (ctx, order: { id: number; amount: number }) => {
    const receipt = await ctx.step("charge", () => { mark(`charge ${order.id}`); return { receipt: `r-${order.id}` }; });
    const doubled = await ctx.call<number>("py", "double", order.amount);          // a handler written in Python
    await ctx.step("words", async () => { for (const w of ["on", "its", "way"]) ctx.emit({ text: w }); });
    const approval = await ctx.waitSignal<{ by: string }>("approved", { timeout: 30 });
    await ctx.sleep(0.2);
    return { ...receipt, doubled, by: approval.by, namespace: ctx.namespace, tenant: ctx.headers.tenant ?? null };
  })
  .handler("echo", async (_ctx, input) => ({ echoed: input }))
  .handler("flaky", async (ctx) => ctx.step("sometimes", () => { if (++flaky < 3) throw new Error("not yet"); return flaky; }))
  .handler("refuse", async () => { throw new TerminalError("the card was declined", "declined"); })
  .handler("gives_up", async () => { throw new Error("always broken"); }, { retry: { maxAttempts: 2, initialDelay: 0.01 } })
  .handler("slow_wait", async (ctx) => {
    try { await ctx.waitSignal("never"); }
    catch (e) {
      if (e instanceof Cancelled) await ctx.step("undo", () => { mark("undone"); return true; });
      throw e;
    }
  })
  .handler("times_out", async (ctx) => {
    try { await ctx.waitSignal("never", { timeout: 0.1 }); return "got it"; }
    catch (e) { if (e instanceof TerminalError && e.code === "timeout") return "timed out"; throw e; }
  })
  .handler("fan", async (ctx, n: number) => {
    const id = await ctx.send("ts", "echo", n, { delay: 0.05 });
    return { sent: id, sum: (await ctx.call<number>("py", "double", n)) + (await ctx.call<any>("ts", "echo", n)).echoed };
  });

const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));
const V = process.env.APP_V ?? "1";

worker.service("ts2")
  // Three steps started together run at the same time and are read back in the same order on a replay.
  .handler("parallel", async (ctx) => {
    const got = await Promise.all(["a", "b", "c"].map((n) => ctx.step(`p-${n}`, async () => {
      mark(`p start ${n}`); await pause(150); mark(`p end ${n}`); return n.toUpperCase();
    })));
    await ctx.sleep(0.2);                          // parks; the handler then runs again from the top
    return got;
  })
  .handler("race", async (ctx) => {
    const late = await ctx.timer(30, "deadline");
    const go = await ctx.signalFuture<string>("go");
    const first = await ctx.waitAny(late, go);
    return { first, said: first === 1 ? await go.result() : null };
  })
  .handler("gather", async (ctx, n: number) => {
    const a = await ctx.spawn<number>("py", "double", n);
    const b = await ctx.spawn<{ echoed: number }>("ts", "echo", n);
    const [doubled, echo] = await ctx.waitAll<any>(a, b);
    return { doubled, echoed: echo.echoed };
  })
  .handler("approval", async (ctx) => {
    const cb = ctx.callback<{ ok: boolean }>();
    await ctx.step("tell", () => { mark(`callback ${cb.id}`); return null; });
    try { return await cb.result(30); }
    catch (e) { if (e instanceof TerminalError && e.code === "rejected") return { ok: false, why: e.message }; throw e; }
  })
  .handler("answer", async (ctx, id: string) => { await ctx.resolveCallback(id, { ok: true, by: "ts" }); return "answered"; })
  .handler("follow", async (ctx, id: string) => (await ctx.attach(id)).result())
  .handler("patchy", async (ctx) => {
    const out = [await ctx.step("old", () => "old")];
    if (await ctx.patched("extra-check")) out.push(await ctx.step("new", () => "new"));
    await ctx.sleep(0.2);
    return out;
  })
  .handler("ids", async (ctx) => {
    const id = ctx.uuid(), n = ctx.random(), at = await ctx.now();
    mark(`ids ${id} ${n} ${at}`);
    await ctx.sleep(0.2);
    return id;
  })
  .handler("too_slow", async (ctx) => ctx.step("slow", () => pause(2000), { timeout: 0.05, retry: { maxAttempts: 1 } }))
  .handler("needs_a_person", async () => { throw new Error("broken"); },
    { retry: { maxAttempts: 1 }, onExhausted: "pause" });

// Two versions of one handler. An invocation finishes on the version it started on.
const v1 = async (ctx: any) => { await ctx.step("first", () => 1); await ctx.waitSignal("go"); return "v1"; };
const v2 = async (ctx: any) => { await ctx.step("checked", () => 2); await ctx.waitSignal("go"); return "v2"; };
if (V === "1") worker.service("tsv").handler("job", v1, { version: "1" });
else worker.service("tsv").handler("job", v1, { version: "1", current: false }).handler("job", v2, { version: "2" });

worker.workflow("tsflow")
  .run(async (ctx, order: { amount: number }) => {
    await ctx.state.set("status", "waiting for payment");
    const paid = await ctx.promise<{ ref: string }>("paid");
    await ctx.state.set("status", "paid");
    return { key: ctx.key, amount: order.amount, ref: paid.ref };
  })
  .handler("pay", async (ctx, ref: string) => { await ctx.resolvePromise("paid", { ref }); return "ok"; })
  .handler("peek", async (ctx) => ({ paid: await ctx.peekPromise("paid"), status: await ctx.state.get("status") }));

worker.entity("tscart")
  .handler("add", async (ctx, item: string) => {
    const items = (await ctx.state.get<string[]>("items", [])) ?? [];
    await ctx.state.set("items", [...items, item]);
    return { key: ctx.key, size: items.length + 1, names: await ctx.state.keys() };
  })
  .handler("size", async (ctx) => ((await ctx.state.get<string[]>("items", [])) ?? []).length, { shared: true });

await worker.start();
console.log("ready");
process.on("SIGTERM", async () => { await worker.stop(2); process.exit(0); });
