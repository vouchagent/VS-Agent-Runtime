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
