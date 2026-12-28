// Drives the HTTP client from TypeScript; prints one JSON line for the Python test to check.
import { ApiError, Client } from "../src/index.ts";

const client = new Client({ url: process.env.VSRT_URL!, token: process.env.VSRT_TOKEN, namespace: "team-ts" });
const started = await client.submit("ts", "place", { id: 7, amount: 21 }, { idempotencyKey: "order-7" });
const again = await client.submit("ts", "place", { id: 7, amount: 21 }, { idempotencyKey: "order-7" });
const words: string[] = [];
const watching = (async () => { for await (const e of client.stream(started.id)) words.push(e.data.text); })();
for (;;) {
  const inv = await client.get(started.id);
  if (inv.status === "suspended") break;
  await new Promise((r) => setTimeout(r, 30));
}
await client.signal(started.id, "approved", { by: "kim" });
const result = await client.result(started.id, 20);
await watching;
let refused = "";
try { await client.result((await client.submit("ts", "refuse")).id, 20); } catch (e) { refused = (e as any).data.error.code; }
let missing = 0;
try { await client.get("nope"); } catch (e) { missing = (e as ApiError).status; }
const cart = await client.submit("tscart", "add", "plum", { key: "sam", wait: 10 });
console.log(JSON.stringify({ same: started.id === again.id, result, words, refused, missing, cart: cart.result,
                             state: (await client.state("tscart", "sam")).state, ns: started.namespace }));
