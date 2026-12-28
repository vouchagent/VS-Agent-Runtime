/**
 * VS Agent Runtime for TypeScript.
 *
 * `Client` starts, watches and answers invocations over the HTTP API.
 * `Worker` runs durable handlers written in TypeScript: it takes work from the
 * runtime's server, replays each invocation's journal, and writes every new
 * step back, so a handler here is durable in the same way as one in Python,
 * and the two can call each other by name.
 *
 * No dependencies. Needs `fetch` (Node 20 or newer, Deno, Bun).
 */

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** A failure that must not be retried. */
export class TerminalError extends Error {
  code: string;
  data: unknown;
  constructor(message: string, code = "terminal", data: unknown = null) {
    super(message);
    this.name = "TerminalError";
    this.code = code;
    this.data = data;
  }
  toJSON(): { code: string; message: string; data: unknown } {
    return { code: this.code, message: this.message, data: this.data };
  }
}
/** Raised in a handler when the invocation is cancelled. Catch it to undo work, then rethrow. */
export class Cancelled extends TerminalError {
  constructor(message = "invocation cancelled") { super(message, "cancelled"); this.name = "Cancelled"; }
}
/** Raised by `waitSignal` when its time limit runs out. */
export class WaitTimeout extends TerminalError {
  constructor(message: string) { super(message, "timeout"); this.name = "WaitTimeout"; }
}
/** Thrown when the handler's code asks for something other than what the journal recorded. */
export class NonDeterminismError extends Error {
  constructor(message: string) { super(message); this.name = "NonDeterminismError"; }
}
/** An error answer from the server. */
export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) { super(message); this.name = "ApiError"; this.status = status; }
}

function fromJson(doc: any): TerminalError {
  const code = doc?.code ?? "terminal";
  const message = doc?.message ?? "";
  if (code === "cancelled") return new Cancelled(message);
  if (code === "timeout") return new WaitTimeout(message);
  return new TerminalError(message, code, doc?.data ?? null);
}

// Control flow inside the worker. Handlers must not catch these: rethrow anything that is not yours.
class Suspend extends Error {}
class RetryLater extends Error {
  delay: number;
  constructor(delay: number, message: string) { super(message); this.delay = delay; }
}
class Paused extends Error {
  stored: boolean;
  constructor(reason: string, stored: boolean) { super(reason); this.stored = stored; }
}
class LeaseLost extends Error {}
const isControl = (e: unknown) => e instanceof Suspend || e instanceof RetryLater || e instanceof Paused || e instanceof LeaseLost;
const terminal = (status: string) => ["completed", "failed", "cancelled", "killed"].includes(status);

/** Random numbers that come out the same on every replay: seeded from the invocation's id. */
function seeded(text: string): () => number {
  let a = 2166136261;
  for (let i = 0; i < text.length; i++) a = Math.imul(a ^ text.charCodeAt(i), 16777619);
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export interface RetryPolicy { maxAttempts?: number; initialDelay?: number; factor?: number; maxDelay?: number }
const STEP_RETRY = { maxAttempts: 5, initialDelay: 0.5, factor: 2, maxDelay: 30 };
const RUN_RETRY = { maxAttempts: 10, initialDelay: 1, factor: 2, maxDelay: 60 };
const delayOf = (p: Required<RetryPolicy>, failures: number) =>
  Math.min(p.maxDelay, p.initialDelay * Math.pow(p.factor, Math.max(0, failures - 1)));
const sleepMs = (ms: number) => new Promise<void>((r) => setTimeout(r, Math.max(0, ms)));
const plain = (value: unknown, what: string): any => {
  try { return value === undefined ? null : JSON.parse(JSON.stringify(value)); }
  catch (e) { throw new TerminalError(`${what} is not JSON data: ${e}`, "not_json"); }
};

export interface ClientOptions { url: string; token?: string; namespace?: string }
export interface StartOptions { key?: string; idempotencyKey?: string; delay?: number; limits?: string[]; wait?: number }
export interface Invocation {
  id: string; namespace: string; service: string; handler: string; key: string | null; status: string;
  input: any; result: any; error: any; [field: string]: any;
}
export interface StreamEvent { seq: number; at: number; step: string | null; attempt: number; data: any }

/** Talks to the runtime's HTTP API. */
export class Client {
  url: string;
  token?: string;
  namespace?: string;
  constructor(options: ClientOptions) {
    this.url = options.url.replace(/\/+$/, "");
    this.token = options.token;
    this.namespace = options.namespace;
  }

  private headers(extra: Record<string, string> = {}): Record<string, string> {
    return { ...(this.token ? { Authorization: `Bearer ${this.token}` } : {}), ...extra };
  }

  private query(params: Record<string, unknown>): string {
    const q = new URLSearchParams();
    const all = { namespace: this.namespace, ...params };
    for (const [k, v] of Object.entries(all)) {
      if (v === undefined || v === null || v === "") continue;
      for (const x of Array.isArray(v) ? v : [v]) q.append(k, String(x));
    }
    const s = q.toString();
    return s ? `?${s}` : "";
  }

  async request(method: string, path: string, body?: unknown, headers: Record<string, string> = {}): Promise<any> {
    const r = await fetch(this.url + path, {
      method,
      headers: this.headers(body === undefined ? headers : { "Content-Type": "application/json", ...headers }),
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const doc: any = await r.json().catch(() => ({}));
    if (!r.ok) throw new ApiError(r.status, doc.error ?? `the server answered ${r.status}`);
    return doc;
  }

  /** Start a handler. With `wait` (seconds) the answer is the invocation as it is after waiting that long. */
  submit(service: string, handler: string, input?: unknown, o: StartOptions = {}): Promise<Invocation> {
    const path = `/v1/invoke/${encodeURIComponent(service)}/${encodeURIComponent(handler)}` +
      this.query({ key: o.key, delay: o.delay, limit: o.limits, wait: o.wait });
    return this.request("POST", path, input === undefined ? null : input,
      o.idempotencyKey ? { "Idempotency-Key": o.idempotencyKey } : {});
  }
  get(id: string, wait?: number): Promise<Invocation> {
    return this.request("GET", `/v1/invocations/${encodeURIComponent(id)}${wait ? `?wait=${wait}` : ""}`);
  }
  /** Wait for an invocation to end and give its result; throws TerminalError if it did not complete. */
  async result<T = any>(id: string, timeoutSeconds = 60): Promise<T> {
    const until = Date.now() + timeoutSeconds * 1000;
    for (;;) {
      const inv = await this.get(id, Math.max(0.1, Math.min(20, (until - Date.now()) / 1000)));
      if (inv.status === "completed") return inv.result as T;
      if (["failed", "cancelled", "killed"].includes(inv.status)) {
        throw new TerminalError(inv.error?.message ?? `invocation ended as ${inv.status}`, "invocation_failed",
          { invocation_id: id, status: inv.status, error: inv.error });
      }
      if (Date.now() >= until) throw new Error(`invocation ${id} is still ${inv.status}`);
    }
  }
  journal(id: string): Promise<{ entries: any[] }> { return this.request("GET", `/v1/invocations/${encodeURIComponent(id)}/journal`); }
  signal(id: string, name: string, payload?: unknown): Promise<{ delivered: boolean }> {
    return this.request("POST", `/v1/invocations/${encodeURIComponent(id)}/signals/${encodeURIComponent(name)}`, payload ?? null);
  }
  private act(id: string, action: string, body?: unknown) { return this.request("POST", `/v1/invocations/${encodeURIComponent(id)}/${action}`, body ?? null); }
  cancel(id: string) { return this.act(id, "cancel"); }
  kill(id: string) { return this.act(id, "kill"); }
  pause(id: string, reason?: string) { return this.act(id, "pause", { reason }); }
  resume(id: string) { return this.act(id, "resume"); }
  restart(id: string) { return this.act(id, "restart"); }
  /** Answer a callback an invocation is waiting on. */
  resolveCallback(callbackId: string, value?: unknown): Promise<{ delivered: boolean }> {
    return this.request("POST", `/v1/callbacks/${encodeURIComponent(callbackId)}/resolve`, value ?? null);
  }
  rejectCallback(callbackId: string, message = "rejected"): Promise<{ delivered: boolean }> {
    return this.request("POST", `/v1/callbacks/${encodeURIComponent(callbackId)}/reject`, { message });
  }
  private promisePath(workflow: string, key: string, name: string, action: string) {
    return `/v1/promises/${encodeURIComponent(workflow)}/${encodeURIComponent(key)}/${encodeURIComponent(name)}/${action}${this.query({})}`;
  }
  /** Settle a workflow's named promise from outside. The first answer wins. */
  resolvePromise(workflow: string, key: string, name: string, value?: unknown): Promise<{ settled: boolean }> {
    return this.request("POST", this.promisePath(workflow, key, name, "resolve"), value ?? null);
  }
  rejectPromise(workflow: string, key: string, name: string, message = "rejected"): Promise<{ settled: boolean }> {
    return this.request("POST", this.promisePath(workflow, key, name, "reject"), { message });
  }
  state(service: string, key: string): Promise<{ state: Record<string, any> }> {
    return this.request("GET", `/v1/state/${encodeURIComponent(service)}/${encodeURIComponent(key)}${this.query({})}`);
  }

  /** What an invocation sends with `emit`, as it arrives. Ends when the invocation has ended. */
  async *stream(id: string, after = 0): AsyncGenerator<StreamEvent> {
    const r = await fetch(`${this.url}/v1/invocations/${encodeURIComponent(id)}/stream?after=${after}`,
      { headers: this.headers({ Accept: "text/event-stream" }) });
    if (!r.ok || !r.body) throw new ApiError(r.status, `could not open the stream (${r.status})`);
    const reader = r.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return;
      buffer += decoder.decode(value, { stream: true });
      let cut: number;
      while ((cut = buffer.indexOf("\n\n")) >= 0) {
        const block = buffer.slice(0, cut);
        buffer = buffer.slice(cut + 2);
        if (block.startsWith("event: end")) return;
        const data = block.split("\n").find((l) => l.startsWith("data: "));
        if (data) yield JSON.parse(data.slice(6)) as StreamEvent;
      }
    }
  }
}

type Entry = { idx: number; kind: string; name: string; status: string; data: any; value: any; error: any };
export interface StepOptions { retry?: RetryPolicy; atMostOnce?: boolean; timeout?: number }
export interface CallOptions { key?: string; idempotencyKey?: string; delay?: number; limits?: string[] }
export type Handler = (ctx: Context, input: any) => Promise<unknown> | unknown;
export interface HandlerOptions {
  retry?: RetryPolicy;
  /** Entities: run beside the others of the same key, and only read state. */
  shared?: boolean;
  /** Several versions of a handler can be registered. An invocation finishes on the one it started on. */
  version?: string;
  /** False for an older version kept only so invocations already started can finish. */
  current?: boolean;
  /** Seconds an ended invocation is kept. */
  retention?: number;
  /** What to do when the retries of the invocation run out: fail it, or pause it for a person. */
  onExhausted?: "fail" | "pause";
}

/**
 * Something the invocation can wait for. `await future.result()` gives its value; give several to
 * `ctx.waitAny` or `ctx.waitAll`. (A future is not itself awaitable, so that the functions which
 * make one can hand it back.)
 */
export abstract class DurableFuture<T = any> {
  /** @internal */ readonly ctx: Context;
  readonly idx: number;
  readonly name: string;
  /** @internal */ kind = "";
  /** @internal */ constructor(ctx: Context, idx: number, name: string) { this.ctx = ctx; this.idx = idx; this.name = name; }
  /** @internal */ get entry(): Entry { return this.ctx._entry(this.idx); }
  get done(): boolean { return this.entry.status !== "pending"; }
  /** Wait for it and give its value, or throw what it failed with. */
  result(): Promise<T> { return this.ctx._await(this); }
  /** @internal */ wakeAt(): number | null { return null; }
  /** @internal */ abstract poll(): Promise<void>;
  /** @internal */ abstract value(): T;
  /** @internal */ protected checked(): Entry {
    const e = this.entry;
    if (e.status === "cancelled") { this.ctx._sawCancel(); throw new Cancelled(); }
    return e;
  }
}

export class Timer extends DurableFuture<void> {
  kind = "sleep";
  wakeAt() { return this.entry.data.wake_at as number; }
  async poll() {
    if (this.ctx._now() >= this.wakeAt()) await this.ctx._put(this.idx, this.kind, this.name, "done", { data: this.entry.data });
  }
  value() { this.checked(); }
}

export class SignalFuture<T = any> extends DurableFuture<T> {
  kind = "signal";
  wakeAt() { return (this.entry.data?.deadline ?? null) as number | null; }
  async poll() {
    const r = await this.ctx._rpc({ op: "try_signal", idx: this.idx, name: this.name, data: this.entry.data });
    if (r.entry) this.ctx._set(r.entry);
    else if (this.wakeAt() !== null && this.ctx._now() >= this.wakeAt()!) {
      await this.ctx._put(this.idx, this.kind, this.name, "done", { data: this.entry.data, value: { timeout: true } });
    }
  }
  value(): T {
    const v = this.checked().value;
    if (v.timeout) throw new WaitTimeout(`nothing arrived for '${this.name}' within the time limit`);
    if (v.error) throw fromJson(v.error);
    return v.payload as T;
  }
}

/** A wait on another invocation. */
export class Handle<T = any> extends DurableFuture<T> {
  /** @internal */ constructor(ctx: Context, idx: number, name: string, kind: string) { super(ctx, idx, name); this.kind = kind; }
  get invocationId(): string { return this.entry.data.child_id; }
  /** @internal */ get owned(): boolean { return !!this.entry.data.owned; }
  async poll() {
    const r = await this.ctx._rpc({ op: "try_child", idx: this.idx, kind: this.kind, name: this.name, data: this.entry.data });
    if (r.entry) this.ctx._set(r.entry);
  }
  value(): T {
    const e = this.checked();
    const v = e.value;
    if (v.status === "completed") return v.result as T;
    throw new TerminalError(v.error?.message ?? `invocation ${e.data.child_id} ended as ${v.status}`, "invocation_failed",
      { invocation_id: e.data.child_id, status: v.status, error: v.error });
  }
}

export class PromiseFuture<T = any> extends DurableFuture<T> {
  kind = "promise";
  async poll() {
    const r = await this.ctx._rpc({ op: "try_promise", idx: this.idx, name: this.name });
    if (r.entry) this.ctx._set(r.entry);
  }
  value(): T {
    const v = this.checked().value;
    if (v.error) throw fromJson(v.error);
    return v.value as T;
  }
}

/** A one-time address to hand to an outside system or a person. Whoever holds `id` answers it. */
export class Callback<T = any> {
  readonly id: string;
  private ctx: Context;
  private signal: string;
  /** @internal */ constructor(ctx: Context, n: number) { this.ctx = ctx; this.signal = `__cb${n}`; this.id = `${ctx.invocationId}.cb${n}`; }
  future(timeout?: number): Promise<SignalFuture<T>> { return this.ctx.signalFuture<T>(this.signal, { timeout }); }
  async result(timeout?: number): Promise<T> { return (await this.future(timeout)).result(); }
}

/** State kept for the key of an entity or a workflow. */
export class State {
  private ctx: Context;
  /** @internal */ constructor(ctx: Context) { this.ctx = ctx; }
  async get<T = any>(name: string, fallback: T | null = null): Promise<T | null> {
    const e = await this.ctx._read(name);
    return e.value.found ? (e.value.value as T) : fallback;
  }
  async keys(): Promise<string[]> { return (await this.ctx._read(null)).value.names; }
  set(name: string, value: unknown) { return this.ctx._write("state_set", name, [["set", name, plain(value, `state '${name}'`)]]); }
  delete(name: string) { return this.ctx._write("state_delete", name, [["delete", name]]); }
  clear() { return this.ctx._write("state_clear", "", [["clear"]]); }
}

/** What a handler uses to do durable things. Every method that returns a promise must be awaited. */
export class Context {
  readonly invocationId: string;
  readonly service: string;
  readonly handler: string;
  readonly key: string | null;
  readonly namespace: string;
  readonly attempt: number;
  /** The version of the handler this invocation runs on. */
  readonly version: string;
  readonly headers: Record<string, any>;
  readonly state: State;
  /** A number in [0, 1) that is the same on every replay. */
  readonly random: () => number;
  private w: Worker;
  private epoch: number;
  private writes: boolean;
  private entries = new Map<number, Entry>();
  private cursor = 0;
  private callbacks = 0;
  private chain: Promise<unknown> = Promise.resolve();
  private inflight = new Set<Promise<void>>();
  private cancel: boolean;
  private cancelSeen: boolean;
  private pauseAsked: boolean;
  private pauseReason: string;
  private out: any[] = [];
  /** @internal */ released = false;

  /** @internal */
  constructor(worker: Worker, inv: any, journal: Entry[], writes: boolean, version: string) {
    this.w = worker;
    this.invocationId = inv.id;
    this.service = inv.service;
    this.handler = inv.handler;
    this.key = inv.obj_key ?? null;
    this.namespace = inv.namespace ?? "default";
    this.attempt = inv.attempt ?? 0;
    this.version = version;
    const { traceparent: _trace, ...headers } = inv.headers ?? {};
    this.headers = headers;
    this.epoch = inv.epoch;
    this.writes = writes;
    for (const e of journal) this.entries.set(e.idx, e);
    this.cancel = !!inv.cancel_requested;
    this.cancelSeen = journal.some((e) => e.status === "cancelled");
    this.pauseAsked = !!inv.pause_requested;
    this.pauseReason = inv.pause_reason ?? "";
    this.state = new State(this);
    this.random = seeded(inv.id);
  }

  /** True while the handler is passing operations that already happened. */
  get replaying(): boolean {
    const e = this.entries.get(this.cursor);
    return e !== undefined && e.status !== "pending";
  }
  /** True once this invocation's cancellation has been thrown in the handler. Steps still work, to undo. */
  get cancelled(): boolean { return this.cancelSeen; }

  // ------------------------------------------------------------ plumbing

  /**
   * Operations take their place in the journal one at a time, in the order they were asked for,
   * which is the same order on every replay.
   */
  private op<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.chain.then(() => {
      if (this.released) throw new LeaseLost();
      return fn();
    });
    this.chain = run.catch(() => undefined);
    return run;
  }
  /** @internal */ _setFlags(f: { cancel?: boolean; pause?: boolean } | undefined) {
    if (!f) return;
    this.cancel = this.cancel || !!f.cancel;
    this.pauseAsked = !!f.pause;
  }
  /** @internal */ _now(): number { return this.w.now(); }
  /** @internal */ _entry(idx: number): Entry { return this.entries.get(idx)!; }
  /** @internal */ _set(e: Entry) { this.entries.set(e.idx, e); }
  /** @internal */ _sawCancel() { this.cancelSeen = true; }
  /** @internal */ async _rpc(body: Record<string, unknown>): Promise<any> {
    const r = await this.w._op({ id: this.invocationId, epoch: this.epoch, ...body });
    this._setFlags(r.flags);
    return r;
  }
  /** @internal */ async _put(idx: number, kind: string, name: string, status: string, more: Record<string, unknown> = {}): Promise<Entry> {
    const r = await this._rpc({ op: "entry", idx, kind, name, status, ...more });
    this.entries.set(idx, r.entry);
    return r.entry;
  }
  private next(kind: string, name: string): [number, Entry | undefined] {
    const idx = this.cursor++;
    const e = this.entries.get(idx);
    if (e && (e.kind !== kind || e.name !== name)) {
      throw new NonDeterminismError(
        `entry ${idx} of ${this.invocationId}: the journal recorded ${e.kind} '${e.name}' but the handler ` +
        `(version ${this.version}) now asks for ${kind} '${name}'. The handler's code changed after this invocation ` +
        `started. Keep the old code registered under its version (current: false) beside the new one, or guard the ` +
        `change with ctx.patched(); to run this one again from the start on the new code, restart it.`);
    }
    return [idx, e];
  }
  private checkPause() { if (this.pauseAsked) throw new Paused(this.pauseReason || "paused by an operator", false); }
  private async gate(idx: number, kind: string, name: string, data: unknown = null) {
    this.checkPause();
    if (this.cancel && !this.cancelSeen) {
      await this._put(idx, kind, name, "cancelled", { data });
      this.cancelSeen = true;
      throw new Cancelled();
    }
  }
  private settled(e: Entry | undefined): Entry | null {
    if (!e || e.status === "pending") return null;
    if (e.status === "cancelled") { this.cancelSeen = true; throw new Cancelled(); }
    if (e.status === "failed") throw fromJson(e.error);
    return e;
  }
  /** Wait for steps that are still running beside this one. @internal */
  async _drain(): Promise<void> {
    while (this.inflight.size) await Promise.allSettled([...this.inflight]);
  }

  // ---------------------------------------------------------------- steps

  /**
   * Run `fn` once and remember its result. Put every action with an outside effect, and anything that is
   * not the same on every run, in a step. A failing step is tried again; when the tries run out it throws a
   * TerminalError with code `step_failed`. With `atMostOnce`, a step whose outcome is unknown pauses the
   * invocation for a person to decide and is never run again by itself.
   *
   * Steps started together (`Promise.all([ctx.step(...), ctx.step(...)])`) run at the same time. Their places
   * in the journal are fixed in the order they were started, so a replay reads them back the same.
   */
  async step<T>(name: string, fn: () => Promise<T> | T, options: StepOptions = {}): Promise<T> {
    let finished: () => void = () => undefined;
    const taken = await this.op(async () => {
      const [idx, e] = this.next("step", name);
      const done = this.settled(e);
      if (done) return { done };
      const data: any = { ...(e?.data ?? { attempts: 0 }) };
      if (data.started) {
        const reason = `step '${name}' (entry ${idx}) was started but its outcome was not recorded; decide with resolve_step: complete, fail or retry`;
        await this._rpc({ op: "pause", reason });
        throw new Paused(reason, true);
      }
      await this.gate(idx, "step", name, data);
      const running = new Promise<void>((resolve) => { finished = resolve; });
      this.inflight.add(running);
      running.then(() => this.inflight.delete(running));
      return { idx, data };
    });
    if (taken.done) return taken.done.value as T;
    // Its place in the journal is fixed, so the action itself runs outside the queue.
    const { idx, data } = taken as { idx: number; data: any };
    const policy = { ...STEP_RETRY, ...this.w.stepRetry, ...options.retry };
    try {
      for (;;) {
        if (options.atMostOnce) { data.started = true; await this._put(idx, "step", name, "pending", { data }); }
        let value: any;
        try {
          value = plain(await this.timed(name, fn, options.timeout, data.attempts ?? 0), `the result of step '${name}'`);
        } catch (err) {
          await this.flush();
          if (isControl(err)) throw err;
          if (err instanceof TerminalError) {
            await this._put(idx, "step", name, "failed", { data, error: err.toJSON() });
            throw err;
          }
          data.attempts = (data.attempts ?? 0) + 1;
          data.last_error = String(err).slice(0, 500);
          if (options.atMostOnce || data.attempts >= policy.maxAttempts) {
            const failed = new TerminalError(
              `step '${name}' failed after ${data.attempts} ${data.attempts === 1 ? "try" : "tries"}: ${String(err)}`.slice(0, 1000), "step_failed");
            await this._put(idx, "step", name, "failed", { data, error: failed.toJSON() });
            throw failed;
          }
          await this._put(idx, "step", name, "pending", { data });
          const delay = delayOf(policy, data.attempts);
          if (delay <= this.w.inlineWait) { await sleepMs(delay * 1000); continue; }
          throw new RetryLater(delay, data.last_error);
        }
        await this.flush();
        await this._put(idx, "step", name, "done", { data, value });
        return value as T;
      }
    } finally {
      finished();
    }
  }

  private stepNow: [string, number] | null = null;
  private async timed<T>(name: string, fn: () => Promise<T> | T, timeout: number | undefined, attempt: number): Promise<T> {
    this.stepNow = [name, attempt];
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      if (!timeout) return await fn();
      return await Promise.race([Promise.resolve().then(fn), new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`step '${name}' took longer than ${timeout} s`)), timeout * 1000);
      })]);
    } finally {
      if (timer) clearTimeout(timer);
      this.stepNow = null;
    }
  }

  /** The current time, recorded so a replay sees the same time. */
  now(): Promise<number> { return this.step("ctx.now", () => this._now()); }

  /** A random id that is the same on every replay. */
  uuid(): string {
    const hex = Array.from({ length: 32 }, () => Math.floor(this.random() * 16).toString(16));
    hex[12] = "4";
    hex[16] = (8 + Math.floor(this.random() * 4)).toString(16);
    const s = hex.join("");
    return `${s.slice(0, 8)}-${s.slice(8, 12)}-${s.slice(12, 16)}-${s.slice(16, 20)}-${s.slice(20)}`;
  }

  /**
   * Guard a change to a handler so invocations already in flight keep their old path:
   * `if (await ctx.patched("fraud-check")) { ...new code... }`. An invocation that reaches the line for the
   * first time takes the new path and remembers it; one that had passed this point before the change gets false.
   */
  patched(name: string): Promise<boolean> {
    return this.op(async () => {
      const e = this.entries.get(this.cursor);
      if (e && e.kind === "patch" && e.name === name) { this.cursor++; return true; }
      if (e) return false;
      this.checkPause();
      await this._put(this.cursor++, "patch", name, "done");
      return true;
    });
  }

  // ---------------------------------------------------------------- waits

  /** @internal */ _await<T>(fut: DurableFuture<T>): Promise<T> {
    return this.op(async () => {
      if (!fut.done) {
        await this.block([fut], false, () => this._put(fut.idx, fut.kind, fut.name, "cancelled", { data: fut.entry.data }));
      }
      return fut.value();
    });
  }

  /** Return when one (or all) of the futures is settled; otherwise park the invocation. */
  private async block(futs: DurableFuture[], needAll: boolean, onCancel: () => Promise<unknown>): Promise<void> {
    for (;;) {
      this.checkPause();
      if (this.cancel && !this.cancelSeen) {
        await onCancel();
        this.cancelSeen = true;
        throw new Cancelled();
      }
      for (const f of futs) if (!f.done) await f.poll();
      const pending = futs.filter((f) => !f.done);
      if (!pending.length || (!needAll && pending.length < futs.length)) return;
      const now = this._now();
      const timers = pending.map((f) => f.wakeAt()).filter((t): t is number => t !== null);
      let wake = timers.length ? Math.min(...timers) : null;
      if (wake !== null && wake - now <= this.w.inlineWait) { await sleepMs((wake - now) * 1000); continue; }
      const handles = pending.filter((f): f is Handle => f instanceof Handle);
      if (handles.some((h) => !h.owned)) {
        // Nobody wakes us for an invocation we did not start: look again shortly.
        const recheck = now + this.w.recheckInterval;
        wake = wake === null ? recheck : Math.min(wake, recheck);
      }
      await this._drain();                // let steps running beside this record their results first
      await this.flush();
      const r = await this._rpc({
        op: "suspend", wake_at: wake,
        signals: pending.filter((f) => f instanceof SignalFuture).map((f) => f.name),
        children: handles.map((h) => h.invocationId),
        promises: pending.filter((f) => f instanceof PromiseFuture).map((f) => f.name),
      });
      if (r.parked) throw new Suspend();
    }
  }

  /** A future that settles after `seconds`. The wait survives restarts and holds no worker. */
  timer(seconds: number, name = "sleep"): Promise<Timer> {
    return this.op(async () => {
      const [idx, e] = this.next("sleep", name);
      if (!e) { this.checkPause(); await this._put(idx, "sleep", name, "pending", { data: {}, after: { wake_at: Math.max(0, seconds) } }); }
      return new Timer(this, idx, name);
    });
  }
  async sleep(seconds: number, name = "sleep"): Promise<void> { return (await this.timer(seconds, name)).result(); }

  /** A future for the next signal called `name` sent to this invocation. */
  signalFuture<T = any>(name: string, options: { timeout?: number } = {}): Promise<SignalFuture<T>> {
    return this.op(async () => {
      const [idx, e] = this.next("signal", name);
      if (!e) {
        this.checkPause();
        await this._put(idx, "signal", name, "pending",
          { data: {}, after: options.timeout === undefined ? {} : { deadline: options.timeout } });
      }
      return new SignalFuture<T>(this, idx, name);
    });
  }
  /** Wait for a signal sent to this invocation and give its payload. Throws WaitTimeout after `timeout` seconds. */
  async waitSignal<T = any>(name: string, options: { timeout?: number } = {}): Promise<T> {
    return (await this.signalFuture<T>(name, options)).result();
  }

  /** Make a one-time address an outside system or a person can answer. */
  callback<T = any>(): Callback<T> { return new Callback<T>(this, this.callbacks++); }

  /** Wait until one of the futures settles and give its position. */
  waitAny(...futures: DurableFuture[]): Promise<number> {
    return this.op(async () => {
      const [idx, e] = this.next("any", "");
      const done = this.settled(e);
      if (done) return done.value as number;
      await this.gate(idx, "any", "");
      await this.block(futures, false, () => this._put(idx, "any", "", "cancelled"));
      const winner = futures.findIndex((f) => f.done);
      await this._put(idx, "any", "", "done", { value: winner });
      return winner;
    });
  }

  /** Wait until every future settles and give their results in order. Throws the first failure among them. */
  waitAll<T = any>(...futures: DurableFuture<T>[]): Promise<T[]> {
    return this.op(async () => {
      const [idx, e] = this.next("all", "");
      if (!this.settled(e)) {
        await this.gate(idx, "all", "");
        await this.block(futures, true, () => this._put(idx, "all", "", "cancelled"));
        await this._put(idx, "all", "", "done");
      }
      return futures.map((f) => f.value());
    });
  }

  // ------------------------------------------------- calling other handlers

  /** Start another handler, in any language, and give a handle to wait on later. Use it to run calls side by side. */
  spawn<T = any>(service: string, handler: string, input?: unknown, o: CallOptions = {}): Promise<Handle<T>> {
    const name = `${service}.${handler}`;
    return this.op(async () => {
      const [idx, e] = this.next("call", name);
      if (!e) { this.checkPause(); await this._put(idx, "call", name, "pending", { child: this.child(service, handler, input, o) }); }
      return new Handle<T>(this, idx, name, "call");
    });
  }
  /** Call another handler and wait for its result. */
  async call<T = any>(service: string, handler: string, input?: unknown, o: CallOptions = {}): Promise<T> {
    return (await this.spawn<T>(service, handler, input, o)).result();
  }
  /** Start another handler without waiting, now or after `delay` seconds. Gives its id. */
  send(service: string, handler: string, input?: unknown, o: CallOptions = {}): Promise<string> {
    const name = `${service}.${handler}`;
    return this.op(async () => {
      let [idx, e] = this.next("send", name);
      if (!e) { this.checkPause(); e = await this._put(idx, "send", name, "done", { child: this.child(service, handler, input, o) }); }
      return e.value.id as string;
    });
  }
  /** A handle on an invocation that already exists, to wait for its result. */
  attach<T = any>(invocationId: string): Promise<Handle<T>> {
    return this.op(async () => {
      const [idx, e] = this.next("attach", invocationId);
      if (!e) {
        this.checkPause();
        await this._put(idx, "attach", invocationId, "pending", { data: { child_id: invocationId, owned: false } });
      }
      return new Handle<T>(this, idx, invocationId, "attach");
    });
  }
  private child(service: string, handler: string, input: unknown, o: CallOptions) {
    return { service, handler, input: plain(input, "the input"), key: o.key ?? null,
             idempotency_key: o.idempotencyKey ?? null, delay: o.delay ?? null, limits: o.limits ?? null };
  }

  /** Send a signal to another invocation, exactly once. */
  signal(invocationId: string, name: string, payload?: unknown): Promise<void> {
    return this.signalOut(invocationId, name, { payload: plain(payload, "the signal payload") });
  }
  /** Answer a callback another invocation is waiting on, exactly once. */
  resolveCallback(callbackId: string, value?: unknown): Promise<void> {
    const [to, name] = parseCallback(callbackId);
    return this.signalOut(to, name, { payload: plain(value, "the callback value") });
  }
  rejectCallback(callbackId: string, message = "rejected"): Promise<void> {
    const [to, name] = parseCallback(callbackId);
    return this.signalOut(to, name, { error: { code: "rejected", message, data: null } });
  }
  private signalOut(to: string, name: string, body: Record<string, unknown>): Promise<void> {
    return this.op(async () => {
      const [idx, e] = this.next("signal_out", name);
      if (!e) { this.checkPause(); await this._put(idx, "signal_out", name, "done", { data: { to }, signal: { to, name, ...body } }); }
    });
  }

  // ------------------------------------------------------------- promises

  private needKey(what: string) {
    if (this.key === null) throw new TerminalError(`${what} to a key: only entity and workflow handlers have one`, "no_key");
  }
  /** A future for a named promise of this workflow key. Any handler of the same key can settle it. */
  promiseFuture<T = any>(name: string): Promise<PromiseFuture<T>> {
    this.needKey("promises belong");
    return this.op(async () => {
      const [idx, e] = this.next("promise", name);
      if (!e) { this.checkPause(); await this._put(idx, "promise", name, "pending"); }
      return new PromiseFuture<T>(this, idx, name);
    });
  }
  /** Wait for a named promise and give its value. Throws if it was rejected. */
  async promise<T = any>(name: string): Promise<T> { return (await this.promiseFuture<T>(name)).result(); }
  resolvePromise(name: string, value?: unknown): Promise<void> { return this.settle(name, plain(value, `promise '${name}'`), null); }
  rejectPromise(name: string, message = "rejected"): Promise<void> {
    return this.settle(name, null, { code: "rejected", message, data: null });
  }
  private settle(name: string, value: unknown, error: unknown): Promise<void> {
    this.needKey("promises belong");
    return this.op(async () => {
      let [idx, e] = this.next("promise_settle", name);
      if (!e) {
        this.checkPause();
        e = (await this._rpc({ op: "promise_settle", idx, name, value, error })).entry as Entry;
        this.entries.set(idx, e);
      }
      if (!e.value.ok) throw new TerminalError(`promise '${name}' was already settled`, "already_settled");
    });
  }
  /** Look at a promise without waiting: `[settled, value]`. A rejected promise throws. */
  peekPromise<T = any>(name: string): Promise<[boolean, T | null]> {
    this.needKey("promises belong");
    return this.op(async () => {
      let [idx, e] = this.next("promise_peek", name);
      if (!e) {
        this.checkPause();
        e = (await this._rpc({ op: "promise_peek", idx, name })).entry as Entry;
        this.entries.set(idx, e);
      }
      const found = e.value.found;
      if (!found) return [false, null];
      if (found.error) throw fromJson(found.error);
      return [true, found.value as T];
    });
  }

  // ---------------------------------------------------------------- state

  /** @internal */ _read(name: string | null): Promise<Entry> {
    this.needKey("state belongs");
    return this.op(async () => {
      let [idx, e] = this.next(name === null ? "state_keys" : "state_get", name ?? "");
      if (!e) {
        this.checkPause();
        e = (await this._rpc({ op: "state_read", idx, name })).entry as Entry;
        this.entries.set(idx, e);
      }
      return e;
    });
  }
  /** @internal */ _write(kind: string, name: string, ops: unknown[]): Promise<void> {
    this.needKey("state belongs");
    if (!this.writes) throw new TerminalError("this handler shares its key with others and may only read state", "read_only");
    return this.op(async () => {
      const [idx, e] = this.next(kind, name);
      if (!e) { this.checkPause(); await this._put(idx, kind, name, "done", { state_ops: ops }); }
    });
  }

  // ------------------------------------------------------------ streaming

  /**
   * Send something to whoever is watching this invocation, now: partial output, progress. It is a live view
   * and not part of the journal: a step that is tried again sends its events again, marked with the step's
   * name and the number of the try. Outside a step nothing is sent while replaying.
   */
  emit(data: unknown): void {
    const step = this.inflight.size ? this.stepNow : null;
    if (!this.inflight.size && this.replaying) return;
    this.out.push({ step: step?.[0] ?? null, attempt: step?.[1] ?? 0, data: plain(data, "a stream event") });
  }
  /** @internal */ async flush(): Promise<void> {
    if (!this.out.length) return;
    const items = this.out;
    this.out = [];
    try { await this.w._op({ id: this.invocationId, epoch: this.epoch, op: "emit", items }); }
    catch (e) { if (e instanceof LeaseLost) throw e; }
  }
  /** @internal */ _finish(body: Record<string, unknown>) { return this.w._op({ id: this.invocationId, epoch: this.epoch, ...body }); }
  /** @internal */ get _epoch() { return this.epoch; }
}

function parseCallback(id: string): [string, string] {
  const at = id.lastIndexOf(".cb");
  const n = at > 0 ? id.slice(at + 3) : "";
  if (!/^\d+$/.test(n)) throw new Error(`not a callback id: ${id}`);
  return [id.slice(0, at), `__cb${n}`];
}

export interface WorkerOptions {
  concurrency?: number; lease?: number; pollInterval?: number; inlineWait?: number; recheckInterval?: number;
  stepRetry?: RetryPolicy; workerId?: string;
}
type Registered = { service: string; handler: string; kind: string; fn: Handler; options: HandlerOptions; version: string; writes: boolean };
type Group = { handler: (name: string, fn: Handler, options?: HandlerOptions) => Group };

/** Runs handlers written in TypeScript. Start as many as you like. */
export class Worker {
  readonly client: Client;
  readonly id: string;
  stepRetry: RetryPolicy;
  inlineWait: number;
  recheckInterval: number;
  private concurrency: number;
  private lease: number;
  private pollInterval: number;
  private versions = new Map<string, Map<string, Registered>>();      // "service.handler" -> version -> handler
  private current = new Map<string, Registered>();
  private running = new Map<string, Context>();
  private stopping = false;
  private skew = 0;
  private loops: Promise<void>[] = [];

  constructor(client: Client | ClientOptions, o: WorkerOptions = {}) {
    this.client = client instanceof Client ? client : new Client(client);
    this.id = o.workerId ?? `ts:${Math.random().toString(36).slice(2, 10)}`;
    this.concurrency = o.concurrency ?? 20;
    this.lease = o.lease ?? 30;
    this.pollInterval = o.pollInterval ?? 0.2;
    this.inlineWait = o.inlineWait ?? 1;
    this.recheckInterval = o.recheckInterval ?? 2;
    this.stepRetry = o.stepRetry ?? {};
  }

  /** The server's clock, which every worker goes by. */
  now(): number { return Date.now() / 1000 + this.skew; }

  private add(kind: string, service: string, handler: string, fn: Handler, options: HandlerOptions, writes: boolean) {
    const ok = /^[A-Za-z0-9_][A-Za-z0-9_-]*$/;
    if (!ok.test(service) || !ok.test(handler)) throw new Error(`bad handler name ${service}.${handler}`);
    const name = `${service}.${handler}`;
    const version = String(options.version ?? "1");
    const all = this.versions.get(name) ?? new Map<string, Registered>();
    if (all.has(version)) throw new Error(`handler ${name} version ${version} is already registered`);
    const reg = { service, handler, kind, fn, options, version, writes };
    all.set(version, reg);
    this.versions.set(name, all);
    if (options.current ?? true) {
      if (this.current.has(name)) throw new Error(`handler ${name} already has a current version; register the older one with current: false`);
      this.current.set(name, reg);
    }
  }
  /** Plain handlers: any number run at once. */
  service(name: string): Group {
    const group: Group = { handler: (h, fn, o = {}) => { this.add("service", name, h, fn, o, false); return group; } };
    return group;
  }
  /** Handlers that share state under a key. For each key one runs at a time, in order; `shared` ones run beside them and only read. */
  entity(name: string): Group {
    const group: Group = { handler: (h, fn, o = {}) => { this.add("entity", name, h, fn, o, !o.shared); return group; } };
    return group;
  }
  /**
   * A process that runs once for each key. `run` is the process; other handlers run beside it for the same key,
   * to ask it things or to settle its promises.
   */
  workflow(name: string) {
    const group = {
      run: (fn: Handler, o: HandlerOptions = {}) => { this.add("workflow", name, "run", fn, o, true); return group; },
      handler: (h: string, fn: Handler, o: HandlerOptions = {}) => { this.add("workflow", name, h, fn, o, false); return group; },
    };
    return group;
  }

  /** @internal */
  async _op(body: Record<string, unknown>): Promise<any> {
    try {
      const r = await this.client.request("POST", "/v1/worker/op", body);
      if (typeof r.now === "number") this.skew = r.now - Date.now() / 1000;
      return r;
    } catch (e) {
      if (e instanceof ApiError && e.status === 409 && e.message === "lease_lost") throw new LeaseLost();
      throw e;
    }
  }

  /** Tell the server which handlers this worker runs, then run them until `stop`. */
  async start(): Promise<this> {
    const specs: Record<string, unknown>[] = [];
    for (const [name, all] of this.versions) {
      for (const h of all.values()) {
        specs.push({ service: h.service, handler: h.handler, kind: h.kind, shared: !!h.options.shared, version: h.version,
                     current: this.current.get(name) === h, retention: h.options.retention ?? null });
      }
    }
    const r = await this.client.request("POST", "/v1/worker/register", { worker_id: this.id, handlers: specs });
    this.skew = r.now - Date.now() / 1000;
    this.stopping = false;
    this.loops = [this.claimLoop(), this.heartbeatLoop()];
    return this;
  }

  /** Stop taking work and wait up to `graceSeconds` for what is running. Anything still going is taken over by another worker when its lease runs out. */
  async stop(graceSeconds = 10): Promise<void> {
    this.stopping = true;
    const until = Date.now() + graceSeconds * 1000;
    while (this.running.size && Date.now() < until) await sleepMs(20);
    await Promise.allSettled(this.loops);
  }

  private async claimLoop(): Promise<void> {
    const services = [...new Set([...this.versions.values()].flatMap((all) => [...all.values()].map((h) => h.service)))];
    while (!this.stopping) {
      const free = this.concurrency - this.running.size;
      if (free > 0) {
        try {
          const r = await this.client.request("POST", "/v1/worker/claim",
            { worker_id: this.id, services, limit: free, lease: this.lease });
          this.skew = r.now - Date.now() / 1000;
          for (const c of r.claimed) void this.execute(c.invocation, c.journal);
          if (r.claimed.length) continue;
        } catch (e) {
          console.error(`worker ${this.id} could not claim work:`, e);
          await sleepMs(1000);
        }
      }
      await sleepMs(this.pollInterval * 1000);
    }
  }

  private async heartbeatLoop(): Promise<void> {
    const every = Math.max(50, (this.lease / 3) * 1000);
    let waited = 0;
    while (!this.stopping) {
      await sleepMs(50);
      waited += 50;
      if (waited < every || !this.running.size) continue;
      waited = 0;
      try {
        const r = await this.client.request("POST", "/v1/worker/heartbeat", { worker_id: this.id, lease: this.lease });
        for (const [id, ctx] of this.running) {
          const held = r.held[id];
          if (!held || held.epoch !== ctx._epoch) ctx.released = true;      // taken over: stop writing
          else ctx._setFlags(held);
        }
      } catch (e) { console.error(`worker ${this.id} could not extend its leases:`, e); }
    }
  }

  private async execute(inv: any, journal: Entry[]): Promise<void> {
    const name = `${inv.service}.${inv.handler}`;
    const op = (body: Record<string, unknown>) => this._op({ id: inv.id, epoch: inv.epoch, ...body });
    let h = this.versions.get(name)?.get(inv.handler_version ?? "") ?? (inv.handler_version ? undefined : this.current.get(name));
    this.running.set(inv.id, null as unknown as Context);
    let ctx: Context | null = null;
    try {
      if (!h && !journal.length && this.current.has(name)) {
        // Pinned to a version this worker does not have, but it has not started: nothing is lost by
        // running it on the current one.
        h = this.current.get(name)!;
        await op({ op: "pin", version: h.version });
      }
      if (!h) { await op({ op: "requeue", delay: 5 }); return; }
      const retry = { ...RUN_RETRY, ...h.options.retry };
      const giveUp = (failures: number, last: string) => {
        const message = `gave up after ${failures} failed ${failures === 1 ? "try" : "tries"}` + (last ? `: ${last}` : "");
        return h!.options.onExhausted === "pause" ? op({ op: "pause", reason: message })
          : op({ op: "finish", status: "failed", error: { code: "retries_exhausted", message, data: null } });
      };
      if (inv.attempt >= retry.maxAttempts) { await giveUp(inv.attempt, inv.error?.message ?? ""); return; }
      if (inv.cancel_requested && !journal.length) {
        await op({ op: "finish", status: "cancelled", error: new Cancelled("cancelled before it started").toJSON() });
        return;
      }
      ctx = new Context(this, inv, journal, h.writes, h.version);
      this.running.set(inv.id, ctx);
      let result: any;
      try {
        try {
          result = plain(await h.fn(ctx, inv.input), "the handler's result");
        } finally {
          if (!ctx.released) {
            await ctx._drain();             // steps still running beside the handler record their results first
            await ctx.flush().catch(() => undefined);
          }
        }
      } catch (err) {
        if (err instanceof Suspend || err instanceof LeaseLost) return;
        if (err instanceof RetryLater) {
          await op({ op: "requeue", delay: err.delay, error: { code: "retrying", message: err.message, data: null } });
        } else if (err instanceof Paused) {
          if (!err.stored) await op({ op: "pause", reason: err.message, alert: false });
        } else if (err instanceof Cancelled) {
          await op({ op: "finish", status: "cancelled", error: err.toJSON() });
        } else if (err instanceof TerminalError) {
          await op({ op: "finish", status: "failed", error: err.toJSON() });
        } else if (err instanceof NonDeterminismError) {
          await op({ op: "finish", status: "failed", error: { code: "non_deterministic", message: err.message, data: null } });
        } else {
          const failures = inv.attempt + 1;
          const message = String(err).slice(0, 1000);
          if (failures < retry.maxAttempts) {
            await op({ op: "requeue", delay: delayOf(retry, failures), failed: true, error: { code: "error", message, data: null } });
          } else {
            await giveUp(failures, message);
          }
        }
        return;
      }
      await op({ op: "finish", status: "completed", result });
    } catch (e) {
      if (!(e instanceof LeaseLost)) console.error(`invocation ${inv.id}: could not record its outcome:`, e);
    } finally {
      if (ctx) ctx.released = true;
      this.running.delete(inv.id);
    }
  }
}
