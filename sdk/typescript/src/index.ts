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
export interface StepOptions { retry?: RetryPolicy; atMostOnce?: boolean }
export interface CallOptions { key?: string; idempotencyKey?: string; delay?: number; limits?: string[] }
export type Handler = (ctx: Context, input: any) => Promise<unknown> | unknown;
export interface HandlerOptions { retry?: RetryPolicy; shared?: boolean; version?: string; retention?: number }

/** State kept for the key of an entity. */
export class State {
  private ctx: Context;
  constructor(ctx: Context) { this.ctx = ctx; }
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
  readonly headers: Record<string, any>;
  readonly state: State;
  private w: Worker;
  private epoch: number;
  private entries = new Map<number, Entry>();
  private cursor = 0;
  private chain: Promise<unknown> = Promise.resolve();
  private cancel: boolean;
  private cancelSeen: boolean;
  private pauseAsked: boolean;
  private pauseReason: string;
  private out: any[] = [];
  private inStep: [string, number] | null = null;
  /** @internal */ released = false;

  /** @internal */
  constructor(worker: Worker, inv: any, journal: Entry[]) {
    this.w = worker;
    this.invocationId = inv.id;
    this.service = inv.service;
    this.handler = inv.handler;
    this.key = inv.obj_key ?? null;
    this.namespace = inv.namespace ?? "default";
    this.attempt = inv.attempt ?? 0;
    const { traceparent: _trace, ...headers } = inv.headers ?? {};
    this.headers = headers;
    this.epoch = inv.epoch;
    for (const e of journal) this.entries.set(e.idx, e);
    this.cancel = !!inv.cancel_requested;
    this.cancelSeen = journal.some((e) => e.status === "cancelled");
    this.pauseAsked = !!inv.pause_requested;
    this.pauseReason = inv.pause_reason ?? "";
    this.state = new State(this);
  }

  /** True while the handler is passing operations that already happened. */
  get replaying(): boolean {
    const e = this.entries.get(this.cursor);
    return e !== undefined && e.status !== "pending";
  }

  // ------------------------------------------------------------ plumbing

  /** One operation at a time, in the order they were asked for: the same order on every replay. */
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
  private async rpc(body: Record<string, unknown>): Promise<any> {
    const r = await this.w._op({ id: this.invocationId, epoch: this.epoch, ...body });
    this._setFlags(r.flags);
    return r;
  }
  private async put(idx: number, kind: string, name: string, status: string, more: Record<string, unknown> = {}): Promise<Entry> {
    const r = await this.rpc({ op: "entry", idx, kind, name, status, ...more });
    this.entries.set(idx, r.entry);
    return r.entry;
  }
  private next(kind: string, name: string): [number, Entry | undefined] {
    const idx = this.cursor++;
    const e = this.entries.get(idx);
    if (e && (e.kind !== kind || e.name !== name)) {
      throw new TerminalError(
        `entry ${idx} of ${this.invocationId}: the journal recorded ${e.kind} '${e.name}' but the handler now asks for ` +
        `${kind} '${name}'. The handler's code changed after this invocation started.`, "non_deterministic");
    }
    return [idx, e];
  }
  private checkPause() { if (this.pauseAsked) throw new Paused(this.pauseReason || "paused by an operator", false); }
  private async gate(idx: number, kind: string, name: string, data: unknown = null) {
    this.checkPause();
    if (this.cancel && !this.cancelSeen) {
      await this.put(idx, kind, name, "cancelled", { data });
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

  // ---------------------------------------------------------------- steps

  /**
   * Run `fn` once and remember its result. Put every action with an outside effect, and anything that is
   * not the same on every run, in a step. A failing step is tried again; when the tries run out it throws a
   * TerminalError with code `step_failed`. With `atMostOnce`, a step whose outcome is unknown pauses the
   * invocation for a person to decide and is never run again by itself.
   */
  step<T>(name: string, fn: () => Promise<T> | T, options: StepOptions = {}): Promise<T> {
    return this.op(async () => {
      const [idx, e] = this.next("step", name);
      const done = this.settled(e);
      if (done) return done.value as T;
      const data: any = { ...(e?.data ?? { attempts: 0 }) };
      if (data.started) {
        const reason = `step '${name}' (entry ${idx}) was started but its outcome was not recorded; decide with resolve_step: complete, fail or retry`;
        await this.rpc({ op: "pause", reason });
        throw new Paused(reason, true);
      }
      await this.gate(idx, "step", name, data);
      const policy = { ...STEP_RETRY, ...this.w.stepRetry, ...options.retry };
      for (;;) {
        if (options.atMostOnce) { data.started = true; await this.put(idx, "step", name, "pending", { data }); }
        let value: any;
        this.inStep = [name, data.attempts ?? 0];
        try {
          value = plain(await fn(), `the result of step '${name}'`);
        } catch (err) {
          this.inStep = null;
          await this.flush();
          if (isControl(err)) throw err;
          if (err instanceof TerminalError) {
            await this.put(idx, "step", name, "failed", { data, error: err.toJSON() });
            throw err;
          }
          data.attempts = (data.attempts ?? 0) + 1;
          data.last_error = String(err).slice(0, 500);
          if (options.atMostOnce || data.attempts >= policy.maxAttempts) {
            const failed = new TerminalError(
              `step '${name}' failed after ${data.attempts} ${data.attempts === 1 ? "try" : "tries"}: ${String(err)}`.slice(0, 1000), "step_failed");
            await this.put(idx, "step", name, "failed", { data, error: failed.toJSON() });
            throw failed;
          }
          await this.put(idx, "step", name, "pending", { data });
          const delay = delayOf(policy, data.attempts);
          if (delay <= this.w.inlineWait) { await sleepMs(delay * 1000); continue; }
          throw new RetryLater(delay, data.last_error);
        }
        this.inStep = null;
        await this.flush();
        await this.put(idx, "step", name, "done", { data, value });
        return value as T;
      }
    });
  }

  // ---------------------------------------------------------------- waits

  private async block(idx: number, poll: () => Promise<void>, wakeAt: () => number | null,
                      park: Record<string, unknown>): Promise<Entry> {
    for (;;) {
      this.checkPause();
      const e = this.entries.get(idx)!;
      if (e.status !== "pending") return e;
      if (this.cancel && !this.cancelSeen) {
        await this.put(idx, e.kind, e.name, "cancelled", { data: e.data });
        this.cancelSeen = true;
        throw new Cancelled();
      }
      await poll();
      if (this.entries.get(idx)!.status !== "pending") continue;
      const wake = wakeAt();
      const now = this.w.now();
      if (wake !== null && wake - now <= this.w.inlineWait) { await sleepMs((wake - now) * 1000); continue; }
      await this.flush();
      const r = await this.rpc({ op: "suspend", wake_at: wake, ...park });
      if (r.parked) throw new Suspend();
    }
  }

  /** Wait. The wait survives restarts and holds no worker. */
  sleep(seconds: number, name = "sleep"): Promise<void> {
    return this.op(async () => {
      const [idx, e] = this.next("sleep", name);
      if (!e) { this.checkPause(); await this.put(idx, "sleep", name, "pending", { data: {}, after: { wake_at: Math.max(0, seconds) } }); }
      const wakeAt = () => this.entries.get(idx)!.data.wake_at as number;
      const done = await this.block(idx, async () => {
        if (this.w.now() >= wakeAt()) await this.put(idx, "sleep", name, "done", { data: this.entries.get(idx)!.data });
      }, wakeAt, {});
      this.settled(done);
    });
  }

  /** Wait for a signal sent to this invocation and give its payload. Throws WaitTimeout after `timeout` seconds. */
  waitSignal<T = any>(name: string, options: { timeout?: number } = {}): Promise<T> {
    return this.op(async () => {
      const [idx, e] = this.next("signal", name);
      if (!e) {
        this.checkPause();
        await this.put(idx, "signal", name, "pending",
          { data: {}, after: options.timeout === undefined ? {} : { deadline: options.timeout } });
      }
      const deadline = () => (this.entries.get(idx)!.data?.deadline ?? null) as number | null;
      const done = this.settled(await this.block(idx, async () => {
        const r = await this.rpc({ op: "try_signal", idx, name, data: this.entries.get(idx)!.data });
        if (r.entry) this.entries.set(idx, r.entry);
        else if (deadline() !== null && this.w.now() >= deadline()!) {
          await this.put(idx, "signal", name, "done", { data: this.entries.get(idx)!.data, value: { timeout: true } });
        }
      }, deadline, { signals: [name] }))!;
      if (done.value.timeout) throw new WaitTimeout(`nothing arrived for '${name}' within the time limit`);
      if (done.value.error) throw fromJson(done.value.error);
      return done.value.payload as T;
    });
  }

  // ------------------------------------------------- calling other handlers

  /** Call another handler, in any language, and wait for its result. */
  call<T = any>(service: string, handler: string, input?: unknown, o: CallOptions = {}): Promise<T> {
    const name = `${service}.${handler}`;
    return this.op(async () => {
      const [idx, e] = this.next("call", name);
      if (!e) {
        this.checkPause();
        await this.put(idx, "call", name, "pending", { child: this.child(service, handler, input, o) });
      }
      const done = this.settled(await this.block(idx, async () => {
        const r = await this.rpc({ op: "try_child", idx, kind: "call", name, data: this.entries.get(idx)!.data });
        if (r.entry) this.entries.set(idx, r.entry);
      }, () => null, { children: [this.entries.get(idx)!.data.child_id] }))!;
      const v = done.value;
      if (v.status === "completed") return v.result as T;
      throw new TerminalError(v.error?.message ?? `invocation ${done.data.child_id} ended as ${v.status}`, "invocation_failed",
        { invocation_id: done.data.child_id, status: v.status, error: v.error });
    });
  }

  /** Start another handler without waiting, now or after `delay` seconds. Gives its id. */
  send(service: string, handler: string, input?: unknown, o: CallOptions = {}): Promise<string> {
    const name = `${service}.${handler}`;
    return this.op(async () => {
      let [idx, e] = this.next("send", name);
      if (!e) { this.checkPause(); e = await this.put(idx, "send", name, "done", { child: this.child(service, handler, input, o) }); }
      return e.value.id as string;
    });
  }

  private child(service: string, handler: string, input: unknown, o: CallOptions) {
    return { service, handler, input: plain(input, "the input"), key: o.key ?? null,
             idempotency_key: o.idempotencyKey ?? null, delay: o.delay ?? null, limits: o.limits ?? null };
  }

  /** Send a signal to another invocation, exactly once. */
  signal(invocationId: string, name: string, payload?: unknown): Promise<void> {
    return this.op(async () => {
      const [idx, e] = this.next("signal_out", name);
      if (!e) {
        this.checkPause();
        await this.put(idx, "signal_out", name, "done",
          { data: { to: invocationId }, signal: { to: invocationId, name, payload: plain(payload, "the signal payload") } });
      }
    });
  }

  // ---------------------------------------------------------------- state

  private needKey() { if (this.key === null) throw new TerminalError("state belongs to a key: only entity handlers have it", "no_state"); }
  /** @internal */ _read(name: string | null): Promise<Entry> {
    this.needKey();
    return this.op(async () => {
      let [idx, e] = this.next(name === null ? "state_keys" : "state_get", name ?? "");
      if (!e) {
        this.checkPause();
        e = (await this.rpc({ op: "state_read", idx, name })).entry as Entry;
        this.entries.set(idx, e);
      }
      return e;
    });
  }
  /** @internal */ _write(kind: string, name: string, ops: unknown[]): Promise<void> {
    this.needKey();
    return this.op(async () => {
      const [idx, e] = this.next(kind, name);
      if (!e) { this.checkPause(); await this.put(idx, kind, name, "done", { state_ops: ops }); }
    });
  }

  // ------------------------------------------------------------ streaming

  /**
   * Send something to whoever is watching this invocation, now: partial output, progress. It is a live view
   * and not part of the journal: a step that is tried again sends its events again, marked with the step's
   * name and the number of the try. Outside a step nothing is sent while replaying.
   */
  emit(data: unknown): void {
    if (!this.inStep && this.replaying) return;
    this.out.push({ step: this.inStep?.[0] ?? null, attempt: this.inStep?.[1] ?? 0, data: plain(data, "a stream event") });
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

export interface WorkerOptions {
  concurrency?: number; lease?: number; pollInterval?: number; inlineWait?: number; stepRetry?: RetryPolicy; workerId?: string;
}
type Registered = { service: string; handler: string; kind: string; fn: Handler; options: HandlerOptions };

/** Runs handlers written in TypeScript. Start as many as you like. */
export class Worker {
  readonly client: Client;
  readonly id: string;
  stepRetry: RetryPolicy;
  inlineWait: number;
  private concurrency: number;
  private lease: number;
  private pollInterval: number;
  private handlers = new Map<string, Registered>();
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
    this.stepRetry = o.stepRetry ?? {};
  }

  /** The server's clock, which every worker goes by. */
  now(): number { return Date.now() / 1000 + this.skew; }

  private add(kind: string, service: string, handler: string, fn: Handler, options: HandlerOptions) {
    if (!/^[A-Za-z0-9_][A-Za-z0-9_-]*$/.test(service) || !/^[A-Za-z0-9_][A-Za-z0-9_-]*$/.test(handler)) {
      throw new Error(`bad handler name ${service}.${handler}`);
    }
    this.handlers.set(`${service}.${handler}`, { service, handler, kind, fn, options });
  }
  /** Plain handlers. */
  service(name: string) {
    const group = { handler: (handler: string, fn: Handler, options: HandlerOptions = {}) => { this.add("service", name, handler, fn, options); return group; } };
    return group;
  }
  /** Handlers that share state under a key. For each key one runs at a time, in order; `shared` ones run beside them and only read. */
  entity(name: string) {
    const group = { handler: (handler: string, fn: Handler, options: HandlerOptions = {}) => { this.add("entity", name, handler, fn, options); return group; } };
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
    const specs = [...this.handlers.values()].map((h) => ({
      service: h.service, handler: h.handler, kind: h.kind, shared: !!h.options.shared,
      version: h.options.version ?? "1", retention: h.options.retention ?? null,
    }));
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
    const services = [...new Set([...this.handlers.values()].map((h) => h.service))];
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
    const h = this.handlers.get(`${inv.service}.${inv.handler}`);
    const ctx = new Context(this, inv, journal);
    this.running.set(inv.id, ctx);
    const retry = { ...RUN_RETRY, ...h?.options.retry };
    const fail = (code: string, message: string) => ctx._finish({ op: "finish", status: "failed", error: { code, message, data: null } });
    try {
      if (!h) { await ctx._finish({ op: "requeue", delay: 5 }); return; }
      if (inv.attempt >= retry.maxAttempts) {
        await fail("retries_exhausted", `gave up after ${inv.attempt} failed tries` + (inv.error?.message ? `: ${inv.error.message}` : ""));
        return;
      }
      if (inv.cancel_requested && !journal.length) {
        await ctx._finish({ op: "finish", status: "cancelled", error: new Cancelled("cancelled before it started").toJSON() });
        return;
      }
      let result: any;
      try {
        result = plain(await h.fn(ctx, inv.input), "the handler's result");
        await ctx.flush();
      } catch (err) {
        if (!(err instanceof LeaseLost)) await ctx.flush().catch(() => undefined);
        if (err instanceof Suspend || err instanceof LeaseLost) return;
        if (err instanceof RetryLater) {
          await ctx._finish({ op: "requeue", delay: err.delay, error: { code: "retrying", message: err.message, data: null } });
        } else if (err instanceof Paused) {
          if (!err.stored) await ctx._finish({ op: "pause", reason: err.message, alert: false });
        } else if (err instanceof Cancelled) {
          await ctx._finish({ op: "finish", status: "cancelled", error: err.toJSON() });
        } else if (err instanceof TerminalError) {
          await ctx._finish({ op: "finish", status: "failed", error: err.toJSON() });
        } else {
          const failures = inv.attempt + 1;
          const message = String(err).slice(0, 1000);
          if (failures < retry.maxAttempts) {
            await ctx._finish({ op: "requeue", delay: delayOf(retry, failures), failed: true, error: { code: "error", message, data: null } });
          } else {
            await fail("retries_exhausted", `gave up after ${failures} failed ${failures === 1 ? "try" : "tries"}: ${message}`);
          }
        }
        return;
      }
      await ctx._finish({ op: "finish", status: "completed", result });
    } catch (e) {
      if (!(e instanceof LeaseLost)) console.error(`invocation ${inv.id}: could not record its outcome:`, e);
    } finally {
      ctx.released = true;
      this.running.delete(inv.id);
    }
  }
}
