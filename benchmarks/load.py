"""A load test: many invocations, several worker processes, one database.

    python benchmarks/load.py --db sqlite:///load.db --invocations 2000
    python benchmarks/load.py --db postgresql://user:pass@host/db --invocations 20000 --workers 4

Each invocation runs ``--steps`` steps and a call to a second handler. Every
step leaves a mark in a file, so the test can check afterwards that each step
of each invocation ran exactly once, and that every invocation gave the right
answer. Use a database made for the test: it fills it with rows.
"""
from __future__ import annotations

import argparse
import asyncio
import glob
import os
import subprocess
import sys
import tempfile
import time

from vsruntime import Runtime


def build(db: str, steps: int, marks: str | None) -> tuple[Runtime, object]:
    rt = Runtime(db)
    svc = rt.service("load")
    out = open(os.path.join(marks, f"{os.getpid()}.marks"), "a", buffering=1) if marks else None

    def mark(n: int, s: int) -> int:
        out.write(f"{n}.{s}\n")
        return n + s

    @svc.handler()
    async def double(ctx, n):
        return await ctx.step("double", lambda: n * 2)

    @svc.handler()
    async def job(ctx, n):
        total = 0
        for s in range(steps):
            total += await ctx.step(f"step {s}", mark, n, s)
        return [total, await ctx.call(double, n)]

    return rt, job


async def work(args) -> None:
    rt, _ = build(args.db, args.steps, args.marks)
    await rt.worker(concurrency=args.concurrency, poll_interval=0.05).run()


async def main(args) -> int:
    marks = tempfile.mkdtemp(prefix="vsrt-load-")
    rt, job = build(args.db, args.steps, None)
    n, steps = args.invocations, args.steps
    before = sum((await rt.counts()).values())

    began = time.monotonic()
    ids = []
    for chunk in range(0, n, 200):
        ids += await asyncio.gather(*(rt.submit(job, i) for i in range(chunk, min(n, chunk + 200))))
    submit_s = time.monotonic() - began
    print(f"submitted {n} in {submit_s:.1f} s ({n / submit_s:.0f} a second)", flush=True)

    procs = [subprocess.Popen([sys.executable, __file__, "--db", args.db, "--steps", str(steps), "--marks", marks,
                               "--concurrency", str(args.concurrency), "--as-worker"]) for _ in range(args.workers)]
    began = time.monotonic()
    try:
        while True:
            counts = await rt.counts()
            done = counts.get("completed", 0) - 0
            if sum(counts.get(s, 0) for s in ("ready", "running", "suspended")) == 0:
                break
            if time.monotonic() - began > args.timeout:
                print(f"gave up after {args.timeout} s: {counts}")
                return 1
            await asyncio.sleep(0.5)
        run_s = time.monotonic() - began
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()

    total = 2 * n                                   # each job calls one more invocation
    step_count = n * steps + n
    print(f"{total} invocations, {step_count} steps in {run_s:.1f} s with {args.workers} worker processes: "
          f"{total / run_s:.0f} invocations a second, {step_count / run_s:.0f} steps a second")

    wrong = 0
    for start in range(0, n, 200):
        rows = await asyncio.gather(*(rt.get(i) for i in ids[start:start + 200]))
        for row in rows:
            i = row["input"]
            if row["status"] != "completed" or row["result"] != [i * steps + sum(range(steps)), i * 2]:
                wrong += 1
    seen: dict[str, int] = {}
    for path in glob.glob(os.path.join(marks, "*.marks")):
        for line in open(path):
            seen[line.strip()] = seen.get(line.strip(), 0) + 1
    twice = sum(1 for v in seen.values() if v > 1)
    missing = n * steps - len(seen)
    print(f"wrong results: {wrong}; steps run more than once: {twice}; steps never run: {missing}")

    began = time.monotonic()
    for _ in range(50):
        await rt._db(rt.store.claim, "probe", time.time(), 30.0, 20)
    print(f"looking for work with {before + total} ended invocations in the table: "
          f"{(time.monotonic() - began) / 50 * 1000:.1f} ms a look")
    rt.close()
    return 1 if wrong or twice or missing else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--db", required=True)
    ap.add_argument("--invocations", type=int, default=2000)
    ap.add_argument("--steps", type=int, default=3)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--concurrency", type=int, default=40)
    ap.add_argument("--timeout", type=float, default=900)
    ap.add_argument("--marks", help=argparse.SUPPRESS)
    ap.add_argument("--as-worker", action="store_true", help=argparse.SUPPRESS)
    a = ap.parse_args()
    if a.as_worker:
        try:
            asyncio.run(work(a))
        except KeyboardInterrupt:
            pass
    else:
        sys.exit(asyncio.run(main(a)))
