"""A worker process the crash test starts and kills."""
import asyncio
import os
import pathlib
import time

from vsruntime import Runtime

rt = Runtime(os.environ["VSRT_DB"])
log = pathlib.Path(os.environ["VSRT_LOG"])
marker = pathlib.Path(os.environ["VSRT_LOG"] + ".marker")
jobs = rt.service("jobs")


def note(text):
    with log.open("a") as f:
        f.write(text + "\n")
    return text


def second():
    note("b started")
    if not marker.exists():
        marker.write_text("x")
        time.sleep(600)          # the process is killed while it is here
    return note("b")


@jobs.handler()
async def job(ctx, _):
    a = await ctx.step("a", note, "a")
    await ctx.sleep(0.2)
    b = await ctx.step("b", second)
    c = await ctx.step("c", note, "c")
    return [a, b, c]


if __name__ == "__main__":
    asyncio.run(rt.worker(poll_interval=0.05, lease_seconds=1.5).run())
