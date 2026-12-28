"""Limits by tenant and by a shared dependency.

    python examples/flow_control.py
"""
import asyncio
import time

from vsruntime import Runtime

rt = Runtime("sqlite://")
jobs = rt.service("jobs")
running = {}
peak = {}


async def work(tenant):
    running[tenant] = running.get(tenant, 0) + 1
    peak[tenant] = max(peak.get(tenant, 0), running[tenant])
    await asyncio.sleep(0.2)
    running[tenant] -= 1


@jobs.handler(limits=["model:large"])            # every job also counts against the shared model
async def summarize(ctx, tenant):
    await ctx.step("call the model", work, tenant)


async def main():
    await rt.set_limit("tenant:*", max_concurrent=2)        # each tenant: two at once
    await rt.set_limit("tenant:big", max_concurrent=6)      # one tenant has a bigger allowance
    await rt.set_limit("model:large", max_concurrent=7)     # the model: seven at once in total
    started = time.monotonic()
    async with rt.worker(concurrency=50):
        ids = [await rt.submit(summarize, t, limits=[f"tenant:{t}"])
               for t in ["acme"] * 10 + ["globex"] * 10 + ["big"] * 20]
        for i in ids:
            await rt.result(i, timeout=60)
    print("most running at once, by tenant:", peak)
    print(f"40 jobs in {time.monotonic() - started:.1f}s")


if __name__ == "__main__":
    asyncio.run(main())
