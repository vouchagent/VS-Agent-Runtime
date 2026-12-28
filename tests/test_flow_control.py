import asyncio
import time

import pytest

from conftest import run, until, worker


def test_concurrency_limit_per_scope(rt):
    svc = rt.service("s")
    active = {"acme": 0, "other": 0}
    peak = {"acme": 0, "other": 0}

    async def work(tenant):
        active[tenant] += 1
        peak[tenant] = max(peak[tenant], active[tenant])
        await asyncio.sleep(0.05)
        active[tenant] -= 1

    @svc.handler()
    async def job(ctx, tenant):
        await ctx.step("work", work, tenant)
        return tenant

    async def main():
        await rt.set_limit("tenant:acme", max_concurrent=2)
        async with worker(rt), worker(rt):
            ids = [await rt.submit(job, "acme", limits=["tenant:acme"]) for _ in range(12)]
            ids += [await rt.submit(job, "other", limits=["tenant:other"]) for _ in range(12)]
            for i in ids:
                await rt.result(i, 30)
        assert peak["acme"] == 2          # held to its limit
        assert peak["other"] > 2          # a scope with no limit is not held back
        assert await rt.scope_usage("tenant:acme") == {"running": 0, "waiting": 0, "parked": 0}
    run(main(), 60)


def test_limits_combine_and_wildcards_apply(rt):
    svc = rt.service("s")
    active, peak = [0], [0]
    per_user = {}

    async def work(user):
        active[0] += 1
        per_user[user] = per_user.get(user, 0) + 1
        peak[0] = max(peak[0], active[0])
        assert per_user[user] <= 1
        await asyncio.sleep(0.03)
        per_user[user] -= 1
        active[0] -= 1

    @svc.handler(limits=["model:large"])
    async def job(ctx, user):
        await ctx.step("work", work, user)

    async def main():
        await rt.set_limit("model:large", max_concurrent=3)     # a shared dependency
        await rt.set_limit("user:*", max_concurrent=1)          # each user, one at a time
        await rt.set_limit("user:vip", max_concurrent=1)
        async with worker(rt):
            ids = [await rt.submit(job, f"u{n % 5}", limits=[f"user:u{n % 5}"]) for n in range(20)]
            for i in ids:
                await rt.result(i, 30)
        assert peak[0] == 3
        assert [l["scope"] for l in await rt.limits()] == ["model:large", "user:*", "user:vip"]
    run(main(), 60)


def test_parked_invocations_hold_no_place_and_others_are_not_blocked(rt):
    svc = rt.service("s")

    @svc.handler()
    async def waits(ctx, _):
        await ctx.wait_signal("go")
        return "done"

    @svc.handler()
    async def quick(ctx, _):
        return "quick"

    async def main():
        await rt.set_limit("q", max_concurrent=1)
        async with worker(rt):
            ids = [await rt.submit(waits, limits=["q"]) for _ in range(3)]
            for i in ids:
                await until(rt, i, "suspended")      # all three got in, one after another
            assert (await rt.scope_usage("q"))["parked"] == 3
            await rt.set_limit("q", max_concurrent=0)            # close the gate
            held = [await rt.submit(quick, limits=["q"]) for _ in range(40)]
            free = await rt.submit(quick)
            assert await rt.result(free, 10) == "quick"          # not stuck behind the held ones
            assert (await rt.scope_usage("q"))["waiting"] == 40
            assert await rt.remove_limit("q")
            for i in held:
                assert await rt.result(i, 30) == "quick"
            for i in ids:
                await rt.signal(i, "go")
                assert await rt.result(i, 10) == "done"
    run(main(), 60)


def test_rate_limit(rt):
    svc = rt.service("s")
    starts = []

    @svc.handler(limits=["api"])
    async def job(ctx, _):
        await ctx.step("mark", lambda: starts.append(time.monotonic()))
        await ctx.sleep(0.1)              # coming back from a wait is not a new start

    async def main():
        await rt.set_limit("api", rate=(3, 1.0))
        with pytest.raises(ValueError):
            await rt.set_limit("api")
        with pytest.raises(ValueError):
            await rt.submit(job, limits=["tenant:*"])
        async with worker(rt):
            ids = [await rt.submit(job) for _ in range(7)]
            for i in ids:
                await rt.result(i, 30)
        starts.sort()
        assert starts[3] - starts[0] >= 0.9 and starts[6] - starts[3] >= 0.9
        assert starts[2] - starts[0] < 0.5
    run(main(), 60)
