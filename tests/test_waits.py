import asyncio

from vsruntime import Rejected, WaitTimeout

from conftest import run, until, worker


def test_sleep_parks_and_frees_the_worker(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        await ctx.sleep(0.5)
        return "woke"

    async def main():
        async with worker(rt, concurrency=1):
            first = await rt.submit(h)
            await until(rt, first, "suspended")
            # the only slot is free again while the first one sleeps
            second = await rt.submit(h)
            await until(rt, second, "suspended")
            assert await rt.result(first, 10) == "woke"
            assert await rt.result(second, 10) == "woke"
    run(main())


def test_signal_before_and_after_the_wait(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        await ctx.sleep(0.3)
        a = await ctx.wait_signal("go")
        b = await ctx.wait_signal("go")
        c = await ctx.wait_signal("other")
        return [a, b, c]

    async def main():
        async with worker(rt):
            i = await rt.submit(h)
            await rt.signal(i, "go", 1)          # arrives before the handler asks
            await rt.signal(i, "other", "x")
            await asyncio.sleep(0.6)
            assert (await rt.get(i))["status"] == "suspended"
            await rt.signal(i, "go", 2)
            assert await rt.result(i, 10) == [1, 2, "x"]
            assert await rt.signal(i, "go", 3) is False   # ended
    run(main())


def test_wait_times_out(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        try:
            await ctx.wait_signal("never", timeout=0.3)
        except WaitTimeout:
            return "timed out"

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == "timed out"
    run(main())


def test_callback_resolve_and_reject(rt):
    svc = rt.service("s")
    ids = []

    @svc.handler()
    async def h(ctx, _):
        cb = ctx.callback()
        await ctx.step("hand out", lambda: ids.append(cb.id))
        first = await cb.result()
        cb2 = ctx.callback()
        await ctx.step("hand out again", lambda: ids.append(cb2.id))
        try:
            await cb2.result()
        except Rejected as exc:
            return [first, exc.message]

    async def main():
        async with worker(rt):
            i = await rt.submit(h)
            await until(rt, i, "suspended")
            assert await rt.resolve_callback(ids[0], {"approved": True})
            while len(ids) < 2:
                await asyncio.sleep(0.02)
            await rt.reject_callback(ids[1], "not allowed")
            assert await rt.result(i, 10) == [{"approved": True}, "not allowed"]
    run(main())


def test_wait_any_between_a_signal_and_a_timer(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, limit):
        approval = await ctx.signal_future("approve")
        timer = await ctx.timer(limit)
        first = await ctx.wait_any(approval, timer)
        if first == 0:
            return {"approved": await approval}
        return "expired"

    async def main():
        async with worker(rt):
            a = await rt.submit(h, 30)
            b = await rt.submit(h, 0.3)
            await until(rt, a, "suspended")
            await rt.signal(a, "approve", "yes")
            assert await rt.result(a, 10) == {"approved": "yes"}
            assert await rt.result(b, 10) == "expired"
    run(main())


def test_wait_all(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        x = await ctx.signal_future("x")
        y = await ctx.signal_future("y")
        t = await ctx.timer(0.2)
        return await ctx.wait_all(x, y, t)

    async def main():
        async with worker(rt):
            i = await rt.submit(h)
            await rt.signal(i, "y", 2)
            await until(rt, i, "suspended")
            await rt.signal(i, "x", 1)
            assert await rt.result(i, 10) == [1, 2, None]
    run(main())


def test_steps_started_side_by_side_run_in_a_fixed_order(rt):
    svc = rt.service("s")
    seen = []

    async def work(n):
        seen.append(n)
        await asyncio.sleep(0.01 * (3 - n))
        return n * 10

    @svc.handler()
    async def h(ctx, _):
        first = await asyncio.gather(*(ctx.step(f"w{n}", work, n) for n in range(3)))
        await ctx.sleep(0.2)
        second = await asyncio.gather(*(ctx.step(f"x{n}", work, n + 3) for n in range(3)))
        return [first, second]

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == [[0, 10, 20], [30, 40, 50]]
            assert seen == [0, 1, 2, 3, 4, 5]          # each ran once, across the replay
    run(main())


def test_a_step_cannot_use_the_context(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        async def inner():
            await ctx.sleep(1)
        try:
            await ctx.step("outer", inner)
        except Exception as exc:
            return exc.code

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == "step_failed"
    run(main())
