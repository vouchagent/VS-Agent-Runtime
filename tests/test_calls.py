import asyncio

import pytest

from vsruntime import InvocationFailed, TerminalError

from conftest import run, until, worker


def test_call_and_fan_out(rt):
    svc = rt.service("s")

    @svc.handler()
    async def square(ctx, n):
        await ctx.sleep(0.1)
        return n * n

    @svc.handler()
    async def parent(ctx, numbers):
        one = await ctx.call(square, 3)
        handles = [await ctx.spawn(square, n) for n in numbers]
        return [one, await ctx.wait_all(*handles)]

    async def main():
        async with worker(rt):
            assert await rt.call(parent, [1, 2, 3, 4], timeout=15) == [9, [1, 4, 9, 16]]
            assert (await rt.counts())["completed"] == 6
    run(main())


def test_child_failure_reaches_the_caller(rt):
    svc = rt.service("s")

    @svc.handler()
    async def bad(ctx, _):
        raise TerminalError("refused", code="refused")

    @svc.handler()
    async def parent(ctx, _):
        try:
            await ctx.call(bad)
        except InvocationFailed as exc:
            return [exc.message, exc.data["status"], exc.data["error"]["code"]]

    async def main():
        async with worker(rt):
            assert await rt.call(parent, timeout=10) == ["refused", "failed", "refused"]
    run(main())


def test_send_now_and_later(rt):
    svc = rt.service("s")
    seen = []

    @svc.handler()
    async def note(ctx, text):
        await ctx.step("note", lambda: seen.append(text))

    @svc.handler()
    async def parent(ctx, _):
        a = await ctx.send(note, "now")
        b = await ctx.send(note, "later", delay=0.5)
        return [a, b]

    async def main():
        async with worker(rt):
            a, b = await rt.call(parent, timeout=10)
            await rt.result(a, 10)
            assert seen == ["now"]
            assert (await rt.get(b))["status"] == "ready"
            await rt.result(b, 10)
            assert seen == ["now", "later"]
    run(main())


def test_idempotency_key_starts_once(rt):
    svc = rt.service("s")
    runs = []

    @svc.handler()
    async def pay(ctx, amount):
        await ctx.step("charge", lambda: runs.append(amount))
        return ctx.idempotency_key

    async def main():
        async with worker(rt):
            ids = await asyncio.gather(*(rt.submit(pay, 10, idempotency_key="order-1") for _ in range(8)))
            assert len(set(ids)) == 1
            assert await rt.result(ids[0], 10) == "order-1"
            other = await rt.submit(pay, 10, idempotency_key="order-2")
            await rt.result(other, 10)
            assert runs == [10, 10]
    run(main())


def test_attach_and_signal_between_invocations(rt):
    svc = rt.service("s")

    @svc.handler()
    async def waiter(ctx, _):
        return await ctx.wait_signal("hello")

    @svc.handler()
    async def other(ctx, target):
        await ctx.signal(target, "hello", {"from": ctx.invocation_id})
        handle = await ctx.attach(target)
        return await handle

    async def main():
        async with worker(rt):
            w = await rt.submit(waiter)
            await until(rt, w, "suspended")
            o = await rt.submit(other, w)
            assert await rt.result(o, 10) == {"from": o}
    run(main())


def test_headers_and_input_checks(rt):
    svc = rt.service("s")
    ent = rt.entity("e")

    @svc.handler()
    async def h(ctx, _):
        return ctx.headers

    @ent.handler()
    async def k(ctx, _):
        return ctx.key

    async def main():
        async with worker(rt):
            assert await rt.call(h, headers={"tenant": "a"}, timeout=10) == {"tenant": "a"}
            with pytest.raises(ValueError):
                await rt.submit(k)
            with pytest.raises(ValueError):
                await rt.submit(h, key="x")
            with pytest.raises(TerminalError):
                await rt.submit(h, object())
            assert await rt.call("e.k", key="abc", timeout=10) == "abc"
    run(main())
