import asyncio

import pytest

from vsruntime import Cancelled, Conflict, InvocationFailed, OutcomeUnknown, StepFailed

from conftest import run, until, worker


def test_cancel_lets_the_handler_undo(rt):
    svc = rt.service("s")
    log = []

    @svc.handler()
    async def h(ctx, _):
        await ctx.step("reserve", lambda: log.append("reserve"))
        try:
            await ctx.wait_signal("never")
        except Cancelled:
            await ctx.step("release", lambda: log.append("release"))
            await ctx.sleep(0.2)                       # waits still work while undoing
            await ctx.step("tell", lambda: log.append("tell"))
            raise

    async def main():
        async with worker(rt):
            i = await rt.submit(h)
            await until(rt, i, "suspended")
            assert await rt.cancel(i)
            await until(rt, i, "cancelled")
            assert log == ["reserve", "release", "tell"]
            assert await rt.cancel(i) is False
    run(main())


def test_cancel_reaches_called_invocations(rt):
    svc = rt.service("s")
    ids = []

    @svc.handler()
    async def child(ctx, _):
        await ctx.step("id", lambda: ids.append(ctx.invocation_id))
        await ctx.sleep(60)

    @svc.handler()
    async def parent(ctx, _):
        await ctx.call(child)

    async def main():
        async with worker(rt):
            p = await rt.submit(parent)
            await until(rt, p, "suspended")
            while not ids:
                await asyncio.sleep(0.02)
            await until(rt, ids[0], "suspended")
            await rt.cancel(p)
            await until(rt, p, "cancelled")
            await until(rt, ids[0], "cancelled")
    run(main())


def test_cancel_before_it_starts(rt):
    svc = rt.service("s")
    ran = []

    @svc.handler()
    async def h(ctx, _):
        ran.append(1)

    async def main():
        i = await rt.submit(h)
        await rt.cancel(i)
        async with worker(rt):
            await until(rt, i, "cancelled")
        assert ran == []
    run(main())


def test_kill_ends_everything_at_once(rt):
    svc = rt.service("s")
    log = []

    @svc.handler()
    async def child(ctx, _):
        try:
            await ctx.sleep(60)
        finally:
            log.append("child unwound")

    @svc.handler()
    async def parent(ctx, _):
        try:
            await ctx.call(child)
        except Exception:
            log.append("parent handled")

    async def main():
        async with worker(rt):
            p = await rt.submit(parent)
            await until(rt, p, "suspended")
            await asyncio.sleep(0.3)
            before = list(log)
            assert await rt.kill(p)
            with pytest.raises(InvocationFailed) as err:
                await rt.result(p, 5)
            assert err.value.data["status"] == "killed"
            await asyncio.sleep(0.3)
            assert (await rt.counts()) == {"killed": 2}
            assert log == before and "parent handled" not in log
    run(main())


def test_pause_and_resume(rt):
    svc = rt.service("s")

    @svc.handler()
    async def waits(ctx, _):
        await ctx.sleep(0.3)
        return "done"

    @svc.handler()
    async def works(ctx, _):
        for n in range(200):
            await ctx.step(f"n{n}", asyncio.sleep, 0.02)
        return "done"

    async def main():
        async with worker(rt):
            a = await rt.submit(waits)
            await until(rt, a, "suspended")
            assert await rt.pause(a, "looking into it") == "paused"
            await asyncio.sleep(0.6)
            row = await rt.get(a)
            assert row["status"] == "paused" and row["pause_reason"] == "looking into it"
            await rt.resume(a)
            assert await rt.result(a, 10) == "done"
            with pytest.raises(Conflict):
                await rt.pause(a)

            b = await rt.submit(works)
            await until(rt, b, "running")
            assert await rt.pause(b) == "pausing"
            await until(rt, b, "paused")
            done_at_pause = len(await rt.journal(b))
            await asyncio.sleep(0.3)
            assert len(await rt.journal(b)) == done_at_pause < 200
            await rt.resume(b)
            assert await rt.result(b, 30) == "done"
    run(main(), 60)


@pytest.mark.parametrize("action", ["complete", "retry", "fail"])
def test_at_most_once_step_is_never_repeated_by_itself(rt, action):
    svc = rt.service("s")
    sends = []
    hang = [True]

    async def send():
        sends.append(1)
        if hang[0]:
            await asyncio.Event().wait()       # the process "dies" here, after the send went out
        return "sent"

    @svc.handler()
    async def h(ctx, _):
        try:
            return await ctx.step("send", send, at_most_once=True)
        except StepFailed as exc:
            return f"handled: {exc.message}"

    async def main():
        first = await worker(rt).start()
        i = await rt.submit(h)
        while not sends:
            await asyncio.sleep(0.02)
        await first.stop(abandon=True)
        hang[0] = False
        async with worker(rt):
            row = await until(rt, i, "paused")
            assert "outcome was not recorded" in row["pause_reason"]
            assert sends == [1]                 # not sent again
            assert row["attempt"] == 1
            await asyncio.sleep(0.3)
            assert sends == [1]
            if action == "complete":
                await rt.resolve_step(i, 0, "complete", value="sent (confirmed by hand)")
                assert await rt.result(i, 10) == "sent (confirmed by hand)"
                assert sends == [1]
            elif action == "retry":
                await rt.resolve_step(i, 0, "retry")
                assert await rt.result(i, 10) == "sent"
                assert sends == [1, 1]
            else:
                await rt.resolve_step(i, 0, "fail", message="it did not go out")
                assert await rt.result(i, 10) == "handled: it did not go out"
                assert sends == [1]
    run(main())


def test_at_most_once_failures(rt):
    svc = rt.service("s")
    tries = []

    def fails():
        tries.append(1)
        raise ConnectionError("refused")

    def unsure():
        raise OutcomeUnknown("timed out after sending")

    @svc.handler()
    async def known(ctx, _):
        try:
            await ctx.step("send", fails, at_most_once=True)
        except StepFailed:
            return len(tries)

    @svc.handler()
    async def unknown(ctx, _):
        return await ctx.step("send", unsure, at_most_once=True)

    async def main():
        async with worker(rt):
            assert await rt.call(known, timeout=10) == 1        # a failure is not tried again
            i = await rt.submit(unknown)
            await until(rt, i, "paused")
            with pytest.raises(Conflict):
                await rt.resolve_step(i, 5, "complete")
            await rt.resolve_step(i, 0, "complete", value="ok")
            assert await rt.result(i, 10) == "ok"
    run(main())


def test_stop_hands_work_back_and_a_dead_worker_is_replaced(rt):
    svc = rt.service("s")
    started = []
    hang = [True]

    async def work():
        started.append(1)
        if hang[0]:
            await asyncio.Event().wait()
        return "ok"

    @svc.handler()
    async def h(ctx, _):
        await ctx.step("before", lambda: started.append("before"))
        return await ctx.step("work", work)

    async def main():
        first = await worker(rt).start()
        i = await rt.submit(h)
        while 1 not in started:
            await asyncio.sleep(0.02)
        await first.stop()                                # a clean stop
        assert (await rt.get(i))["status"] == "ready"
        second = await worker(rt).start()
        while started.count(1) < 2:
            await asyncio.sleep(0.02)
        await second.stop(abandon=True)                   # a crash
        assert (await rt.get(i))["status"] == "running"
        hang[0] = False
        async with worker(rt):
            assert await rt.result(i, 10) == "ok"
        row = await rt.get(i)
        assert row["attempt"] == 1 and row["epoch"] == 3
        assert started == ["before", 1, 1, 1]
    run(main())


def test_purge(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        await ctx.step("x", lambda: 1)

    @svc.handler()
    async def waits(ctx, _):
        await ctx.wait_signal("never")

    async def main():
        async with worker(rt):
            done = await rt.submit(h)
            open_ = await rt.submit(waits)
            await rt.result(done, 10)
            await until(rt, open_, "suspended")
            assert await rt.purge(3600) == 0
            assert await rt.purge(-1) == 1
            assert await rt.journal(done) == []
            assert (await rt.get(open_))["status"] == "suspended"
    run(main())
