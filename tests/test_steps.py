import pytest

from vsruntime import InvocationFailed, RetryPolicy, StepFailed, TerminalError

from conftest import QUICK, run, until, worker


def test_step_runs_once_across_replays(rt):
    svc = rt.service("s")
    seen = []

    @svc.handler()
    async def h(ctx, x):
        a = await ctx.step("a", lambda: seen.append("a") or x + 1)
        await ctx.sleep(0.2)
        b = await ctx.step("b", lambda: seen.append("b") or a * 2)
        await ctx.sleep(0.2)
        return {"a": a, "b": b, "id": ctx.uuid(), "r": ctx.random.random()}

    async def main():
        async with worker(rt):
            i = await rt.submit(h, 1)
            out = await rt.result(i, 10)
            assert out["a"] == 2 and out["b"] == 4
            assert seen == ["a", "b"]
            kinds = [(e["kind"], e["status"]) for e in await rt.journal(i)]
            assert kinds == [("step", "done"), ("sleep", "done"), ("step", "done"), ("sleep", "done")]
    run(main())


def test_step_retries_then_succeeds(rt):
    svc = rt.service("s")
    tries = []

    def flaky():
        tries.append(1)
        if len(tries) < 3:
            raise ConnectionError("down")
        return "ok"

    @svc.handler()
    async def h(ctx, _):
        return await ctx.step("flaky", flaky)

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == "ok"
            assert len(tries) == 3
    run(main())


def test_long_retry_delay_parks_the_invocation(rt):
    svc = rt.service("s")
    tries = []

    def flaky():
        tries.append(1)
        if len(tries) < 3:
            raise ConnectionError("down")
        return "ok"

    @svc.handler()
    async def h(ctx, _):
        return await ctx.step("flaky", flaky, retry=RetryPolicy(max_attempts=5, initial_delay=0.2, factor=1, jitter=0))

    async def main():
        async with worker(rt):
            i = await rt.submit(h)
            assert await rt.result(i, 10) == "ok"
            assert len(tries) == 3
            entry = (await rt.journal(i))[0]
            assert entry["data"]["attempts"] == 2
    run(main())


def test_saga_undoes_earlier_steps(rt):
    svc = rt.service("s")
    log = []

    def boom():
        raise RuntimeError("no rooms")

    @svc.handler()
    async def trip(ctx, _):
        undo = []
        try:
            await ctx.step("flight", lambda: log.append("book flight"))
            undo.append(("cancel flight", lambda: log.append("cancel flight")))
            await ctx.step("car", lambda: log.append("book car"))
            undo.append(("cancel car", lambda: log.append("cancel car")))
            await ctx.step("hotel", boom)
        except TerminalError as exc:
            for name, fn in reversed(undo):
                await ctx.step(name, fn)
            raise TerminalError(f"trip not booked: {exc.message}")

    async def main():
        async with worker(rt):
            with pytest.raises(InvocationFailed) as err:
                await rt.call(trip, timeout=10)
            assert "trip not booked" in str(err.value)
            assert log == ["book flight", "book car", "cancel car", "cancel flight"]
    run(main())


def test_step_failed_can_be_caught(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        try:
            await ctx.step("bad", lambda: 1 / 0)
        except StepFailed as exc:
            return exc.code
    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == "step_failed"
    run(main())


def test_handler_error_retries_without_repeating_steps(rt):
    svc = rt.service("s")
    seen, runs = [], []

    @svc.handler(retry=QUICK)
    async def h(ctx, _):
        await ctx.step("once", lambda: seen.append(1))
        runs.append(1)
        if len(runs) < 3:
            raise ValueError("bug")
        return ctx.attempt

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == 2
            assert seen == [1] and len(runs) == 3
    run(main())


def test_retries_run_out(rt):
    svc = rt.service("s")

    @svc.handler(retry=QUICK)
    async def fails(ctx, _):
        raise ValueError("always")

    fixed = []

    @svc.handler(retry=QUICK, on_exhausted="pause")
    async def pauses(ctx, _):
        if not fixed:
            raise ValueError("until fixed")
        return "done"

    async def main():
        async with worker(rt):
            with pytest.raises(InvocationFailed) as err:
                await rt.call(fails, timeout=10)
            assert err.value.data["error"]["code"] == "retries_exhausted"
            i = await rt.submit(pauses)
            row = await until(rt, i, "paused")
            assert "gave up after 3" in row["pause_reason"]
            fixed.append(1)
            await rt.resume(i)
            assert await rt.result(i, 10) == "done"
    run(main())


def test_result_must_be_json(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        await ctx.step("obj", lambda: object())

    async def main():
        async with worker(rt):
            with pytest.raises(InvocationFailed) as err:
                await rt.call(h, timeout=10)
            assert err.value.data["error"]["code"] == "not_json"
    run(main())


def test_changed_code_is_detected(rt):
    svc = rt.service("s")
    name = ["first"]

    @svc.handler()
    async def h(ctx, _):
        await ctx.step(name[0], lambda: 1)
        name[0] = "second"
        await ctx.sleep(0.2)

    async def main():
        async with worker(rt):
            with pytest.raises(InvocationFailed) as err:
                await rt.call(h, timeout=10)
            assert err.value.data["error"]["code"] == "non_deterministic"
    run(main())


def test_async_step_and_timeout(rt):
    import asyncio
    svc = rt.service("s")

    async def slow():
        await asyncio.sleep(5)

    async def quick(a, b=0):
        return a + b

    @svc.handler()
    async def h(ctx, _):
        total = await ctx.step("quick", quick, 1, b=2)
        try:
            await ctx.step("slow", slow, timeout=0.05, retry=RetryPolicy(max_attempts=1))
        except StepFailed:
            return total

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == 3
    run(main())
