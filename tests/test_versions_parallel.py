"""Handler versions, the in-handler change guard, steps side by side, and upgrades of the tables."""
import asyncio
import time

import pytest

from vsruntime import InvocationFailed, Runtime, TerminalError
from vsruntime.store.base import SCHEMA_VERSION

from conftest import run, until, worker


def deploy(store_url, build):
    """A second copy of the application on the same database: what a new deployment is."""
    rt = Runtime(store_url)
    return rt, build(rt)


def test_in_flight_invocations_finish_on_the_version_they_started_on(rt, store_url):
    @rt.service("orders").handler("place")
    async def place_v1(ctx, order):
        a = await ctx.step("charge", lambda: "charged")
        await ctx.wait_signal("go")
        return ["v1", a, await ctx.step("ship", lambda: "shipped")]

    def build(new):
        svc = new.service("orders")

        @svc.handler("place", version="1", current=False)
        async def old(ctx, order):
            a = await ctx.step("charge", lambda: "charged again?")
            await ctx.wait_signal("go")
            return ["v1", a, await ctx.step("ship", lambda: "shipped")]

        @svc.handler("place", version="2")
        async def place(ctx, order):          # reordered: this would not replay the old journal
            s = await ctx.step("ship", lambda: "shipped")
            return ["v2", s, await ctx.step("charge", lambda: "charged")]
        return place

    async def main():
        async with worker(rt):
            old_id = await rt.submit(place_v1, {})
            await until(rt, old_id, "suspended")
        new, place = deploy(store_url, build)
        try:
            async with worker(new):
                await new.signal(old_id, "go")
                assert await new.result(old_id, 10) == ["v1", "charged", "shipped"]
                assert await new.call(place, {}, timeout=10) == ["v2", "shipped", "charged"]
                assert (await new.get(old_id))["handler_version"] == "1"
        finally:
            new.close()
    run(main())


def test_not_started_moves_to_the_current_version_and_started_waits_for_its_own(rt, store_url):
    @rt.service("s").handler("h")
    async def h1(ctx, _):
        await ctx.step("a", lambda: 1)
        await ctx.wait_signal("go")
        return "v1"

    def build(new):
        @new.service("s").handler("h", version="2")
        async def h2(ctx, _):
            return "v2"
        return h2

    async def main():
        async with worker(rt):
            started = await rt.submit(h1)
            await until(rt, started, "suspended")
        waiting = await rt.submit(h1)                 # never picked up by the old code
        new, _ = deploy(store_url, build)
        try:
            async with worker(new):
                assert await new.result(waiting, 10) == "v2"
                assert (await new.get(waiting))["handler_version"] == "2"
                await new.signal(started, "go")
                await asyncio.sleep(0.5)
                row = await new.get(started)          # left alone for a worker that has version 1
                assert row["status"] == "ready" and row["handler_version"] == "1"
                assert [e["name"] for e in await new.journal(started)] == ["a", "go"]
        finally:
            new.close()
        async with worker(rt):
            assert await rt.result(started, 10) == "v1"
    run(main())


def test_patched_guards_a_change_inside_one_handler(rt, store_url):
    @rt.service("s").handler("h")
    async def before(ctx, _):
        await ctx.step("a", lambda: 1)
        await ctx.wait_signal("go")
        return ["old path"]

    def build(new):
        @new.service("s").handler("h")
        async def after(ctx, _):
            out = []
            await ctx.step("a", lambda: 1)
            if await ctx.patched("add-check"):
                out.append(await ctx.step("check", lambda: "checked"))
            await ctx.wait_signal("go")
            return out or ["old path"]
        return after

    async def main():
        async with worker(rt):
            old_id = await rt.submit(before)
            await until(rt, old_id, "suspended")
        new, after = deploy(store_url, build)
        try:
            async with worker(new):
                new_id = await new.submit(after)
                await until(new, new_id, "suspended")       # replays through the guard after the signal
                await new.signal(old_id, "go")
                await new.signal(new_id, "go")
                assert await new.result(old_id, 10) == ["old path"]
                assert await new.result(new_id, 10) == ["checked"]
                assert [e["kind"] for e in await new.journal(new_id)] == ["step", "patch", "step", "signal"]
        finally:
            new.close()
    run(main())


def test_changed_code_error_says_what_to_do_and_restart_runs_the_new_code(rt):
    svc = rt.service("s")
    name = ["first"]

    @svc.handler()
    async def h(ctx, x):
        await ctx.step(name[0], lambda: 1)
        if name[0] == "first":
            name[0] = "second"
            await ctx.sleep(0.1)
        return [name[0], x]

    async def main():
        async with worker(rt):
            inv = await rt.submit(h, 7)
            with pytest.raises(InvocationFailed) as err:
                await rt.result(inv, 10)
            assert "ctx.patched" in err.value.data["error"]["message"]
            again = await rt.restart(inv)
            assert again != inv and await rt.result(again, 10) == ["second", 7]
    run(main())


def test_steps_started_together_run_at_the_same_time_and_replay_in_order(rt):
    svc = rt.service("s")
    runs = []

    async def slow(n):
        runs.append(n)
        await asyncio.sleep(0.4)
        return n * 10

    @svc.handler()
    async def h(ctx, _):
        out = await asyncio.gather(*(ctx.step(f"part {n}", slow, n) for n in range(6)))
        await ctx.sleep(0.2)                      # parks; the replay must read all six back
        return out + [await ctx.step("after", lambda: "end")]

    async def main():
        async with worker(rt):
            began = time.monotonic()
            inv = await rt.submit(h)
            await until(rt, inv, "suspended")
            assert time.monotonic() - began < 1.6           # six steps of 0.4 s, one after another, is 2.4 s
            assert await rt.result(inv, 10) == [0, 10, 20, 30, 40, 50, "end"]
            assert sorted(runs) == list(range(6))           # each ran once, none again on replay
            assert [e["name"] for e in await rt.journal(inv)][:6] == [f"part {n}" for n in range(6)]
    run(main())


def test_one_failing_step_does_not_lose_the_others(rt):
    svc = rt.service("s")
    done = []

    async def work(n):
        await asyncio.sleep(0.05 * n)
        if n == 1:
            raise TerminalError("no")
        done.append(n)
        return n

    @svc.handler()
    async def h(ctx, _):
        results = await asyncio.gather(*(ctx.step(f"p{n}", work, n) for n in range(4)), return_exceptions=True)
        return [r if isinstance(r, int) else "failed" for r in results]

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == [0, "failed", 2, 3]
            assert sorted(done) == [0, 2, 3]
    run(main())


def test_tables_made_by_the_first_release_are_brought_up_to_date(tmp_path):
    import sqlite3

    from vsruntime.store.base import SCHEMA
    path = tmp_path / "old.db"
    con = sqlite3.connect(path)
    for stmt in SCHEMA:
        con.execute(stmt)
    con.execute("INSERT INTO vsrt_meta (k, v) VALUES ('schema_version', '1')")
    con.execute("INSERT INTO vsrt_invocations (id, service, handler, exclusive, status, order_at, next_run_at, "
                "created_at, updated_at) VALUES ('old1', 's', 'h', 0, 'ready', 1, 1, 1, 1)")
    con.commit()
    con.close()

    rt = Runtime(f"sqlite:///{path}")

    @rt.service("s").handler("h", version="3")
    async def h(ctx, _):
        return "ran"

    async def main():
        async with worker(rt):
            assert await rt.result("old1", 10) == "ran"        # a row with no version runs on the current code
        assert rt.store.schema_version() == SCHEMA_VERSION
    try:
        run(main())
    finally:
        rt.close()
    con = sqlite3.connect(path)
    con.execute("UPDATE vsrt_meta SET v='999' WHERE k='schema_version'")
    con.commit()
    con.close()
    newer = Runtime(f"sqlite:///{path}")
    with pytest.raises(RuntimeError, match="newer version"):
        run(newer.init())
    newer.close()
