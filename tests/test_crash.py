import asyncio
import os
import pathlib
import signal
import subprocess
import sys
import time

from vsruntime import Runtime

from conftest import run, worker

HERE = pathlib.Path(__file__).parent


def test_a_killed_process_is_picked_up_where_it_stopped(store_url, tmp_path):
    log = tmp_path / "effects.log"
    env = dict(os.environ, VSRT_DB=store_url, VSRT_LOG=str(log))
    os.environ.update(VSRT_DB=store_url, VSRT_LOG=str(log))
    sys.path.insert(0, str(HERE))
    import importlib
    import crash_app
    importlib.reload(crash_app)

    def start():
        return subprocess.Popen([sys.executable, str(HERE / "crash_app.py")], env=env)

    first = start()
    second = None
    try:
        inv = run(crash_app.rt.submit(crash_app.job))
        marker = pathlib.Path(str(log) + ".marker")
        end = time.time() + 20
        while not marker.exists():
            assert time.time() < end, "the first worker never reached step b"
            time.sleep(0.05)
        first.send_signal(signal.SIGKILL)
        first.wait()
        assert run(crash_app.rt.get(inv))["status"] == "running"     # nobody told the store
        second = start()
        assert run(crash_app.rt.result(inv, 30)) == ["a", "b", "c"]
        lines = log.read_text().split()
        assert lines.count("a") == 1 and lines.count("c") == 1
        assert log.read_text().count("b started") == 2              # the step in flight ran again
        row = run(crash_app.rt.get(inv))
        assert row["attempt"] == 1
    finally:
        for p in (first, second):
            if p and p.poll() is None:
                p.kill()
                p.wait()
        crash_app.rt.close()


def test_many_workers_run_each_step_once(rt):
    svc = rt.service("s")
    seen = []

    @svc.handler()
    async def child(ctx, n):
        await ctx.step("mark", lambda: seen.append(("child", n)))
        await ctx.sleep(0.05)
        return n

    @svc.handler()
    async def h(ctx, n):
        await ctx.step("mark", lambda: seen.append(("h", n)))
        got = await ctx.call(child, n)
        await ctx.sleep(0.06)
        await ctx.step("mark again", lambda: seen.append(("h2", got)))
        return got

    async def main():
        workers = [await worker(rt, concurrency=5).start() for _ in range(4)]
        ids = [await rt.submit(h, n) for n in range(40)]
        assert sorted([await rt.result(i, 60) for i in ids]) == list(range(40))
        for w in workers:
            await w.stop()
        assert len(seen) == 120 and len(set(seen)) == 120
        assert await rt.counts() == {"completed": 80}
    run(main(), 90)
