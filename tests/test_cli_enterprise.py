"""The command line for the enterprise features, run as real processes on a SQLite file."""
import json
import os
import signal
import subprocess
import sys
import textwrap
import time
import urllib.request

import pytest

APP = '''
import asyncio
from vsruntime import Runtime, TerminalError

rt = Runtime("sqlite:///{db}")
svc = rt.service("jobs")

@svc.handler()
async def wait(ctx, x=None):
    await ctx.step("words", lambda: [ctx.emit({{"type": "text", "text": w}}) for w in ("one ", "two")] and None)
    return await ctx.wait_signal("go")

@svc.handler()
async def tick(ctx, x=None):
    return x

@svc.handler()
async def boom(ctx, x=None):
    raise TerminalError("no stock", code="no_stock")

cart = rt.entity("cart")

@cart.handler()
async def add(ctx, item):
    await ctx.state.set("items", [item])
    return item
'''


@pytest.fixture
def app(tmp_path):
    (tmp_path / "cliapp.py").write_text(APP.format(db=tmp_path / "runs.db"))
    env = {**os.environ, "PYTHONPATH": str(tmp_path) + os.pathsep + os.environ.get("PYTHONPATH", ""), "USER": "pat",
           "LOGNAME": "pat"}
    env.pop("VSRT_DATABASE_URL", None)

    def vsrt(*args, ok=True):
        r = subprocess.run([sys.executable, "-m", "vsruntime.cli", *args], cwd=tmp_path, env=env, capture_output=True,
                           text=True, timeout=60)
        assert not ok or r.returncode == 0, r.stderr
        return r.stdout.strip()
    vsrt.env, vsrt.dir, vsrt.db = env, tmp_path, f"sqlite:///{tmp_path / 'runs.db'}"
    return vsrt


def _wait(fn, seconds=15):
    end = time.time() + seconds
    while time.time() < end:
        out = fn()
        if out:
            return out
        time.sleep(0.1)
    raise AssertionError("timed out")


def test_worker_stops_cleanly_on_sigterm_and_the_new_commands_work(app):
    db = ["--db", app.db]
    w = subprocess.Popen([sys.executable, "-m", "vsruntime.cli", "worker", "cliapp:rt", "--health-port", "58123",
                          "--health-host", "127.0.0.1"], cwd=app.dir, env=app.env, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, text=True)
    try:
        assert "worker started" in w.stdout.readline()
        def healthy():
            try:
                return json.load(urllib.request.urlopen("http://127.0.0.1:58123/", timeout=2))
            except OSError:                      # not listening yet
                return None
        health = _wait(healthy)
        assert health["ok"] is True

        ids = [app("invoke", "cliapp:rt", "jobs.wait", "--namespace", "team-a") for _ in range(3)]
        other = app("invoke", "cliapp:rt", "jobs.wait")
        _wait(lambda: app("ls", *db, "--status", "suspended").count("suspended") == 4)
        assert app("namespaces", *db).split() == ["default", "team-a"]
        assert app("ls", *db, "--namespace", "default").count("jobs.wait") == 1
        assert app("ls", *db, "--namespace", "team-a").count("(team-a)") == 3 and app("ls", *db).count("jobs.wait") == 4
        assert json.loads(app("counts", *db, "--namespace", "team-a"))["suspended"] == 3

        assert app("bulk", "cancel", *db, "--status", "suspended", "--namespace", "team-a", "--dry-run") == "3 would be changed"
        assert app("bulk", "cancel", *db, "--status", "suspended", "--namespace", "team-a") == "3 of 3 changed"
        _wait(lambda: app("ls", *db, "--namespace", "team-a", "--status", "cancelled").count("cancelled") == 3)
        assert app("ls", *db, "--status", "suspended").count(other) == 1                 # the other namespace was not touched

        app("signal", *db, other, "go", "--payload", '"done"')
        _wait(lambda: "completed" in app("ls", *db, "--status", "completed"))
        assert app("tail", *db, other) == "one two"                                      # what it streamed, kept until it is purged

        assert app("schedule-set", "--app", "cliapp:rt", "ticker", "jobs.tick", "--every", "1s", "--input", "7") == "schedule set"
        assert "every 1s" in app("schedules", *db)
        _wait(lambda: "jobs.tick" in app("ls", *db, "--handler", "tick"))
        assert app("schedule-pause", *db, "ticker") == "paused" and "paused" in app("schedules", *db)
        assert app("schedule-resume", *db, "ticker") == "resumed"
        assert app("schedule-rm", *db, "ticker") == "removed" and app("schedules", *db) == "no schedules"

        app("invoke", "cliapp:rt", "cart.add", "--key", "sam", "--input", '"pear"', "--wait", "10")
        assert json.loads(app("state", *db, "cart", "sam")) == {"items": ["pear"]}
        assert app("erase", *db, "cart", "sam").startswith("erased 1 invocations")
        assert json.loads(app("state", *db, "cart", "sam")) == {}

        audit = app("audit", *db, "--limit", "100")
        assert "cli:pat" in audit                                                        # the command line is on the record
        for action in ("bulk cancel", "schedule set", "schedule remove", "erase", "start", "signal"):
            assert action in audit, action
        assert app("alerts", *db) == "no alerts"
        app("invoke", "cliapp:rt", "jobs.boom", "--wait", "10")
        assert "failed" in app("alerts", *db) and "jobs.boom" in app("alerts", *db)
        name, _, key = app("keygen", "--name", "k1").partition(":")
        import base64
        assert name == "k1" and len(base64.b64decode(key)) == 32

        held = app("invoke", "cliapp:rt", "jobs.wait")
        _wait(lambda: held in app("ls", *db, "--status", "suspended"))
        w.send_signal(signal.SIGTERM)                                                    # what a container runtime sends
        assert w.wait(15) == 0
        assert "stopping" in w.stdout.read()
        with pytest.raises(Exception):
            urllib.request.urlopen("http://127.0.0.1:58123/", timeout=1)
    finally:
        if w.poll() is None:
            w.kill()
