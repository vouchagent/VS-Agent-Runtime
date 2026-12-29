import asyncio
import os

import pytest

from vsruntime import RetryPolicy, Runtime

PG = os.environ.get("VSRT_TEST_POSTGRES_URL")
TABLES = ["vsrt_invocations", "vsrt_journal", "vsrt_signals", "vsrt_state", "vsrt_promises", "vsrt_meta",
          "vsrt_inv_scopes", "vsrt_limits", "vsrt_limit_starts", "vsrt_audit", "vsrt_schedules", "vsrt_alerts",
          "vsrt_stream", "vsrt_remote_handlers", "vsrt_tags", "vsrt_approvals", "vsrt_sessions",
          "vsrt_session_msgs", "vsrt_budgets", "vsrt_usage"]
FAST = RetryPolicy(max_attempts=3, initial_delay=0.01, jitter=0)
QUICK = RetryPolicy(max_attempts=3, initial_delay=0.02, max_delay=0.05, jitter=0)


@pytest.fixture(params=["sqlite"] + (["postgres"] if PG else []))
def store_url(request, tmp_path):
    if request.param == "sqlite":
        return f"sqlite:///{tmp_path}/runs.db"
    import psycopg

    with psycopg.connect(PG, autocommit=True) as conn:
        for table in TABLES:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
    return PG


@pytest.fixture
def rt(store_url):
    runtime = Runtime(store_url)
    yield runtime
    runtime.close()


def worker(rt, **kw):
    opts = dict(poll_interval=0.02, lease_seconds=1.0, inline_wait=0.05, recheck_interval=0.1, step_retry=FAST)
    opts.update(kw)
    return rt.worker(**opts)


def run(coro, timeout=40):
    return asyncio.run(asyncio.wait_for(coro, timeout))


async def until(rt, inv_id, status, timeout=10):
    """Wait until the invocation reaches a status."""
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while True:
        row = await rt.get(inv_id)
        if row["status"] == status:
            return row
        if loop.time() > end:
            raise AssertionError(f"{inv_id} is {row['status']}, wanted {status}: {row}")
        await asyncio.sleep(0.02)
