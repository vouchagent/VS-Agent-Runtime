"""Parts remembered inside a running step (ctx.memo), and control errors that code
between a durable function and the handler cannot absorb."""
import asyncio

import pytest

from vsruntime import Cancelled, InvocationFailed, RetryPolicy, TerminalError, durable_step
from vsruntime.errors import OutcomeUnknown

from conftest import run, until, worker

FAST = RetryPolicy(max_attempts=5, initial_delay=0.01, max_delay=0.01)


def test_parts_of_a_step_are_remembered_when_the_step_runs_again(rt):
    svc = rt.service("agent")
    ran = {"loop": 0, "search": 0, "send": 0, "bad": 0}

    @durable_step
    async def search(q):
        ran["search"] += 1
        return {"q": q, "hits": 3}

    @durable_step(at_most_once=True)
    async def send(to):
        ran["send"] += 1
        return f"sent to {to}"

    @svc.handler()
    async def run_loop(ctx, question):
        async def loop():                          # stands for an agent loop that another program runs
            ran["loop"] += 1
            a = await search(question)
            b = await search(question)             # the same call again is a second part, not the first one's result
            c = await asyncio.gather(search("x"), send("sam"))
            named = await ctx.memo("lookup", lambda: {"n": ran["loop"]})
            try:
                await ctx.memo("refuse", refuse)
            except TerminalError as exc:
                refused = exc.code
            if ran["loop"] == 1:
                raise RuntimeError("the program died")
            return [a, b, c, named, refused]
        return await ctx.step("query", loop, retry=FAST)

    def refuse():
        ran["bad"] += 1
        raise TerminalError("not allowed", code="denied")

    async def main():
        async with worker(rt):
            inv = await rt.submit(run_loop, "acme")
            out = await rt.result(inv, 10)
            assert out == [{"q": "acme", "hits": 3}, {"q": "acme", "hits": 3}, [{"q": "x", "hits": 3}, "sent to sam"],
                           {"n": 1}, "denied"]
            assert ran == {"loop": 2, "search": 3, "send": 1, "bad": 1}       # the loop ran twice, each part once
            entry = (await rt.journal(inv))[0]
            assert entry["status"] == "done" and len(entry["data"]["memo"]) == 6 and entry["data"]["memo_started"] == []
            with pytest.raises(RuntimeError):                                    # outside a step there is ctx.step
                from vsruntime.context import Context
                await Context.memo(type("C", (), {"_current_step": lambda self: None})(), "k", lambda: 1)
    run(main())


def test_an_at_most_once_part_with_an_unknown_outcome_waits_for_a_person(rt):
    svc = rt.service("agent")
    ran = {"pay": 0, "loop": 0}

    @durable_step(at_most_once=True, name="pay")
    async def pay(amount):
        ran["pay"] += 1
        if ran["pay"] == 1:
            raise OutcomeUnknown("no answer from the bank")
        return "paid twice"

    @svc.handler()
    async def checkout(ctx, amount):
        async def loop():
            ran["loop"] += 1
            try:
                return await pay(amount)
            except Exception as exc:                 # a tool runner that tells its model about any error
                return f"told the model: {type(exc).__name__}"
        return await ctx.step("query", loop, retry=FAST)

    async def main():
        async with worker(rt):
            inv = await rt.submit(checkout, 10)
            await until(rt, inv, "paused")                                       # not "told the model"
            row = await rt.get(inv)
            key = (await rt.journal(inv))[0]["data"]["memo_started"][0]
            assert key.startswith("pay:") and key in row["pause_reason"] and "outcome was not recorded" in row["pause_reason"]
            await rt.resume(inv)
            await until(rt, inv, "paused")                                       # still unknown: it does not just run again
            assert ran["pay"] == 1
            with pytest.raises(Exception):
                await rt.resolve_step(inv, 0, "complete", value="x", memo="no-such-part")
            await rt.resolve_step(inv, 0, "complete", value="paid, receipt 7", memo=key)
            assert await rt.result(inv, 10) == "paid, receipt 7" and ran["pay"] == 1

            ran.update(pay=0, loop=0)
            again = await rt.submit(checkout, 20)
            await until(rt, again, "paused")
            key = (await rt.journal(again))[0]["data"]["memo_started"][0]
            await rt.resolve_step(again, 0, "retry", memo=key)                   # it did not happen: run it again
            assert await rt.result(again, 10) == "paid twice" and ran["pay"] == 2
            audit = [e for e in await rt.audit_log(target=again) if e["action"] == "decide step 0"]
            assert audit and audit[0]["detail"] == {"decision": "retry", "memo": key}
    run(main())


def test_a_cancellation_cannot_be_absorbed_between_a_durable_function_and_the_handler(rt):
    svc = rt.service("agent")
    seen = {"model": 0, "undo": 0, "tool": 0}
    gate = {}

    @durable_step
    async def model(turn):
        seen["model"] += 1
        gate["in"].set()                             # the cancel arrives while the model is thinking,
        await asyncio.sleep(0.3)                     # so it is the tool call after it that is refused
        return f"use the tool, turn {turn}"

    @durable_step
    async def tool(x):
        seen["tool"] += 1
        return x

    @durable_step
    async def undo():
        seen["undo"] += 1
        return "undone"

    async def framework(turns=3):
        """A loop that turns any error from a tool into a message for its model and carries on."""
        said = []
        for turn in range(turns):
            await model(turn)
            try:
                said.append(await tool(turn))
            except Exception as exc:
                said.append(f"error: {exc}")
        return said

    @svc.handler()
    async def absorbs(ctx, _):
        return await framework()                     # no guard of its own

    @svc.handler()
    async def absorbs_everything(ctx, _):
        try:
            return await framework()
        except Exception as exc:
            return f"the agent said: {type(exc).__name__}"

    @svc.handler()
    async def wraps(ctx, _):
        try:
            return await framework()
        except Exception as exc:
            raise ValueError("the agent run failed") from exc      # a framework's own error type

    @svc.handler()
    async def compensates(ctx, _):
        try:
            return await framework(turns=2)          # its second model call raises the cancellation again
        except Cancelled:
            await undo()                             # a durable function, called while handling the cancellation
            raise

    @svc.handler()
    async def run_ends_quietly(ctx, _):
        said = await framework(turns=1)              # the loop absorbed it and then had nothing more to call
        if ctx.cancelled:
            await ctx.step("undo by hand", lambda: seen.__setitem__("undo", 5))
        return said

    @svc.handler()
    async def handles_and_returns(ctx, _):
        await model(0)
        try:
            return await tool("only")
        except Cancelled:
            return await undo()                      # the handler dealt with it and chose to finish

    async def cancelled_in_a_tool(handler):          # in fact: cancelled just before a tool call
        gate["in"] = asyncio.Event()
        inv = await rt.submit(handler)
        await asyncio.wait_for(gate["in"].wait(), 5)
        await rt.cancel(inv)
        return inv

    async def main():
        async with worker(rt):
            inv = await cancelled_in_a_tool(absorbs)
            await until(rt, inv, "cancelled")                                    # not "completed" with an error in its text
            assert seen == {"model": 1, "undo": 0, "tool": 0}                    # the model was not asked again

            seen.update(model=0, tool=0)
            inv = await cancelled_in_a_tool(absorbs_everything)
            await until(rt, inv, "cancelled")                                    # whatever the handler returned
            assert seen["model"] == 1

            seen.update(model=0, tool=0)
            inv = await cancelled_in_a_tool(wraps)
            await until(rt, inv, "cancelled")                                    # not retried as an unknown failure
            assert (await rt.get(inv))["attempt"] == 0

            seen.update(model=0, tool=0, undo=0)
            inv = await cancelled_in_a_tool(compensates)
            await until(rt, inv, "cancelled")
            assert seen["undo"] == 1                                             # its clean-up ran

            seen.update(undo=0)
            inv = await cancelled_in_a_tool(run_ends_quietly)
            await until(rt, inv, "cancelled")
            assert seen["undo"] == 5

            seen.update(undo=0)
            inv = await cancelled_in_a_tool(handles_and_returns)
            assert await rt.result(inv, 10) == "undone"
    run(main())
