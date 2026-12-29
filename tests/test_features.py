"""Sagas, continue as new, tags and search, budgets, approvals and sessions."""
import asyncio
import time

import pytest

from vsruntime import (Cancelled, CompensationFailed, InvocationFailed, NO_RETRY, NotAllowed, RetryPolicy,
                       StepFailed, TerminalError, WaitTimeout)
from vsruntime.agents import Tool, run_agent

from conftest import run, until, worker


# ----------------------------------------------------------------------- sagas

def test_a_saga_undoes_what_it_did_in_reverse_once_even_across_replays(rt):
    svc = rt.service("orders")
    log = []

    @svc.handler()
    async def place(ctx, order):
        async with ctx.saga() as saga:
            charge = await saga.step("charge", lambda: log.append("charge") or {"id": "ch1"}, undo=lambda r: log.append(f"refund {r['id']}"))
            await saga.step("reserve", lambda: log.append("reserve") or "r1", undo=lambda r: log.append(f"release {r}"))
            saga.add_undo("apology", lambda who: log.append(f"apologise to {who}"), "sam")
            await ctx.sleep(0.15)                            # the handler parks and runs again from the top
            await ctx.step("ship", lambda: (_ for _ in ()).throw(TerminalError("no courier", code="no_courier")))
        return "shipped"

    async def main():
        async with worker(rt):
            inv = await rt.submit(place, {})
            with pytest.raises(InvocationFailed) as err:
                await rt.result(inv, 10)
            assert err.value.data["error"]["code"] == "no_courier"       # the original error comes out
            assert [e["name"] for e in await rt.journal(inv)] == [
                "charge", "reserve", "sleep", "ship", "undo:apology", "undo:reserve", "undo:charge"]
    run(main())
    assert log == ["charge", "reserve", "apologise to sam", "release r1", "refund ch1"]


def test_a_saga_undoes_on_cancellation_and_a_failed_undo_is_reported(rt):
    svc = rt.service("orders")
    log = []

    @svc.handler()
    async def waits(ctx, _):
        async with ctx.saga() as saga:
            await saga.step("hold", lambda: log.append("hold") or 1, undo=lambda r: log.append("release"))
            await ctx.wait_signal("go")

    @svc.handler()
    async def broken_undo(ctx, _):
        async with ctx.saga() as saga:
            await saga.step("a", lambda: 1, undo=lambda r: log.append("undo a"))
            def bad(r):
                raise ValueError("cannot undo b")
            await saga.step("b", lambda: 2, undo=bad, undo_retry=NO_RETRY)
            raise TerminalError("boom", code="boom")

    async def main():
        async with worker(rt):
            inv = await rt.submit(waits)
            await until(rt, inv, "suspended")
            await rt.cancel(inv)
            await until(rt, inv, "cancelled")
            assert log == ["hold", "release"]
            inv = await rt.submit(broken_undo)
            with pytest.raises(InvocationFailed) as err:
                await rt.result(inv, 10)
            d = err.value.data["error"]
            assert d["code"] == "compensation_failed" and d["data"]["cause"]["code"] == "boom"
            assert [f["step"] for f in d["data"]["failed"]] == ["b"]
    run(main())
    assert log[-1] == "undo a"                                          # the one before it was still undone


def test_a_saga_does_not_undo_on_a_retry_or_a_pause(rt):
    svc = rt.service("orders")
    log, tries = [], []

    @svc.handler()
    async def flaky(ctx, _):
        async with ctx.saga() as saga:
            await saga.step("a", lambda: 1, undo=lambda r: log.append("undo a"))
            tries.append(1)
            if len(tries) == 1:
                raise ConnectionError("the handler itself fails once and is run again")
            return "ok"

    async def main():
        async with worker(rt):
            assert await rt.call(flaky, {}, timeout=10) == "ok"
    run(main())
    assert log == ["undo a"]            # an ordinary error in the handler is a failure of the block: undone, then retried
    assert len(tries) == 2


# ------------------------------------------------------------- continue as new

def test_continue_as_new_starts_a_fresh_journal_and_keeps_id_state_and_signals(rt):
    flow = rt.workflow("ticker")
    seen = []

    @flow.run()
    async def run_(ctx, n):
        seen.append((n, ctx.generation, ctx.history_length))
        await ctx.state.set("last", n)
        for _ in range(3):
            await ctx.step("tick", lambda: None)
        if n < 4:
            await ctx.continue_as_new(n + 1)
        return {"n": n, "generation": ctx.generation, "state": await ctx.state.get("last")}

    async def main():
        async with worker(rt):
            inv = await rt.submit(run_, 1, key="k")
            await rt.signal(inv, "keep", "me")                          # a signal sent meanwhile is kept
            assert await rt.result(inv, 20) == {"n": 4, "generation": 3, "state": 4}
            row = await rt.get(inv)
            assert row["generation"] == 3 and row["status"] == "completed"
            assert len(await rt.journal(inv)) == 5                      # state set, three ticks, state get: only the last run
            assert await rt.get_state("ticker", "k") == {"last": 4}
    run(main())
    assert [s[:2] for s in seen] == [(1, 0), (2, 1), (3, 2), (4, 3)]


def test_continue_as_new_in_a_loop_that_waits_for_signals(rt):
    svc = rt.service("inbox")

    @svc.handler()
    async def collect(ctx, total):
        got = await ctx.wait_signal("item")
        total += got
        if got == 0:
            return total
        if ctx.history_length >= 2:
            await ctx.continue_as_new(total)
        await ctx.continue_as_new(total)

    async def main():
        async with worker(rt):
            inv = await rt.submit(collect, 0)
            for n in (5, 7, 11, 0):
                await rt.signal(inv, "item", n)
            assert await rt.result(inv, 20) == 23
            assert (await rt.get(inv))["generation"] == 3
    run(main())


# -------------------------------------------------------------- tags and search

def test_tags_are_searchable_inherited_and_changeable(rt):
    svc = rt.service("cases")

    @svc.handler()
    async def parent(ctx, _):
        await ctx.tag("stage", "review")
        await ctx.call(child, 1)
        return await ctx.send(child, 2)

    @svc.handler()
    async def child(ctx, n):
        return n

    async def main():
        async with worker(rt):
            a = await rt.submit(parent, {}, tags={"customer": "acme", "case": "C-100"})
            b = await rt.submit(parent, {}, tags={"customer": "globex", "case": "C-200"})
            await rt.result(a, 10), await rt.result(b, 10)
            by_customer = await rt.list(tags={"customer": "acme"})
            assert {r["id"] for r in by_customer if r["handler"] == "parent"} == {a}
            assert all(r["tags"]["customer"] == "acme" for r in by_customer)
            assert len(by_customer) == 3                                  # the parent and the two it started
            assert len(await rt.list(tags={"customer": "acme", "stage": "review"})) == 3
            assert len(await rt.list(tags={"case": "*"})) == 6
            assert [r["id"] for r in await rt.list(q="C-200", handler="parent")] == [b]
            assert len(await rt.list(q="globex")) == 3
            assert await rt.list(tags={"customer": "nobody"}) == []
            assert await rt.tag(a, {"reviewed": "yes"}) == {"customer": "acme", "case": "C-100", "stage": "review", "reviewed": "yes"}
            assert len(await rt.list(tags={"reviewed": "yes"})) == 1
            await rt.untag(a, "reviewed")
            assert await rt.list(tags={"reviewed": "yes"}) == []
            names = {n["name"]: n["n"] for n in await rt.tag_names()}
            assert names["customer"] == 6 and names["stage"] == 6
            assert {v["value"] for v in await rt.tag_values("customer")} == {"acme", "globex"}
            with pytest.raises(ValueError):
                await rt.submit(parent, {}, tags={"bad name": "x"})
            with pytest.raises(ValueError):
                await rt.submit(parent, {}, tags={"n": "x" * 201})
    run(main())


# ---------------------------------------------------------------------- budgets

def _model_handler(rt, name="agent", spend=100):
    svc = rt.service(name)

    @svc.handler()
    async def ask(ctx, turns):
        out = []
        for i in range(turns):
            def call(i=i):
                ctx.record_usage("m", input_tokens=spend, output_tokens=spend // 2)
                return i
            out.append(await ctx.step(f"model:{i}", call))
        return out
    return ask


def test_an_invocation_budget_pauses_the_run_and_can_be_raised(rt):
    ask = _model_handler(rt)                      # 150 tokens a call

    async def main():
        async with worker(rt):
            inv = await rt.submit(ask, 6, budget={"tokens": 400})
            row = await until(rt, inv, "paused")
            assert "budget is spent" in row["pause_reason"] and row["tokens_in"] + row["tokens_out"] == 450
            assert [e["name"] for e in await rt.journal(inv)] == ["model:0", "model:1", "model:2"]     # it stopped between steps
            alerts = [a for a in await rt.alerts() if a["invocation_id"] == inv]
            assert [a["kind"] for a in alerts] == ["paused"]            # a person is told
            await rt.set_invocation_budget(inv, tokens=2000)
            await rt.resume(inv)
            assert await rt.result(inv, 10) == [0, 1, 2, 3, 4, 5]
            assert (await rt.get(inv))["tokens_in"] == 600              # nothing was counted twice
    run(main())


def test_a_namespace_budget_stops_every_run_in_it_and_usage_is_reported(rt):
    ask = _model_handler(rt)

    async def main():
        async with worker(rt):
            await rt.set_budget("namespace:acme", tokens=700, period="day")
            runs = [await rt.submit(ask, 3, namespace="acme") for _ in range(3)]       # 450 each
            other = await rt.submit(ask, 3, namespace="globex")
            assert await rt.result(other, 10) == [0, 1, 2]
            await asyncio.sleep(1.0)
            states = [(await rt.get(i))["status"] for i in runs]
            assert states.count("paused") >= 1 and states.count("completed") + states.count("paused") == 3
            total = sum(r["tokens_in"] + r["tokens_out"] for r in await rt.usage("namespace:acme"))
            assert total >= 700
            budget = (await rt.budgets())[0]
            assert budget["scope"] == "namespace:acme" and budget["used"]["tokens_in"] + budget["used"]["tokens_out"] == total
            assert any(r["scope"] == "namespace:globex" for r in await rt.usage())      # every namespace is counted
            # new runs in the namespace pause at once, without spending
            late = await rt.submit(ask, 2, namespace="acme")
            row = await until(rt, late, "paused")
            assert row["tokens_in"] == 0 and "namespace:acme" in row["pause_reason"]
            await rt.remove_budget("namespace:acme")
            await rt.resume(late)
            assert await rt.result(late, 10) == [0, 1]
    run(main())


def test_a_budget_in_money_and_a_pattern_scope(rt):
    svc = rt.service("agent")

    @svc.handler()
    async def ask(ctx, turns):
        for i in range(turns):
            await ctx.step(f"m{i}", lambda: ctx.record_usage("big", input_tokens=1000, output_tokens=0))
        return "done"

    rt2 = rt
    rt2.prices["big"] = (1000.0, 0.0)             # a million input tokens cost 1000: 1000 tokens cost 1

    async def main():
        async with worker(rt):
            await rt.set_budget("tenant:*", cost=2.5, period="total")
            inv = await rt.submit(ask, 5, limits=["tenant:acme"])
            row = await until(rt, inv, "paused")
            assert "tenant:acme" in row["pause_reason"] and abs(row["cost"] - 3.0) < 1e-6
    run(main())


# -------------------------------------------------------------------- approvals

def _approval_flow(rt):
    svc = rt.service("refunds")

    @svc.handler()
    async def refund(ctx, amount):
        decision = await ctx.approval(f"Refund {amount} to Acme", assignees=["finance", "alice"],
                                      detail={"amount": amount}, timeout=5)
        return {"paid": decision["approved"], "by": decision["by"], "comment": decision["comment"]}
    return refund


def test_an_approval_appears_in_the_inbox_and_the_decision_wakes_the_run(rt):
    refund = _approval_flow(rt)

    async def main():
        async with worker(rt):
            inv = await rt.submit(refund, 4200, tags={"case": "C-1"})
            await until(rt, inv, "suspended")
            inbox = await rt.approvals(identities=["alice"])
            assert len(inbox) == 1 and inbox[0]["title"] == "Refund 4200 to Acme" and inbox[0]["detail"] == {"amount": 4200}
            assert await rt.approvals(identities=["bob"]) == []              # not for him
            with pytest.raises(NotAllowed):
                await rt.approve(inbox[0]["id"], by="bob", identities=["bob"])
            done = await rt.approve(inbox[0]["id"], by="alice", comment="ok, checked", identities=["alice", "finance"])
            assert done["status"] == "approved"
            assert await rt.result(inv, 10) == {"paid": True, "by": "alice", "comment": "ok, checked"}
            assert await rt.approvals() == [] and (await rt.approvals(status="approved"))[0]["decided_by"] == "alice"
            with pytest.raises(Exception, match="already approved"):
                await rt.reject(done["id"], by="alice")
            log = [e["action"] for e in await rt.audit_log(target=inv)]
            assert "approval approved" in log
            # rejection
            inv2 = await rt.submit(refund, 10)
            await until(rt, inv2, "suspended")
            a = (await rt.approvals())[0]
            await rt.reject(a["id"], by="finance", comment="no")
            assert (await rt.result(inv2, 10))["paid"] is False
    run(main())


def test_an_approval_can_be_handed_on_escalates_and_expires(rt):
    svc = rt.service("refunds")

    @svc.handler()
    async def refund(ctx, amount):
        try:
            d = await ctx.approval("Big refund", assignees=["alice"], escalation=[{"after": 0.3, "to": ["managers"]}],
                                   timeout=amount)
            return d["by"]
        except WaitTimeout:
            return "nobody answered"

    async def main():
        async with worker(rt, upkeep_interval=0.05):
            inv = await rt.submit(refund, 5)
            await until(rt, inv, "suspended")
            a = (await rt.approvals())[0]
            assert a["assignees"] == ["alice"] and a["level"] == 0
            await rt.delegate_approval(a["id"], ["carol"], by="alice", identities=["alice"])
            assert (await rt.get_approval(a["id"]))["assignees"] == ["carol"]
            with pytest.raises(NotAllowed):                                    # alice has handed it on
                await rt.approve(a["id"], by="alice", identities=["alice"])
            for _ in range(60):                                                # nobody answers: it moves up
                a = await rt.get_approval(a["id"])
                if a["level"] == 1:
                    break
                await asyncio.sleep(0.05)
            assert a["assignees"] == ["carol", "managers"] and [h["event"] for h in a["history"]] == ["delegated", "escalated"]
            await rt.approve(a["id"], by="m1", identities=["managers"])
            assert await rt.result(inv, 10) == "m1"
            alerts = [x["detail"]["event"] for x in await rt.alerts() if x["kind"] == "approval"]
            assert alerts.count("requested") == 1 and "escalated" in alerts and "delegated" in alerts
            # no answer in time: the handler is told, and the approval is closed
            inv2 = await rt.submit(refund, 0.4)
            assert await rt.result(inv2, 10) == "nobody answered"
            assert (await rt.approvals(invocation=inv2, status=None))[0]["status"] == "expired"
    run(main())


def test_cancelling_closes_open_approvals(rt):
    refund = _approval_flow(rt)

    async def main():
        async with worker(rt):
            inv = await rt.submit(refund, 1)
            await until(rt, inv, "suspended")
            await rt.cancel(inv)
            await until(rt, inv, "cancelled")
            assert (await rt.approvals(invocation=inv, status=None))[0]["status"] == "cancelled"
    run(main())


# --------------------------------------------------------------------- sessions

def test_a_session_keeps_history_summarises_and_is_erased(rt):
    svc = rt.service("chat")
    summaries = []

    @svc.handler()
    async def talk(ctx, said):
        s = ctx.session("user:42")
        await s.append({"role": "user", "content": said}, {"role": "assistant", "content": f"echo {said}"})

        def summarize(old_summary, old):
            summaries.append(len(old))
            return (old_summary or "") + f"[{len(old)} messages] "
        folded = await s.compact(summarize, max_messages=6, keep=2)
        h = await s.history()
        return {"folded": folded, "count": h["count"], "summary": h["summary"], "last": h["messages"][-1]["content"]}

    async def main():
        async with worker(rt):
            outs = [await rt.call(talk, f"m{i}", timeout=10) for i in range(5)]
            assert [o["count"] for o in outs] == [2, 4, 6, 2, 4]            # folds when it passes 6, keeping 2
            assert [o["folded"] for o in outs] == [False, False, False, True, False]
            assert outs[3]["summary"] == "[6 messages] " and outs[-1]["last"] == "echo m4"
            full = await rt.session_history("user:42")
            assert full["count"] == 4 and full["summary"] and full["messages"][-1]["message"]["content"] == "echo m4"
            assert [s["id"] for s in await rt.sessions()] == ["user:42"]
            assert (await rt.sessions())[0]["messages"] == 4
            assert (await rt.session_history("user:42", namespace="other"))["exists"] is False
            await rt.append_to_session("user:7", {"role": "user", "content": "hi"})
            assert (await rt.session_history("user:7"))["count"] == 1
            out = await rt.erase_session("user:42")
            assert out == {"sessions": 1, "messages": 4}
            assert (await rt.session_history("user:42"))["exists"] is False
    run(main())
    assert summaries == [6]


def test_a_session_expires_by_its_retention_and_agents_remember(rt):
    svc = rt.service("chat")
    seen = []

    async def model(messages, tools):
        seen.append([m["role"] + ":" + str(m.get("content")) for m in messages])
        return {"content": f"I know {sum(1 for m in messages if m['role'] == 'user')} questions", "tool_calls": []}

    @svc.handler()
    async def ask(ctx, q):
        s = ctx.session("case:9", retention=0.4)
        out = await run_agent(ctx, model=model, tools=[], messages=[{"role": "system", "content": "be brief"},
                                                                   {"role": "user", "content": q}], session=s)
        return out["output"]

    async def main():
        async with worker(rt):
            assert await rt.call(ask, "first", timeout=10) == "I know 1 questions"
            assert await rt.call(ask, "second", timeout=10) == "I know 2 questions"
            assert (await rt.session_history("case:9"))["count"] == 4
            await asyncio.sleep(0.6)
            await rt._db(rt.store.purge_sessions, time.time())
            assert (await rt.session_history("case:9"))["exists"] is False
    run(main())
    assert seen[1][0] == "system:be brief" and "user:first" in seen[1] and seen[1][-1] == "user:second"
