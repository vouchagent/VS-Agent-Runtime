"""OpenTelemetry spans: one trace for an invocation and what it calls, across parks and replays."""
import pytest

pytest.importorskip("opentelemetry.sdk")
from opentelemetry import trace  # noqa: E402
from opentelemetry.sdk.trace import TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

from vsruntime import TerminalError  # noqa: E402

from conftest import run, worker  # noqa: E402

EXPORTER = InMemorySpanExporter()
_provider = TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(EXPORTER))
trace.set_tracer_provider(_provider)


def test_one_trace_covers_an_invocation_its_replays_and_what_it_calls(rt):
    svc = rt.service("orders")
    tries = []

    def flaky():
        tries.append(1)
        if len(tries) == 1:
            raise RuntimeError("try again")
        return "charged"

    @svc.handler()
    async def place(ctx, order):
        await ctx.step("charge", flaky)
        await ctx.sleep(0.2)                               # parks: the rest happens in a second run
        ctx_usage = await ctx.step("ask model", lambda: ctx.record_usage("big-model", input_tokens=120, output_tokens=30) or "ok")
        return [ctx_usage, await ctx.call(ship, order), ctx.headers]

    @svc.handler()
    async def ship(ctx, order):
        await ctx.step("label", lambda: "printed")
        return "shipped"

    @svc.handler()
    async def refuse(ctx, _):
        raise TerminalError("no stock")

    async def main():
        EXPORTER.clear()
        async with worker(rt):
            inv = await rt.submit(place, {"id": 1}, headers={"tenant": "a"})
            assert await rt.result(inv, 10) == ["ok", "shipped", {"tenant": "a"}]   # the trace header is not the handler's business
            bad = await rt.submit(refuse)
            try:
                await rt.result(bad, 10)
            except Exception:
                pass
            with trace.get_tracer("app").start_as_current_span("http request") as outer:
                joined = await rt.submit(ship, {"id": 2})                           # started inside an application's own trace
                await rt.result(joined, 10)
        spans = EXPORTER.get_finished_spans()
        mine = [s for s in spans if s.context.trace_id == [x for x in spans if x.attributes.get("vsrt.invocation.id") == inv][0].context.trace_id]
        names = sorted(s.name for s in mine)
        assert names.count("invoke orders.place") >= 2 and "invoke orders.ship" in names     # both runs, and the call, in one trace
        assert names.count("step charge") == 2 and names.count("step label") == 1 and names.count("step ask model") == 1
        runs = {s.attributes["vsrt.outcome"] for s in mine if s.name == "invoke orders.place"}
        assert {"parked", "completed"} <= runs
        steps = {s.name: s for s in mine if s.name.startswith("step")}
        parent_ids = {s.context.span_id for s in mine if s.name.startswith("invoke")}
        assert all(s.parent.span_id in parent_ids for s in steps.values())                    # steps hang under a run
        first_try = [s for s in mine if s.name == "step charge" and s.attributes["vsrt.step.try"] == 1][0]
        assert first_try.status.status_code.name == "ERROR"
        ask = steps["step ask model"]
        assert (ask.attributes["gen_ai.usage.input_tokens"], ask.attributes["gen_ai.usage.output_tokens"]) == (120, 30)
        assert ask.attributes["gen_ai.response.model"] == "big-model"
        failed = [s for s in spans if s.attributes.get("vsrt.invocation.id") == bad][0]
        assert failed.status.status_code.name == "ERROR" and failed.attributes["vsrt.outcome"] == "failed"
        ours = [s for s in spans if s.attributes.get("vsrt.invocation.id") == joined][0]
        assert ours.context.trace_id == outer.get_span_context().trace_id and ours.parent.span_id == outer.get_span_context().span_id
    run(main())
