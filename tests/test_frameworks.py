"""Agent frameworks made durable with the public API only (docs/frameworks.md).

Each test counts how often the model and a tool really ran. The handler runs
the framework's loop, then sleeps, so it is run again from the top at least
once. A second test per framework forces that replay in the middle of the
loop: the tool fails once with a retry delay long enough to park the
invocation. A third checks that a step that fails for good ends the
invocation, and is not handed to the model as a tool error.

A test is skipped when its framework is not installed.
"""
import asyncio
import json

import pytest

from vsruntime import InvocationFailed, NO_RETRY, RetryPolicy, RuntimeFault, TerminalError, durable_step

from conftest import run, until, worker

SLOW_RETRY = RetryPolicy(max_attempts=3, initial_delay=0.2, jitter=0)      # longer than the worker waits inline
QUESTION = "What does Acme owe?"
ANSWER = "Acme has 3 overdue invoices."


def _names(journal):
    return [e["name"] for e in journal]


def _tool_body(calls, fail):
    """What every test's tool does: count the call, and fail if the test asks for it."""
    calls["tool"] += 1
    if fail == "once" and calls["tool"] == 1:
        raise ConnectionError("down")
    if fail == "for good":
        raise TerminalError("no such customer")
    return 3


def _runs_once(rt, ask, calls, journal):
    svc = rt.service("agents")

    @svc.handler()
    async def h(ctx, question):
        answer = await ask(question)
        await ctx.sleep(0.2)                    # parks; the handler then runs again from the top
        return answer

    async def main():
        async with worker(rt):
            i = await rt.submit(h, QUESTION)
            assert await rt.result(i, 20) == ANSWER
            assert _names(await rt.journal(i)) == journal
    run(main())
    assert calls == {"model": 2, "tool": 1}     # two turns of the model, each once


def _replays_in_the_middle(rt, ask, calls):
    svc = rt.service("agents")
    runs = []

    @svc.handler()
    async def h(ctx, question):
        runs.append(1)
        return await ask(question)

    async def main():
        async with worker(rt):
            assert await rt.call(h, QUESTION, timeout=20) == ANSWER
    run(main())
    assert len(runs) == 2                       # the failed tool parked the invocation and it ran again
    assert calls == {"model": 2, "tool": 2}     # the first model call was not repeated; the tool was tried twice


def _failed_step_ends_the_run(rt, ask, calls):
    svc = rt.service("agents")
    runs = []

    @svc.handler()
    async def h(ctx, question):
        runs.append(1)
        return await ask(question)

    async def main():
        async with worker(rt):
            with pytest.raises(InvocationFailed) as err:
                await rt.call(h, QUESTION, timeout=20)
            assert err.value.data["error"]["message"] == "no such customer"
    run(main())
    assert len(runs) == 1                       # a terminal error: the invocation is not tried again
    assert calls == {"model": 1, "tool": 1}     # the model was not asked what to do about it


async def _think(calls):
    """Let a test cancel the invocation while the model is being asked."""
    if calls.get("gate") is not None:
        calls["gate"].set()
        await asyncio.sleep(0.3)


def _cancel_is_not_absorbed(rt, make):
    """The cancellation is raised by the tool call. The framework, left as it comes, tells its
    model about it and asks again; the invocation must still end as cancelled."""
    calls = {"model": 0, "tool": 0}
    svc = rt.service("agents")
    ask = make(calls)

    @svc.handler()
    async def h(ctx, question):
        return await ask(question)

    async def main():
        calls["gate"] = asyncio.Event()
        async with worker(rt):
            i = await rt.submit(h, QUESTION)
            await asyncio.wait_for(calls["gate"].wait(), 10)
            await rt.cancel(i)
            await until(rt, i, "cancelled")
            assert [(e["name"], e["status"]) for e in await rt.journal(i)] == [("model", "done"), ("overdue_invoices", "cancelled")]
    run(main())
    assert calls["tool"] == 0 and calls["model"] == 1       # the tool did not run and the model was not asked again


# ------------------------------------------------------------------ LangGraph

def _langgraph_agent(calls, tool_retry=None, fail=""):
    pytest.importorskip("langgraph")
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage, message_to_dict, messages_from_dict
    from langchain_core.tools import tool
    from langgraph.graph import START, MessagesState, StateGraph
    from langgraph.prebuilt import ToolNode, tools_condition

    llm = GenericFakeChatModel(messages=iter([
        AIMessage(content="", tool_calls=[{"name": "overdue_invoices", "args": {"customer": "acme"}, "id": "call_1"}]),
        AIMessage(content=ANSWER),
        AIMessage(content="the model was called a third time"),
    ]))

    @durable_step(encode=message_to_dict, decode=lambda d: messages_from_dict([d])[0])
    async def call_model(messages):
        calls["model"] += 1
        return await llm.ainvoke(messages)

    @tool
    @durable_step(retry=tool_retry)
    async def overdue_invoices(customer: str) -> int:
        """Count a customer's overdue invoices."""
        return _tool_body(calls, fail)

    async def model_node(state: MessagesState) -> dict:
        return {"messages": [await call_model(state["messages"])]}

    builder = StateGraph(MessagesState)
    builder.add_node("model", model_node)
    builder.add_node("tools", ToolNode([overdue_invoices], handle_tool_errors=False))
    builder.add_edge(START, "model")
    builder.add_conditional_edges("model", tools_condition)
    builder.add_edge("tools", "model")
    graph = builder.compile()

    async def ask(question):
        state = await graph.ainvoke({"messages": [("user", question)]})
        assert [m.type for m in state["messages"]] == ["human", "ai", "tool", "ai"]
        assert state["messages"][2].content == "3"
        return state["messages"][-1].content
    return ask


def test_langgraph_model_and_tool_calls_run_once(rt):
    calls = {"model": 0, "tool": 0}
    _runs_once(rt, _langgraph_agent(calls), calls, ["call_model", "overdue_invoices", "call_model", "sleep"])


def test_langgraph_replay_in_the_middle_of_the_graph(rt):
    calls = {"model": 0, "tool": 0}
    _replays_in_the_middle(rt, _langgraph_agent(calls, tool_retry=SLOW_RETRY, fail="once"), calls)


def test_langgraph_failed_tool_step_ends_the_run(rt):
    calls = {"model": 0, "tool": 0}
    _failed_step_ends_the_run(rt, _langgraph_agent(calls, fail="for good"), calls)


# ----------------------------------------------------------- OpenAI Agents SDK

def _openai_agent(calls, tool_retry=None, fail="", guard=True):
    pytest.importorskip("agents")
    from agents import Agent, ModelResponse, Runner, UserError, function_tool, set_tracing_disabled
    from agents.items import TResponseOutputItem
    from agents.models.interface import Model
    from agents.testing import ScriptedModel, assistant_message, function_call
    from agents.usage import deserialize_usage, serialize_usage
    from pydantic import TypeAdapter

    set_tracing_disabled(True)
    output = TypeAdapter(list[TResponseOutputItem])

    def encode(r):
        return {"output": output.dump_python(r.output, mode="json", exclude_unset=True),
                "usage": serialize_usage(r.usage), "response_id": r.response_id}

    def decode(d):
        return ModelResponse(output=output.validate_python(d["output"]), usage=deserialize_usage(d["usage"]),
                             response_id=d["response_id"])

    class DurableModel(Model):
        def __init__(self, inner):
            self.inner = inner

            async def ask_model(*args, **kwargs):
                await _think(calls)
                return await inner.get_response(*args, **kwargs)
            self._step = durable_step(ask_model, name="model", encode=encode, decode=decode)

        async def get_response(self, *args, **kwargs):
            return await self._step(*args, **kwargs)

        def stream_response(self, *args, **kwargs):
            return self.inner.stream_response(*args, **kwargs)

    scripted = ScriptedModel([
        [function_call("overdue_invoices", {"customer": "acme"}, call_id="call_1")],
        [assistant_message(ANSWER)],
    ])

    @durable_step(retry=tool_retry, name="overdue_invoices")
    async def count(customer: str) -> int:
        return _tool_body(calls, fail)

    # With the guard, a tool's error ends the run. Without it the SDK is left as it comes:
    # it turns the error into a message for the model.
    @function_tool(**({"failure_error_function": None} if guard else {}))
    async def overdue_invoices(customer: str) -> int:
        """Count a customer's overdue invoices."""
        return await count(customer)

    agent = Agent(name="collections", instructions="Answer from the tools.", model=DurableModel(scripted),
                  tools=[overdue_invoices])

    async def ask(question):
        try:
            result = await Runner.run(agent, question)
        except UserError as exc:                # the SDK wraps what a tool raised
            if guard and isinstance(exc.__cause__, RuntimeFault):
                raise exc.__cause__ from None
            raise
        finally:
            calls["model"] = len(scripted.calls)    # the calls that reached the model itself
        # The second model call was given the tool's result.
        assert any(isinstance(item, dict) and item.get("type") == "function_call_output" and item.get("output") == "3"
                   for item in result.to_input_list())
        return result.final_output
    return ask


def test_openai_agents_model_and_tool_calls_run_once(rt):
    calls = {"model": 0, "tool": 0}
    _runs_once(rt, _openai_agent(calls), calls, ["model", "overdue_invoices", "model", "sleep"])


def test_openai_agents_replay_in_the_middle_of_the_run(rt):
    calls = {"model": 0, "tool": 0}
    _replays_in_the_middle(rt, _openai_agent(calls, tool_retry=SLOW_RETRY, fail="once"), calls)


def test_openai_agents_failed_tool_step_ends_the_run(rt):
    calls = {"model": 0, "tool": 0}
    _failed_step_ends_the_run(rt, _openai_agent(calls, fail="for good"), calls)


def test_openai_agents_cannot_absorb_a_cancellation(rt):
    _cancel_is_not_absorbed(rt, lambda calls: _openai_agent(calls, guard=False))


# -------------------------------------------------- Microsoft Agent Framework

def _maf_agent(calls, tool_retry=None, fail="", guard=True):
    pytest.importorskip("agent_framework")
    from agent_framework import (Agent, BaseChatClient, ChatMiddlewareLayer, ChatResponse, Content,
                                 FunctionInvocationLayer, Message, MiddlewareFailure, chat_middleware,
                                 function_middleware, tool)

    @chat_middleware
    async def durable_model(context, call_next):
        if context.stream:
            return await call_next()

        async def call():
            await call_next()
            return context.result

        step = durable_step(call, name="model", encode=lambda r: r.to_dict(), decode=ChatResponse.from_dict)
        context.result = await step()

    @function_middleware
    async def stop_on_runtime_errors(context, call_next):
        try:
            await call_next()
        except RuntimeFault as exc:
            raise MiddlewareFailure(str(exc)) from exc

    @tool
    @durable_step(retry=tool_retry)
    async def overdue_invoices(customer: str) -> int:
        """Count a customer's overdue invoices."""
        return _tool_body(calls, fail)

    class ScriptedClient(FunctionInvocationLayer, ChatMiddlewareLayer, BaseChatClient):
        async def _inner_get_response(self, *, messages, stream, options, **kwargs):
            calls["model"] += 1
            await _think(calls)
            results = [c for m in messages for c in m.contents if c.type == "function_result"]
            if results:
                assert str(results[0].result) == "3"
                return ChatResponse(messages=[Message(role="assistant", contents=[ANSWER])])
            call = Content.from_function_call("call_1", "overdue_invoices", arguments={"customer": "acme"})
            return ChatResponse(messages=[Message(role="assistant", contents=[call])])

    agent = Agent(client=ScriptedClient(), name="collections", instructions="Answer from the tools.",
                  tools=[overdue_invoices], middleware=[durable_model, stop_on_runtime_errors] if guard else [durable_model])

    async def ask(question):
        try:
            return (await agent.run(question)).text
        except MiddlewareFailure as exc:
            if guard and isinstance(exc.__cause__, RuntimeFault):
                raise exc.__cause__ from None
            raise
    return ask


def test_microsoft_agent_framework_model_and_tool_calls_run_once(rt):
    calls = {"model": 0, "tool": 0}
    _runs_once(rt, _maf_agent(calls), calls, ["model", "overdue_invoices", "model", "sleep"])


def test_microsoft_agent_framework_replay_in_the_middle_of_the_run(rt):
    calls = {"model": 0, "tool": 0}
    _replays_in_the_middle(rt, _maf_agent(calls, tool_retry=SLOW_RETRY, fail="once"), calls)


def test_microsoft_agent_framework_failed_tool_step_ends_the_run(rt):
    calls = {"model": 0, "tool": 0}
    _failed_step_ends_the_run(rt, _maf_agent(calls, fail="for good"), calls)


def test_microsoft_agent_framework_cannot_absorb_a_cancellation(rt):
    _cancel_is_not_absorbed(rt, lambda calls: _maf_agent(calls, guard=False))


# ------------------------------------------------------------ Claude Agent SDK

def _claude_agent(calls, fail_first=False):
    """The whole query is one step, and each tool call inside it is remembered. A scripted transport stands in for the
    Claude Code program, so the SDK's own control protocol and its in-process
    tool call are exercised, with no key and no network."""
    pytest.importorskip("claude_agent_sdk")
    from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, Transport, create_sdk_mcp_server, query, tool

    class ScriptedCLI(Transport):
        def __init__(self):
            self.out = asyncio.Queue()

        async def connect(self): ...
        def is_ready(self): return True

        async def end_input(self):              # the program exits when its input closes
            self.out.put_nowait(None)

        async def close(self):
            self.out.put_nowait(None)

        async def read_messages(self):
            while (message := await self.out.get()) is not None:
                yield message

        def mcp(self, request_id, message):
            self.out.put_nowait({"type": "control_request", "request_id": request_id,
                                 "request": {"subtype": "mcp_message", "server_name": "billing", "message": message}})

        async def write(self, data):
            msg = json.loads(data)
            if msg["type"] == "control_request":
                self.out.put_nowait({"type": "control_response", "response": {
                    "subtype": "success", "request_id": msg["request_id"], "response": {}}})
            elif msg["type"] == "user":
                self.mcp("init", {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
                    "protocolVersion": "2025-06-18", "capabilities": {},
                    "clientInfo": {"name": "scripted", "version": "0"}}})
            elif msg["type"] == "control_response" and msg["response"]["request_id"] == "init":
                self.mcp("ready", {"jsonrpc": "2.0", "method": "notifications/initialized"})
                self.mcp("call", {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
                    "name": "overdue_invoices", "arguments": {"customer": "acme"}}})
            elif msg["type"] == "control_response" and msg["response"]["request_id"] == "call":
                count = msg["response"]["response"]["mcp_response"]["result"]["content"][0]["text"]
                self.out.put_nowait({"type": "result", "subtype": "success", "duration_ms": 1, "duration_api_ms": 1,
                                     "is_error": False, "num_turns": 2, "session_id": "scripted-session",
                                     "total_cost_usd": 0.0, "result": f"Acme has {count} overdue invoices."})

    @tool("overdue_invoices", "Count a customer's overdue invoices", {"customer": str})
    @durable_step                               # inside the query's step: remembered, so a second try does not repeat it
    async def overdue_invoices(args):
        calls["tool"] += 1
        return {"content": [{"type": "text", "text": "3"}]}

    async def run_query(prompt):
        calls["query"] += 1
        options = ClaudeAgentOptions(
            mcp_servers={"billing": create_sdk_mcp_server("billing", tools=[overdue_invoices])},
            allowed_tools=["mcp__billing__overdue_invoices"])
        reply = None
        async for message in query(prompt=prompt, options=options, transport=ScriptedCLI()):
            if isinstance(message, ResultMessage):
                reply = {"answer": message.result, "session_id": message.session_id}
        if fail_first and calls["query"] == 1:
            raise ConnectionError("lost the result")
        return reply
    return run_query


def test_claude_agent_sdk_whole_query_runs_once(rt):
    calls = {"query": 0, "tool": 0, "send": 0}
    run_query = _claude_agent(calls)
    svc = rt.service("agents")

    def send(text):
        calls["send"] += 1
        return "sent"

    @svc.handler()
    async def h(ctx, question):
        reply = await ctx.step("claude", run_query, question, retry=NO_RETRY)
        await ctx.sleep(0.2)
        sent = await ctx.step("send", send, reply["answer"], at_most_once=True)
        return [reply["answer"], reply["session_id"], sent]

    async def main():
        async with worker(rt):
            i = await rt.submit(h, QUESTION)
            assert await rt.result(i, 30) == [ANSWER, "scripted-session", "sent"]
            assert _names(await rt.journal(i)) == ["claude", "sleep", "send"]     # the tool is not an entry
    run(main())
    assert calls == {"query": 1, "tool": 1, "send": 1}


def test_claude_agent_sdk_a_retried_query_does_not_run_its_tools_again(rt):
    """The loop runs in another program and starts over, but a tool it already called returns what it returned."""
    calls = {"query": 0, "tool": 0}
    run_query = _claude_agent(calls, fail_first=True)
    svc = rt.service("agents")

    @svc.handler()
    async def h(ctx, question):
        return (await ctx.step("claude", run_query, question))["answer"]

    async def main():
        async with worker(rt):
            assert await rt.call(h, QUESTION, timeout=30) == ANSWER
    run(main())
    assert calls == {"query": 2, "tool": 1}
