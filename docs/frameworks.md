# Agent frameworks

How to run four agent frameworks inside a handler so that their model calls
and tool calls are durable steps. Each recipe uses only the public API
(`durable_step`, `ctx.step`). Nothing in the runtime is specific to a
framework.

| Framework | Package and version checked | What is a step | Example |
|---|---|---|---|
| LangGraph | `langgraph` 1.3.6 (`langchain-core` 1.9.7, `langgraph-prebuilt` 1.2.0) | Each model call, each tool call | `examples/frameworks/langgraph_agent.py` |
| OpenAI Agents SDK | `openai-agents` 0.30.0 | Each model call, each tool call | `examples/frameworks/openai_agents_sdk.py` |
| Microsoft Agent Framework | `agent-framework` 1.29.0 (`agent-framework-core` 1.29.0) | Each model call, each tool call | `examples/frameworks/microsoft_agent_framework.py` |
| Claude Agent SDK | `claude-agent-sdk` 0.2.205 (ships Claude Code 2.1.358) | One whole query | `examples/frameworks/claude_sdk.py` |

All were checked on Python 3.12 with SQLite. Every example runs with no key
and no network: `python examples/frameworks/<file>.py`. The tests are in
`tests/test_frameworks.py`; each is skipped when its package is not installed.

The example files are not named after the packages on purpose. A script named
`langgraph.py` hides the package of the same name when it is run directly.

## How it works

A handler runs the framework's loop as ordinary code. The loop calls your
model function and your tools. Those are decorated with `durable_step`, so
each call finds the handler it is running under and becomes one entry in the
journal.

When the invocation runs again (after a wait, a retry or a crash), the handler
starts from the top and so does the framework's loop. Each model call and tool
call it makes returns the recorded result at once. The loop takes the same
path, because every result that decides the path comes from the journal. It
reaches the first call that never finished and carries on from there.

So the model call must be a step as well as the tools. If only the tools were
steps, the model would be asked again on a replay, could answer differently,
and the journal would no longer match.

## Rules for all four

- **Results must be JSON data.** Frameworks return their own message objects
  from a model call. Give `durable_step` an `encode` and a `decode` that use
  the framework's own serialiser. Each recipe below names the one it uses.
- **Code inside a step cannot use `ctx`.** Waits and approvals go in the
  handler, before or after the framework's run, not in a tool.
- **Step names must be stable.** A step is matched by its place and its name.
  The name is the function's name unless you pass `name=`.
- **Mark actions that must not happen twice `at_most_once=True`.** A step
  whose process dies before its result is recorded runs again. So does a tool
  the framework cancels part way through. OpenAI Agents SDK and Microsoft
  Agent Framework cancel the other tools of a turn when one of them fails.
- **A cancellation cannot be absorbed.** OpenAI Agents SDK and Microsoft
  Agent Framework turn a tool's exception into a message for the model and
  carry on. `Cancelled` is raised at the next step, which may be a tool, so
  the framework would tell its model about it and ask again. The runtime
  does not allow that: once a decorated function has raised `Cancelled` (or
  a lost lease, or a journal mismatch) into code that swallowed it, the next
  decorated call raises it again, no further model call is made, and the
  worker ends the invocation by it whatever the framework returned. Tests
  check this on both frameworks left as they come, with no guard. To undo
  work after a cancellation, catch `Cancelled` around the framework's run,
  or look at `ctx.cancelled` when the framework gave you an error of its own.
- **Decide whether a failed step ends the run.** The same two frameworks
  also turn a step that failed for good (`StepFailed`, `TerminalError`) into
  a message for the model. That is a choice, not a fault: the model may be
  able to do something about it. The recipes turn it off so that a failed
  step ends the run; remove the guard if you want the model to hear about
  failures.
- **Streaming is not journaled.** The recipes cover the plain run
  (`ainvoke`, `Runner.run`, `agent.run`). The streaming variants were not
  tested.
- **Keep the framework's own memory out of it, or make it idempotent.** A
  session store, checkpointer or history provider that writes during the run
  writes again on every replay. None of them was tested with these recipes.

## LangGraph

```python
from langchain_core.messages import message_to_dict, messages_from_dict
from langchain_core.tools import tool
from langgraph.graph import START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition
from vsruntime import durable_step

@durable_step(encode=message_to_dict, decode=lambda d: messages_from_dict([d])[0])
async def call_model(messages):
    return await llm.ainvoke(messages)            # llm = your_model.bind_tools(TOOLS)

@tool
@durable_step
async def overdue_invoices(customer: str) -> int:
    """Count a customer's overdue invoices."""
    ...

async def model_node(state: MessagesState):
    return {"messages": [await call_model(state["messages"])]}

builder = StateGraph(MessagesState)
builder.add_node("model", model_node)
builder.add_node("tools", ToolNode(TOOLS, handle_tool_errors=False))
builder.add_edge(START, "model")
builder.add_conditional_edges("model", tools_condition)
builder.add_edge("tools", "model")
graph = builder.compile()

@agents.handler()
async def ask(ctx, question):
    state = await graph.ainvoke({"messages": [("user", question)]})
    await ctx.wait_signal("approved")             # a durable wait after the graph
    return state["messages"][-1].content
```

- `@tool` goes outside `@durable_step`. The decorated function is async, so
  run the graph with `ainvoke`.
- `handle_tool_errors=False` lets a failed or cancelled step leave the graph
  unchanged. The handler sees the runtime's own error.
- Durable: every `call_model` and every tool call. Several tool calls in one
  turn are journaled in the order the model gave them.
- Not durable: the graph's state between nodes. It is rebuilt on a replay
  from the recorded results, so nodes must not have effects of their own
  outside a step. Node code runs again on every replay.
- Not covered: `create_react_agent` (it takes a chat model object, not a
  function, so the model call needs a different wrapper), LangGraph's own
  checkpointer and `interrupt`, and `astream`. Use `ctx.wait_signal` or
  `ctx.callback` around `ainvoke` for a person's approval.

## OpenAI Agents SDK

```python
from agents import Agent, ModelResponse, Runner, UserError, function_tool
from agents.items import TResponseOutputItem
from agents.models.interface import Model
from agents.usage import deserialize_usage, serialize_usage
from pydantic import TypeAdapter
from vsruntime import RuntimeFault, durable_step

_OUTPUT = TypeAdapter(list[TResponseOutputItem])

def _encode(r):
    return {"output": _OUTPUT.dump_python(r.output, mode="json", exclude_unset=True),
            "usage": serialize_usage(r.usage), "response_id": r.response_id}

def _decode(d):
    return ModelResponse(output=_OUTPUT.validate_python(d["output"]), usage=deserialize_usage(d["usage"]),
                         response_id=d["response_id"])

class DurableModel(Model):
    def __init__(self, inner: Model):
        self.inner = inner
        self._step = durable_step(inner.get_response, name="model", encode=_encode, decode=_decode)

    async def get_response(self, *args, **kwargs):
        return await self._step(*args, **kwargs)

    def stream_response(self, *args, **kwargs):
        return self.inner.stream_response(*args, **kwargs)      # not journaled

@function_tool(failure_error_function=None)
@durable_step
async def overdue_invoices(customer: str) -> int:
    """Count a customer's overdue invoices."""
    ...

agent = Agent(name="collections", model=DurableModel(real_model), tools=[overdue_invoices])

@agents.handler()
async def ask(ctx, question):
    try:
        result = await Runner.run(agent, question)
    except UserError as exc:                      # the SDK wraps what a tool raised
        if isinstance(exc.__cause__, RuntimeFault):
            raise exc.__cause__ from None
        raise
    return result.final_output
```

- `DurableModel` wraps any `Model`, for example
  `OpenAIResponsesModel(model_name, AsyncOpenAI())`.
- `failure_error_function=None` stops the SDK from telling the model "an
  error occurred" when a step fails or the invocation is cancelled. The SDK
  then raises `UserError` with the original error as its cause. The `except`
  block hands that original back, so a terminal error ends the invocation at
  once instead of being retried as an unknown failure.
- Durable: every `get_response` call and every function tool call. Several
  tool calls in one turn are journaled in the order the model gave them.
- Not durable: `Runner.run_streamed`, and whatever a `Session`, a guardrail,
  a handoff or a hosted tool does. Those were not tested. Tracing was turned
  off for the offline run (`set_tracing_disabled(True)`).
- The recorded model reply keeps `output`, `usage` and `response_id`. The
  other fields of `ModelResponse` (`request_id`, `raw_usage`,
  `checkpoint_reason`, `end_turn`) are not kept. Add them to `_encode` and
  `_decode` if you rely on them.
- The offline model is the SDK's own `agents.testing.ScriptedModel`.

## Microsoft Agent Framework

```python
from agent_framework import (Agent, ChatResponse, MiddlewareFailure, chat_middleware,
                             function_middleware, tool)
from vsruntime import RuntimeFault, durable_step

@chat_middleware
async def durable_model(context, call_next):          # runs once for every model call
    if context.stream:
        return await call_next()                      # not journaled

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
@durable_step
async def overdue_invoices(customer: str) -> int:
    """Count a customer's overdue invoices."""
    ...

agent = Agent(client=client, tools=[overdue_invoices], middleware=[durable_model, stop_on_runtime_errors])

@agents.handler()
async def ask(ctx, question):
    try:
        response = await agent.run(question)
    except MiddlewareFailure as exc:
        if isinstance(exc.__cause__, RuntimeFault):
            raise exc.__cause__ from None
        raise
    return response.text
```

- The chat middleware sits inside the framework's tool loop, so it runs once
  for each model call. On a replay it sets `context.result` from the journal
  and does not call `call_next`, so the client is not reached.
- By default the framework turns any exception from a tool into an error
  result for the model. `stop_on_runtime_errors` raises `MiddlewareFailure`
  instead, which is the framework's way to end a run. The handler then hands
  the runtime its own error back.
- Durable: every model call made through a client that has the framework's
  chat middleware layer, and every function tool call. Several tool calls in
  one turn are journaled in the order the model gave them.
- Not durable: streaming runs, the framework's sessions and history
  providers, its tool approval flow, workflows and hosted tools. Those were
  not tested.
- The offline client in the example and the test is a small class built from
  the framework's own `FunctionInvocationLayer`, `ChatMiddlewareLayer` and
  `BaseChatClient`, the same layers `OpenAIChatClient` is built from. No
  provider's client was run.

## Claude Agent SDK

This SDK is different. It does not call the model. It starts the Claude Code
program, and that program runs the loop: the model calls and the tool calls
happen inside it, in a session that cannot be replayed one call at a time.
There is no model function to wrap. So the step is the whole query.

```python
from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, create_sdk_mcp_server, query, tool
from vsruntime import NO_RETRY, durable_step

@tool("overdue_invoices", "Count a customer's overdue invoices", {"customer": str})
@durable_step                                     # remembered inside the query's step
async def overdue_invoices(args):
    return {"content": [{"type": "text", "text": "3"}]}

async def run_query(prompt: str) -> dict:
    options = ClaudeAgentOptions(
        mcp_servers={"billing": create_sdk_mcp_server("billing", tools=[overdue_invoices])},
        allowed_tools=["mcp__billing__overdue_invoices"], max_turns=5)
    async for message in query(prompt=prompt, options=options):
        if isinstance(message, ResultMessage):
            if message.is_error:
                raise RuntimeError(f"query failed: {message.subtype}")
            return {"answer": message.result, "session_id": message.session_id}
    raise RuntimeError("the query ended without a result")

@agents.handler()
async def chase(ctx, question):
    reply = await ctx.step("claude", run_query, question, retry=NO_RETRY)
    await ctx.wait_signal("approved")             # a durable wait after the query
    sent = await ctx.step("send reminder", send_reminder, "acme", reply["answer"], at_most_once=True)
    return {"answer": reply["answer"], "reminder": sent}
```

- Durable: the query as a whole. Once it has returned, its answer is in the
  journal and it is never run again. Waits, approvals and later steps around
  it are durable as usual.
- Durable inside the query: your in-process tools, when decorated with
  `durable_step`. Each call is remembered in the query's step under the
  tool's name and arguments. If the process dies while the query is running,
  or the step is tried again, the query starts from the beginning with a new
  session, and a tool that already ran with the same arguments gives back
  what it gave before without acting again. A test checks this: the query
  runs twice, the tool once. `at_most_once=True` works here too: a tool whose
  outcome is unknown pauses the invocation for a person to decide.
- Not durable: the model calls, which happen in the other program. A query
  that is tried again asks the model again, and the model may choose
  differently. A tool call with different arguments is a new call and runs.
  The tools built into Claude Code (shell, file edits) run in that program
  and are not remembered either; do not allow them for actions that must
  happen once.
- For an action whose arguments the model writes freely (the text of an
  email), prefer a step in the handler after the query, as `send reminder`
  is above: have the query return what to do.
- `retry=NO_RETRY` is a choice: a query costs money, and a failed one is then
  not started again without the handler deciding. Leave it out to use the
  worker's retry policy.
- The example and the test need no key. A scripted transport (the SDK's
  `Transport` interface, which the SDK marks as subject to change) stands in
  for the Claude Code program. It speaks the SDK's control protocol and makes
  the SDK call the in-process tool for real.
- Not verified: a run against the real program
  (`python examples/frameworks/claude_sdk.py --live`, which needs
  `ANTHROPIC_API_KEY` or a signed-in Claude Code), and `resume=session_id`
  for a second query that continues the first. Options such as
  `allowed_tools` and `max_turns` are passed to the program on its command
  line and have no effect on the scripted transport.

## What was checked, and what was not

For LangGraph, OpenAI Agents SDK and Microsoft Agent Framework the tests
check three things, on real installed packages with a scripted model:

1. The handler runs the agent, sleeps and returns. The model ran twice (two
   turns) and the tool once, although the handler ran more than once.
2. The tool fails once with a retry delay long enough to park the invocation.
   The handler runs again, the first model call is read from the journal, the
   tool is tried again, and the second model call runs once.
3. The tool raises `TerminalError`. The invocation fails with that error
   after one run, and the model is not called again.

For OpenAI Agents SDK and Microsoft Agent Framework the tests also cancel an
invocation while the model is being asked, with every guard removed: the
tool does not run, the model is not asked again, and the invocation ends as
cancelled.

For the Claude Agent SDK the tests check that the whole query and its tool
run once across a replay, and that when the query step is tried again the
query runs twice and its tool once.

Checked by hand and not in the tests: two tool calls in one turn replay in
order in all three loop frameworks; a cancellation that arrives during a
model call ends the invocation as cancelled; a model call that fails is
retried through the Microsoft Agent Framework middleware.

Not checked at all: any real model or provider, the frameworks' own streaming
runs, a
process killed in the middle of a framework's run, and other versions of
these packages. The four frameworks change often. Pin the versions above or
run the tests after an upgrade.
