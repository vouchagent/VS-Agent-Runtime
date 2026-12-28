"""Microsoft Agent Framework on VS Agent Runtime: each model call and each tool call is a durable step.

    pip install agent-framework
    python examples/frameworks/microsoft_agent_framework.py

Runs offline: ScriptedClient below is a small chat client built on the
framework's own BaseChatClient, with the same layers as its OpenAIChatClient.
With a real client the durable part is the same.
"""
import asyncio
import tempfile

from agent_framework import (Agent, BaseChatClient, ChatMiddlewareLayer, ChatResponse, Content,
                             FunctionInvocationLayer, Message, MiddlewareFailure, chat_middleware,
                             function_middleware, tool)

from vsruntime import Runtime, RuntimeFault, durable_step


# ---- the durable part ----------------------------------------------------
@chat_middleware
async def durable_model(context, call_next):
    """Chat middleware: runs once for every model call the agent makes."""
    if context.stream:
        return await call_next()            # streaming is passed through, not journaled

    async def call() -> ChatResponse:
        await call_next()
        return context.result

    step = durable_step(call, name="model", encode=lambda r: r.to_dict(), decode=ChatResponse.from_dict)
    context.result = await step()


@function_middleware
async def stop_on_runtime_errors(context, call_next):
    """The framework tells the model about a tool's exception and carries on. A failed
    or cancelled step must end the run instead."""
    try:
        await call_next()
    except RuntimeFault as exc:
        raise MiddlewareFailure(str(exc)) from exc


async def run_durably(agent: Agent, question: str):
    try:
        return await agent.run(question)
    except MiddlewareFailure as exc:            # hand the runtime its own error
        if isinstance(exc.__cause__, RuntimeFault):
            raise exc.__cause__ from None
        raise


@tool
@durable_step
async def overdue_invoices(customer: str) -> int:
    """Count a customer's overdue invoices."""
    print("  tool called")
    return 3
# --------------------------------------------------------------------------


class ScriptedClient(FunctionInvocationLayer, ChatMiddlewareLayer, BaseChatClient):
    """A stand-in for a model: asks for the tool once, then answers."""

    async def _inner_get_response(self, *, messages, stream, options, **kwargs) -> ChatResponse:
        print("  model called")
        if any(m.role == "tool" for m in messages):
            return ChatResponse(messages=[Message(role="assistant", contents=["Acme has 3 overdue invoices."])])
        call = Content.from_function_call("call_1", "overdue_invoices", arguments={"customer": "acme"})
        return ChatResponse(messages=[Message(role="assistant", contents=[call])])


agent = Agent(client=ScriptedClient(), name="collections", instructions="Answer from the tools.",
              tools=[overdue_invoices], middleware=[durable_model, stop_on_runtime_errors])

rt = Runtime(f"sqlite:///{tempfile.mkdtemp()}/agent_framework.db")
agents = rt.service("agents")


@agents.handler()
async def ask(ctx, question):
    response = await run_durably(agent, question)
    await ctx.sleep(1)          # parks; afterwards the handler runs again from the top
    return response.text


async def main():
    async with rt.worker():
        inv = await rt.submit(ask, "What does Acme owe?")
        print("result:", await rt.result(inv, timeout=30))
        for e in await rt.journal(inv):
            print(f"  {e['idx']} {e['kind']:<6} {e['name']:<18} {e['status']}")


if __name__ == "__main__":
    asyncio.run(main())
