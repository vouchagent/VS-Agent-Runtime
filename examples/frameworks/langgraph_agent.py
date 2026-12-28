"""LangGraph on VS Agent Runtime: the model call and each tool call are durable steps.

    pip install langgraph
    python examples/frameworks/langgraph_agent.py

Runs offline: the model is langchain-core's GenericFakeChatModel. With a real
chat model, use your_model.bind_tools(TOOLS) in its place.
"""
import asyncio
import tempfile

from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, message_to_dict, messages_from_dict
from langchain_core.tools import tool
from langgraph.graph import START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition

from vsruntime import Runtime, durable_step

llm = GenericFakeChatModel(messages=iter([
    AIMessage(content="", tool_calls=[{"name": "overdue_invoices", "args": {"customer": "acme"}, "id": "call_1"}]),
    AIMessage(content="Acme has 3 overdue invoices."),
]))


# ---- the durable part ----------------------------------------------------
@durable_step(encode=message_to_dict, decode=lambda d: messages_from_dict([d])[0])
async def call_model(messages: list) -> AIMessage:
    print("  model called")
    return await llm.ainvoke(messages)


@tool
@durable_step
async def overdue_invoices(customer: str) -> int:
    """Count a customer's overdue invoices."""
    print("  tool called")
    return 3


async def model_node(state: MessagesState) -> dict:
    return {"messages": [await call_model(state["messages"])]}
# --------------------------------------------------------------------------


TOOLS = [overdue_invoices]
builder = StateGraph(MessagesState)
builder.add_node("model", model_node)
builder.add_node("tools", ToolNode(TOOLS, handle_tool_errors=False))
builder.add_edge(START, "model")
builder.add_conditional_edges("model", tools_condition)
builder.add_edge("tools", "model")
graph = builder.compile()

rt = Runtime(f"sqlite:///{tempfile.mkdtemp()}/langgraph.db")
agents = rt.service("agents")


@agents.handler()
async def ask(ctx, question):
    state = await graph.ainvoke({"messages": [("user", question)]})
    await ctx.sleep(1)          # parks; afterwards the handler runs again from the top
    return state["messages"][-1].content


async def main():
    async with rt.worker():
        inv = await rt.submit(ask, "What does Acme owe?")
        print("result:", await rt.result(inv, timeout=30))
        for e in await rt.journal(inv):
            print(f"  {e['idx']} {e['kind']:<6} {e['name']:<18} {e['status']}")


if __name__ == "__main__":
    asyncio.run(main())
