"""An agent that looks something up, then needs a person's approval to send.

    python examples/approval_agent.py

It runs with no API key: the model is a small stand-in. To use a real model,
replace `model=stand_in_model` with one of:

    from vsruntime.models import claude, openai_chat, openai_responses, bedrock_converse, gemini
    model=claude(anthropic.AsyncAnthropic())
    model=openai_chat(openai.AsyncOpenAI(), "<model>")
    model=bedrock_converse(boto3.client("bedrock-runtime"), "<model id>")
    model=gemini(google.genai.Client(), "<model>")
"""
import asyncio

from vsruntime import Runtime
from vsruntime.agents import Tool, approve, pending_approvals, run_agent

rt = Runtime("sqlite://")
agents = rt.service("agents")


async def stand_in_model(messages, tools):
    results = [m for m in messages if m["role"] == "tool"]
    if not results:
        return {"content": None, "tool_calls": [{"id": "c1", "name": "overdue_invoices", "arguments": {"customer": "Acme"}}]}
    if len(results) == 1:
        return {"content": None, "tool_calls": [{"id": "c2", "name": "send_email", "arguments": {
            "to": "accounts@acme.example", "body": f"You have {results[0]['content']['count']} overdue invoices."}}]}
    return {"content": f"Done. Last tool said: {results[-1]['content']}", "tool_calls": []}


def overdue_invoices(customer):
    print(f"  [tool] looking up {customer}")
    return {"customer": customer, "count": 3, "total": 12400}


def send_email(to, body):
    print(f"  [tool] SENDING to {to}: {body}")
    return "sent"


TOOLS = [
    Tool("overdue_invoices", overdue_invoices, "List a customer's overdue invoices",
         {"type": "object", "properties": {"customer": {"type": "string"}}, "required": ["customer"]}),
    # A person approves each send, and a send is never repeated by itself.
    Tool("send_email", send_email, "Send an email", needs_approval=True, at_most_once=True,
         parameters={"type": "object", "properties": {"to": {"type": "string"}, "body": {"type": "string"}},
                     "required": ["to", "body"]}),
]


@agents.handler()
async def chase(ctx, request):
    return await run_agent(ctx, model=stand_in_model, tools=TOOLS,
                           messages=[{"role": "user", "content": request}], approval_timeout=3600)


async def main():
    async with rt.worker():
        inv = await rt.submit(chase, "Chase Acme for overdue invoices")
        while not (waiting := await pending_approvals(rt, inv)):
            await asyncio.sleep(0.1)
        call = waiting[0]
        print(f"waiting for approval of {call['name']}: {call['arguments']}")
        print("status while waiting:", (await rt.get(inv))["status"], "(no worker held)")
        await approve(rt, inv, call["id"], by="sam")
        out = await rt.result(inv, timeout=30)
        print("agent said:", out["output"])


if __name__ == "__main__":
    asyncio.run(main())
