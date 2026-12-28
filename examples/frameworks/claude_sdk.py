"""Claude Agent SDK on VS Agent Runtime: one whole query is one durable step.

    pip install claude-agent-sdk
    python examples/frameworks/claude_sdk.py            # offline, no key
    python examples/frameworks/claude_sdk.py --live     # the real thing

The SDK does not call the model itself. It starts the Claude Code program and
that program runs the loop: model calls happen inside it, in a session that
cannot be replayed call by call. So the step is the whole query.

Your in-process tools are called while that step is running. Decorate them
with durable_step and each call is remembered inside the step: if the query
is tried again, a tool that already ran with the same arguments returns what
it returned before instead of acting again.

Without --live, ScriptedCLI below stands in for the program, so the example
needs no key and no network. It speaks the SDK's control protocol and makes
the SDK call the in-process tool for real. With --live the SDK starts the
Claude Code program it ships with, which needs ANTHROPIC_API_KEY or a signed-in
Claude Code.
"""
import asyncio
import json
import sys
import tempfile

from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, Transport, create_sdk_mcp_server, query, tool

from vsruntime import NO_RETRY, Runtime, durable_step


@tool("overdue_invoices", "Count a customer's overdue invoices", {"customer": str})
@durable_step                        # remembered inside the query's step: a second try does not call it again
async def overdue_invoices(args: dict) -> dict:
    print("  tool called")
    return {"content": [{"type": "text", "text": "3"}]}


# ---- the durable part ----------------------------------------------------
async def run_query(prompt: str, transport: Transport | None = None) -> dict:
    """One whole query. Returns JSON data: the answer, and the session to resume from."""
    options = ClaudeAgentOptions(
        mcp_servers={"billing": create_sdk_mcp_server("billing", tools=[overdue_invoices])},
        allowed_tools=["mcp__billing__overdue_invoices"], max_turns=5)
    async for message in query(prompt=prompt, options=options, transport=transport):
        if isinstance(message, ResultMessage):
            if message.is_error:
                raise RuntimeError(f"query failed: {message.subtype}")
            return {"answer": message.result, "session_id": message.session_id, "cost_usd": message.total_cost_usd}
    raise RuntimeError("the query ended without a result")


def send_reminder(customer: str, text: str) -> str:
    print("  reminder sent")
    return f"sent to {customer}"


rt = Runtime(f"sqlite:///{tempfile.mkdtemp()}/claude.db")
agents = rt.service("agents")
LIVE = "--live" in sys.argv


@agents.handler()
async def chase(ctx, question):
    transport = None if LIVE else ScriptedCLI()
    reply = await ctx.step("claude", run_query, question, transport, retry=NO_RETRY)
    await ctx.sleep(1)          # parks; afterwards the handler runs again from the top
    # An action that must happen once is its own step, outside the query.
    sent = await ctx.step("send reminder", send_reminder, "acme", reply["answer"], at_most_once=True)
    return {"answer": reply["answer"], "reminder": sent}
# --------------------------------------------------------------------------


class ScriptedCLI(Transport):
    """Stands in for the Claude Code program: asks for the tool once, then answers with its result."""

    def __init__(self):
        self.out: asyncio.Queue = asyncio.Queue()

    async def connect(self) -> None: ...
    def is_ready(self) -> bool: return True

    async def end_input(self) -> None:      # the program exits when its input closes
        self.out.put_nowait(None)

    async def close(self) -> None:
        self.out.put_nowait(None)

    async def read_messages(self):
        while (message := await self.out.get()) is not None:
            yield message

    def mcp(self, request_id: str, message: dict) -> None:
        self.out.put_nowait({"type": "control_request", "request_id": request_id,
                             "request": {"subtype": "mcp_message", "server_name": "billing", "message": message}})

    async def write(self, data: str) -> None:
        msg = json.loads(data)
        if msg["type"] == "control_request":                    # the SDK's initialize
            self.out.put_nowait({"type": "control_response", "response": {
                "subtype": "success", "request_id": msg["request_id"], "response": {}}})
        elif msg["type"] == "user":                             # the prompt: start the tool's MCP session
            self.mcp("init", {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
                "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "scripted", "version": "0"}}})
        elif msg["type"] == "control_response" and msg["response"]["request_id"] == "init":
            self.mcp("ready", {"jsonrpc": "2.0", "method": "notifications/initialized"})
            self.mcp("call", {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
                "name": "overdue_invoices", "arguments": {"customer": "acme"}}})
        elif msg["type"] == "control_response" and msg["response"]["request_id"] == "call":
            count = msg["response"]["response"]["mcp_response"]["result"]["content"][0]["text"]
            self.out.put_nowait({"type": "result", "subtype": "success", "duration_ms": 1, "duration_api_ms": 1,
                                 "is_error": False, "num_turns": 2, "session_id": "scripted-session",
                                 "total_cost_usd": 0.0, "result": f"Acme has {count} overdue invoices."})


async def main():
    async with rt.worker():
        inv = await rt.submit(chase, "How many overdue invoices does Acme have? Use the tool.")
        print("result:", await rt.result(inv, timeout=120))
        for e in await rt.journal(inv):
            print(f"  {e['idx']} {e['kind']:<6} {e['name']:<18} {e['status']}")


if __name__ == "__main__":
    asyncio.run(main())
