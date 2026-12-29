"""A durable agent loop: model calls and tool calls as journaled steps.

The model is any async function you supply, so this works with any provider.
A crash in the middle of a long agent run costs nothing already paid for:
finished model calls and tool calls are read back from the journal.
"""
from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass
from functools import partial
from typing import Any, Awaitable, Callable

from .context import Context
from .errors import StepFailed, TerminalError, WaitTimeout
from .retry import RetryPolicy

#: model(messages, tools) -> {"content": str | None, "tool_calls": [{"id", "name", "arguments"}]}
Model = Callable[[list, list], Awaitable[dict]]


@dataclass
class Tool:
    """Something the agent may do.

    needs_approval  a person must approve each use before it runs
    at_most_once    the action must never happen twice (a send, a payment);
                    if its outcome is ever unknown the run pauses for a person
    """

    name: str
    fn: Callable[..., Any]
    description: str = ""
    parameters: dict | None = None
    needs_approval: bool = False
    at_most_once: bool = False
    retry: RetryPolicy | None = None

    def spec(self) -> dict:
        return {"name": self.name, "description": self.description,
                "parameters": self.parameters or {"type": "object", "properties": {}}}


def usage_counts(usage: Any) -> tuple[int, int]:
    """(input tokens, output tokens) from a provider's usage record, whichever names it uses."""
    if not isinstance(usage, dict):
        return 0, 0

    def first(*names: str) -> int:
        for n in names:
            if isinstance(usage.get(n), (int, float)):
                return int(usage[n])
        return 0

    return (first("input_tokens", "prompt_tokens", "inputTokens", "prompt_token_count"),
            first("output_tokens", "completion_tokens", "outputTokens", "candidates_token_count"))


def approval_signal(call_id: str) -> str:
    return f"approve:{call_id}"


async def run_agent(ctx: Context, *, model: Model, tools: list[Tool], messages: list[dict],
                    max_turns: int = 10, approval_timeout: float | None = None,
                    model_retry: RetryPolicy | None = None, parallel_tools: bool = True,
                    stream: bool = False, session=None, session_messages: int | None = None) -> dict:
    """Run the loop inside a handler until the model stops asking for tools.

    ``model`` is one of ``vsruntime.models`` (Claude, OpenAI, Bedrock, Gemini)
    or any async function of your own with the same shape.

    Returns ``{"output", "messages", "turns", "usage"}``. A tool that fails, is refused,
    or is not approved in time is reported back to the model as an error, so
    the model can choose what to do next. When the model asks for several
    tools in one turn they run at the same time, unless one of them needs
    approval or ``parallel_tools`` is False.

    ``stream=True`` sends what happens to whoever is watching the invocation
    (``runtime.stream``): ``{"type": "text", "text": ...}`` for the model's
    words, ``tool_call``, ``tool_result`` and ``done``. With the Claude and
    OpenAI Chat adapters on an async client the words arrive as the model
    writes them; with the other adapters each turn's text arrives whole.

    Each model call's token counts are recorded (``ctx.record_usage``) for
    tracing, metrics and budgets.

    ``session`` (``ctx.session("user:42")``) gives the agent a memory: the
    session's summary and its latest ``session_messages`` messages (all, if
    left out) go in after the system messages, and when the run ends what
    it added (the new question, the replies and the tool results) is appended
    to the session. Fold old messages into the summary with ``session.compact``.
    """
    if session is None:
        return await _loop(ctx, model, tools, messages, max_turns, approval_timeout, model_retry, parallel_tools, stream)
    remembered = await session.context(session_messages)
    head = [m for m in messages if m["role"] == "system"]
    fresh = [m for m in messages if m["role"] != "system"]
    out = await _loop(ctx, model, tools, head + remembered + fresh, max_turns, approval_timeout, model_retry,
                      parallel_tools, stream)
    await session.append(*out["messages"][len(head) + len(remembered):])
    return out


async def _loop(ctx, model, tools, messages, max_turns, approval_timeout, model_retry, parallel_tools, stream) -> dict:
    takes_text = "on_text" in inspect.signature(model).parameters

    async def ask(messages: list, specs: list) -> dict:
        live = stream and takes_text
        if live:
            reply = await model(messages, specs, on_text=lambda text: ctx.emit({"type": "text", "text": text}))
        else:
            reply = await model(messages, specs)
        if stream and not live and reply.get("content"):
            ctx.emit({"type": "text", "text": reply["content"]})
        tokens_in, tokens_out = usage_counts(reply.get("usage"))
        ctx.record_usage(reply.get("model"), input_tokens=tokens_in, output_tokens=tokens_out)
        return reply

    by_name = {t.name: t for t in tools}
    specs = [t.spec() for t in tools]
    messages = list(messages)
    usage = []
    for turn in range(max_turns):
        reply = await ctx.step(f"model:{turn}", ask, messages, specs, retry=model_retry)
        calls = reply.get("tool_calls") or []
        said = {"role": "assistant", "content": reply.get("content"), "tool_calls": calls}
        if reply.get("raw"):
            said["raw"] = reply["raw"]      # the provider's own blocks, sent back unchanged next turn
        messages.append(said)
        usage.append(reply.get("usage"))
        if stream:
            for call in calls:
                ctx.emit({"type": "tool_call", "id": call["id"], "name": call["name"], "arguments": call.get("arguments")})
        if not calls:
            if stream:
                ctx.emit({"type": "done", "turns": turn + 1})
            return {"output": reply.get("content"), "messages": messages, "turns": turn + 1, "usage": usage}
        if parallel_tools and len(calls) > 1 and not any(
                by_name.get(c["name"]) and by_name[c["name"]].needs_approval for c in calls):
            results = await asyncio.gather(*(_use(ctx, by_name, call, approval_timeout) for call in calls))
        else:
            results = [await _use(ctx, by_name, call, approval_timeout) for call in calls]
        for call, result in zip(calls, results):
            if stream:
                ctx.emit({"type": "tool_result", "id": call["id"], "name": call["name"], "result": result})
            messages.append({"role": "tool", "tool_call_id": call["id"], "name": call["name"], "content": result})
    raise TerminalError(f"the agent did not finish within {max_turns} turns", code="max_turns")


async def _use(ctx: Context, by_name: dict, call: dict, approval_timeout: float | None) -> Any:
    tool = by_name.get(call["name"])
    if tool is None:
        return {"error": f"there is no tool called {call['name']}"}
    if tool.needs_approval:
        try:
            decision = await ctx.wait_signal(approval_signal(call["id"]), timeout=approval_timeout) or {}
        except WaitTimeout:
            return {"error": "nobody approved this in time"}
        if not decision.get("approved"):
            return {"error": "refused" + (f": {decision['reason']}" if decision.get("reason") else ""),
                    "refused_by": decision.get("by")}
    try:
        return await ctx.step(f"tool:{call['name']}:{call['id']}", partial(tool.fn, **(call.get("arguments") or {})),
                              at_most_once=tool.at_most_once, retry=tool.retry)
    except StepFailed as exc:
        return {"error": exc.message}


async def pending_approvals(runtime, invocation_id: str) -> list[dict]:
    """The tool uses an agent run is waiting on a person for."""
    journal = await runtime.journal(invocation_id)
    waiting = {e["name"].split(":", 1)[1] for e in journal
               if e["kind"] == "signal" and e["status"] == "pending" and e["name"].startswith("approve:")}
    out = []
    for e in journal:
        if e["kind"] == "step" and e["name"].startswith("model:") and e["status"] == "done":
            out += [c for c in (e["value"].get("tool_calls") or []) if c["id"] in waiting]
    return out


async def approve(runtime, invocation_id: str, call_id: str, *, approved: bool = True, by: str | None = None,
                  reason: str | None = None) -> bool:
    """Approve or refuse one tool use."""
    return await runtime.signal(invocation_id, approval_signal(call_id),
                                {"approved": approved, "by": by, "reason": reason})
