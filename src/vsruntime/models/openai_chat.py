"""Models behind the OpenAI Chat Completions API, and the many services that speak it."""
from __future__ import annotations

import json
from typing import Any

from ..errors import TerminalError
from ._common import as_text, dump, invoke


def to_request(messages: list[dict]) -> list[dict]:
    out = []
    for m in messages:
        if m["role"] == "tool":
            out.append({"role": "tool", "tool_call_id": m["tool_call_id"], "content": as_text(m["content"])})
        elif m["role"] == "assistant":
            msg: dict = {"role": "assistant", "content": m.get("content")}
            if m.get("tool_calls"):
                msg["tool_calls"] = [{"id": c["id"], "type": "function",
                                      "function": {"name": c["name"], "arguments": json.dumps(c.get("arguments") or {})}}
                                     for c in m["tool_calls"]]
            out.append(msg)
        else:
            out.append({"role": m["role"], "content": m["content"]})
    return out


def openai_chat(client: Any, model: str, **params):
    """A model function for ``run_agent`` backed by a Chat Completions endpoint.

    ``client`` is an ``openai.AsyncOpenAI()`` (or ``OpenAI()``, or the Azure
    clients), or the same client pointed with ``base_url`` at any service that
    offers this API. Other keyword arguments go to ``chat.completions.create``.
    """

    async def call(messages: list[dict], tools: list[dict]) -> dict:
        request = dict(model=model, messages=to_request(messages), **params)
        if tools:
            request["tools"] = [{"type": "function", "function": {
                "name": t["name"], "description": t.get("description", ""),
                "parameters": t.get("parameters") or {"type": "object", "properties": {}}}} for t in tools]
        response = await invoke(client.chat.completions.create, **request)
        choice = response.choices[0]
        message = choice.message
        if choice.finish_reason == "content_filter" or getattr(message, "refusal", None):
            raise TerminalError(getattr(message, "refusal", None) or "the reply was blocked by the content filter",
                                code="refusal")
        if choice.finish_reason == "length":
            raise TerminalError("the reply was cut off at the token limit; raise it", code="max_tokens")
        calls = []
        for c in message.tool_calls or []:
            calls.append({"id": c.id, "name": c.function.name, "arguments": json.loads(c.function.arguments or "{}")})
        return {"content": message.content or None, "tool_calls": calls,
                "usage": dump(response.usage), "model": response.model}

    return call
