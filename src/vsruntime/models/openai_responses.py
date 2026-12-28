"""Models behind the OpenAI Responses API (the API the Codex and reasoning models use)."""
from __future__ import annotations

import json
from typing import Any

from ..errors import TerminalError
from ._common import as_text, dump, invoke, raw_of, split_system

PROVIDER = "openai_responses"


def to_request(messages: list[dict]) -> tuple[str, list[dict]]:
    system, rest = split_system(messages)
    items: list[dict] = []
    for m in rest:
        if m["role"] == "tool":
            items.append({"type": "function_call_output", "call_id": m["tool_call_id"],
                          "output": as_text(m["content"])})
        elif m["role"] == "assistant":
            raw = raw_of(m, PROVIDER)
            if raw is not None:
                items += raw
                continue
            if m.get("content"):
                items.append({"role": "assistant", "content": m["content"]})
            items += [{"type": "function_call", "call_id": c["id"], "name": c["name"],
                       "arguments": json.dumps(c.get("arguments") or {})} for c in m.get("tool_calls") or []]
        else:
            items.append({"role": "user", "content": m["content"]})
    return system, items


def openai_responses(client: Any, model: str, **params):
    """A model function for ``run_agent`` backed by the Responses API.

    ``client`` is an ``openai.AsyncOpenAI()`` or ``OpenAI()``. Other keyword
    arguments go to ``responses.create``. The whole conversation is sent each
    turn (``store=False`` unless you say otherwise), and the model's own output
    items, reasoning included, are sent back unchanged. For a reasoning model
    with nothing stored, pass ``include=["reasoning.encrypted_content"]`` so
    its reasoning can be sent back.
    """
    params.setdefault("store", False)
    live = type(client).__name__.startswith("Async")      # words can be passed on as they arrive

    async def streamed(request: dict, on_text):
        response = None
        async for event in await client.responses.create(**request, stream=True):
            kind = getattr(event, "type", "")
            if kind == "response.output_text.delta":
                on_text(event.delta)
            elif kind in ("response.completed", "response.incomplete", "response.failed"):
                response = event.response
        if response is None:
            raise ConnectionError("the stream ended before the reply was complete")
        if getattr(response, "status", None) == "failed":
            raise RuntimeError(f"the model call failed: {dump(getattr(response, 'error', None))}")
        return response

    async def call(messages: list[dict], tools: list[dict], on_text=None) -> dict:
        """``on_text``, if given, is called with each piece of text as the model writes it."""
        system, items = to_request(messages)
        request = dict(model=model, input=items, **params)
        if system:
            request["instructions"] = system
        if tools:
            request["tools"] = [{"type": "function", "name": t["name"], "description": t.get("description", ""),
                                 "parameters": t.get("parameters") or {"type": "object", "properties": {}}}
                                for t in tools]
        if on_text is not None and live:
            response = await streamed(request, on_text)
        else:
            response = await invoke(client.responses.create, **request)
        if getattr(response, "status", None) == "incomplete":
            reason = getattr(getattr(response, "incomplete_details", None), "reason", None) or "unknown"
            code = "max_tokens" if reason == "max_output_tokens" else "refusal"
            raise TerminalError(f"the reply is incomplete: {reason}", code=code)
        output = [dump(item) for item in response.output]
        text, calls = [], []
        for item in output:
            if item.get("type") == "message":
                for part in item.get("content") or []:
                    if part.get("type") == "output_text":
                        text.append(part["text"])
                    elif part.get("type") == "refusal":
                        raise TerminalError(part.get("refusal") or "the model declined", code="refusal")
            elif item.get("type") == "function_call":
                calls.append({"id": item["call_id"], "name": item["name"],
                              "arguments": json.loads(item.get("arguments") or "{}")})
        if on_text is not None and not live and text:
            on_text("".join(text))
        return {"content": "".join(text) or None, "tool_calls": calls,
                "raw": {"provider": PROVIDER, "content": output},
                "usage": dump(response.usage), "model": response.model}

    return call
