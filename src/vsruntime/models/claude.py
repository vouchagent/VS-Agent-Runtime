"""Claude, through the Anthropic SDK's Messages API."""
from __future__ import annotations

from typing import Any

from ..errors import TerminalError
from ._common import as_text, dump, grouped, invoke, is_error, raw_of, split_system

PROVIDER = "anthropic"
_FALLBACK_BETA = "server-side-fallback-2026-07-01"
_NO_SERVER_FALLBACK = ("Bedrock", "Vertex", "Foundry")


def to_request(messages: list[dict]) -> tuple[str, list[dict]]:
    system, rest = split_system(messages)
    out: list[dict] = []
    for m in grouped(rest):
        if isinstance(m, list):
            out.append({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": t["tool_call_id"], "content": as_text(t["content"]),
                 **({"is_error": True} if is_error(t["content"]) else {})}
                for t in m
            ]})
        elif m["role"] == "assistant":
            blocks = raw_of(m, PROVIDER)
            if blocks is None:
                blocks = [{"type": "text", "text": m["content"]}] if m.get("content") else []
                blocks += [{"type": "tool_use", "id": c["id"], "name": c["name"], "input": c.get("arguments") or {}}
                           for c in m.get("tool_calls") or []]
            out.append({"role": "assistant", "content": blocks})
        else:
            out.append({"role": "user", "content": m["content"]})
    return system, out


def claude(client: Any, model: str = "claude-opus-5-5", *, max_tokens: int = 16000,
           fallbacks: Any = "default", **params):
    """A model function for ``run_agent`` backed by Claude.

    ``client`` is an ``anthropic.AsyncAnthropic()`` (or the blocking
    ``Anthropic()``, or a Bedrock, Vertex or Foundry client from the same
    SDK). Other keyword arguments go to ``messages.create`` unchanged, for
    example ``output_config={"effort": "high"}``.

    ``fallbacks`` turns on the API's server-side fallback, so a request the
    model declines for safety reasons is run again on a fallback model inside
    the same call. It is on by default and uses a beta of the Messages API.
    Pass ``fallbacks=None`` to turn it off. It is left off automatically for
    Bedrock, Vertex and Foundry clients, which do not offer it.

    The model's own blocks, thinking included, are kept and sent back
    unchanged on later turns, which the current models require.
    """
    if any(word in type(client).__name__ for word in _NO_SERVER_FALLBACK):
        fallbacks = None

    live = type(client).__name__.startswith("Async")      # words can be passed on as they arrive

    async def call(messages: list[dict], tools: list[dict], on_text=None) -> dict:
        """``on_text``, if given, is called with each piece of text as the model writes it."""
        system, history = to_request(messages)
        request = dict(model=model, max_tokens=max_tokens, **params)
        if system:
            request["system"] = system
        if tools:
            request["tools"] = [{"name": t["name"], "description": t.get("description", ""),
                                 "input_schema": t.get("parameters") or {"type": "object", "properties": {}}}
                                for t in tools]
        if fallbacks is not None:
            create, open_stream = client.beta.messages.create, client.beta.messages.stream
            request["betas"] = [*request.get("betas", []), _FALLBACK_BETA]
            request["fallbacks"] = fallbacks
        else:
            create, open_stream = client.messages.create, client.messages.stream
        blocks: list[dict] = []
        for _ in range(8):
            if on_text is not None and live:
                async with open_stream(messages=history, **request) as stream:
                    async for text in stream.text_stream:
                        on_text(text)
                    response = await stream.get_final_message()
            else:
                response = await invoke(create, messages=history, **request)
                if on_text is not None:
                    for b in response.content:
                        if getattr(b, "type", None) == "text" and b.text:
                            on_text(b.text)
            blocks = [dump(b) for b in response.content]
            if response.stop_reason != "pause_turn":
                break
            # A long server-side tool turn paused: send it back so the server carries on.
            history = [*history, {"role": "assistant", "content": blocks}]
        if response.stop_reason == "refusal":
            raise TerminalError("the model declined this request", code="refusal",
                                data=dump(getattr(response, "stop_details", None)))
        if response.stop_reason == "max_tokens":
            raise TerminalError(f"the reply was cut off at max_tokens={max_tokens}; raise it", code="max_tokens")
        return {
            "content": "".join(b["text"] for b in blocks if b["type"] == "text") or None,
            "tool_calls": [{"id": b["id"], "name": b["name"], "arguments": b["input"]}
                           for b in blocks if b["type"] == "tool_use"],
            "raw": {"provider": PROVIDER, "content": blocks},
            "usage": dump(response.usage),
            "model": response.model,
        }

    return call
