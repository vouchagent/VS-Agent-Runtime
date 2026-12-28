"""What the adapters share.

The agent loop keeps one plain transcript whatever the provider:

    {"role": "system", "content": "..."}
    {"role": "user", "content": "..."}
    {"role": "assistant", "content": "..." or None, "tool_calls": [{"id", "name", "arguments"}], "raw": {...}}
    {"role": "tool", "tool_call_id": "...", "name": "...", "content": <any JSON>}

Each adapter turns that into its provider's request and the provider's answer
back into ``{"content", "tool_calls", "raw", "usage"}``. ``raw`` keeps the
provider's own blocks (reasoning, signatures) so they go back unchanged on the
next turn; it is used only by the provider that wrote it.
"""
from __future__ import annotations

import asyncio
import inspect
import json
from functools import partial
from typing import Any


async def invoke(fn, **kwargs) -> Any:
    """Call a client method whether the client is the async or the blocking kind."""
    result = await asyncio.to_thread(partial(fn, **kwargs))
    if inspect.isawaitable(result):
        result = await result
    return result


def dump(obj: Any) -> Any:
    """An SDK object as plain JSON data."""
    if hasattr(obj, "model_dump"):
        return obj.model_dump(mode="json", exclude_none=True)
    return obj


def as_text(content: Any) -> str:
    return content if isinstance(content, str) else json.dumps(content)


def is_error(content: Any) -> bool:
    return isinstance(content, dict) and "error" in content


def split_system(messages: list[dict]) -> tuple[str, list[dict]]:
    system = "\n\n".join(m["content"] for m in messages if m["role"] == "system" and m.get("content"))
    return system, [m for m in messages if m["role"] != "system"]


def raw_of(message: dict, provider: str) -> Any:
    raw = message.get("raw") or {}
    return raw.get("content") if raw.get("provider") == provider else None


def grouped(messages: list[dict]):
    """Yield messages with each run of tool results gathered into one list."""
    run: list[dict] = []
    for m in messages:
        if m["role"] == "tool":
            run.append(m)
            continue
        if run:
            yield run
            run = []
        yield m
    if run:
        yield run
