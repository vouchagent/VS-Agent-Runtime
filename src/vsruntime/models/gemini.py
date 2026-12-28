"""Gemini, through the Google Gen AI SDK."""
from __future__ import annotations

from typing import Any

from ..errors import TerminalError
from ._common import dump, grouped, invoke, raw_of, split_system

PROVIDER = "gemini"


def to_request(messages: list[dict]) -> tuple[str, list[dict]]:
    system, rest = split_system(messages)
    out: list[dict] = []
    for m in grouped(rest):
        if isinstance(m, list):
            out.append({"role": "user", "parts": [{"function_response": {
                "name": t["name"],
                "response": t["content"] if isinstance(t["content"], dict) else {"result": t["content"]},
            }} for t in m]})
        elif m["role"] == "assistant":
            content = raw_of(m, PROVIDER)
            if content is None:
                parts = [{"text": m["content"]}] if m.get("content") else []
                parts += [{"function_call": {"name": c["name"], "args": c.get("arguments") or {}}}
                          for c in m.get("tool_calls") or []]
                content = {"role": "model", "parts": parts}
            out.append(content)
        else:
            out.append({"role": "user", "parts": [{"text": m["content"]}]})
    return system, out


def gemini(client: Any, model: str, **config):
    """A model function for ``run_agent`` backed by Gemini.

    ``client`` is a ``google.genai.Client()`` (for the Gemini API or Vertex
    AI). Keyword arguments become the request's generation config, for example
    ``temperature=0`` or ``max_output_tokens=4096``. The model's own parts,
    thought signatures included, are sent back unchanged on later turns.
    """

    async def call(messages: list[dict], tools: list[dict]) -> dict:
        system, contents = to_request(messages)
        cfg = dict(config)
        if system:
            cfg["system_instruction"] = system
        if tools:
            cfg["tools"] = [{"function_declarations": [
                {"name": t["name"], "description": t.get("description", ""),
                 "parameters_json_schema": t.get("parameters") or {"type": "object", "properties": {}}}
                for t in tools]}]
            cfg["automatic_function_calling"] = {"disable": True}
        response = await invoke(client.aio.models.generate_content, model=model, contents=contents, config=cfg)
        if not response.candidates:
            raise TerminalError("the model returned nothing; the request may have been blocked", code="refusal",
                                data=dump(getattr(response, "prompt_feedback", None)))
        candidate = response.candidates[0]
        reason = getattr(candidate.finish_reason, "name", candidate.finish_reason)
        if reason == "MAX_TOKENS":
            raise TerminalError("the reply was cut off at the token limit; raise max_output_tokens", code="max_tokens")
        if reason in ("SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII"):
            raise TerminalError(f"the reply was blocked ({reason})", code="refusal")
        content = dump(candidate.content) if candidate.content else {"role": "model", "parts": []}
        text, calls = [], []
        for part in content.get("parts") or []:
            if part.get("function_call"):
                fc = part["function_call"]
                # Gemini may give no id for a call; make one that is the same on every replay.
                call_id = fc.get("id") or f"{fc['name']}-{len(messages)}-{len(calls)}"
                calls.append({"id": call_id, "name": fc["name"], "arguments": fc.get("args") or {}})
            elif part.get("text") and not part.get("thought"):
                text.append(part["text"])
        return {"content": "".join(text) or None, "tool_calls": calls,
                "raw": {"provider": PROVIDER, "content": content},
                "usage": dump(getattr(response, "usage_metadata", None))}

    return call
