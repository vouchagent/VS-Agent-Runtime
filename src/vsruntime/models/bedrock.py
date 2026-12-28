"""Any model on Amazon Bedrock, through the Converse API."""
from __future__ import annotations

import asyncio
import json
from typing import Any

from ..errors import TerminalError
from ._common import grouped, invoke, is_error, raw_of, split_system

PROVIDER = "bedrock"


def to_request(messages: list[dict]) -> tuple[str, list[dict]]:
    system, rest = split_system(messages)
    out: list[dict] = []
    for m in grouped(rest):
        if isinstance(m, list):
            out.append({"role": "user", "content": [{"toolResult": {
                "toolUseId": t["tool_call_id"],
                "content": [{"json": t["content"]} if isinstance(t["content"], dict) else
                            {"text": t["content"] if isinstance(t["content"], str) else json.dumps(t["content"])}],
                "status": "error" if is_error(t["content"]) else "success",
            }} for t in m]})
        elif m["role"] == "assistant":
            blocks = raw_of(m, PROVIDER)
            if blocks is None:
                blocks = [{"text": m["content"]}] if m.get("content") else []
                blocks += [{"toolUse": {"toolUseId": c["id"], "name": c["name"], "input": c.get("arguments") or {}}}
                           for c in m.get("tool_calls") or []]
            out.append({"role": "assistant", "content": blocks})
        else:
            out.append({"role": "user", "content": [{"text": m["content"]}]})
    return system, out


def _read_stream(events, on_text) -> dict:
    """Put a ConverseStream back together as the answer ``converse`` would have given."""
    blocks: dict[int, dict] = {}
    out: dict = {"stopReason": None, "usage": None}
    for event in events:
        if "contentBlockStart" in event:
            e = event["contentBlockStart"]
            use = (e.get("start") or {}).get("toolUse")
            if use:
                blocks[e["contentBlockIndex"]] = {"toolUse": {"toolUseId": use["toolUseId"], "name": use["name"]}, "_input": []}
        elif "contentBlockDelta" in event:
            e = event["contentBlockDelta"]
            delta, block = e.get("delta") or {}, blocks.setdefault(e["contentBlockIndex"], {})
            if "text" in delta:
                block["text"] = block.get("text", "") + delta["text"]
                on_text(delta["text"])
            elif "toolUse" in delta:
                block.setdefault("_input", []).append(delta["toolUse"].get("input") or "")
            elif "reasoningContent" in delta:
                r, kept = delta["reasoningContent"], block.setdefault("reasoningContent", {})
                if "redactedContent" in r:
                    kept["redactedContent"] = r["redactedContent"]
                else:
                    words = kept.setdefault("reasoningText", {"text": ""})
                    words["text"] += r.get("text") or ""
                    if r.get("signature"):
                        words["signature"] = words.get("signature", "") + r["signature"]
        elif "messageStop" in event:
            out["stopReason"] = event["messageStop"].get("stopReason")
        elif "metadata" in event:
            out["usage"] = event["metadata"].get("usage")
        else:                                   # the service reports a failure as an event of its own
            for name, detail in event.items():
                if name.endswith("Exception"):
                    raise RuntimeError(f"{name}: {(detail or {}).get('message', '')}")
    content = []
    for _, block in sorted(blocks.items()):
        if "toolUse" in block:
            block["toolUse"]["input"] = json.loads("".join(block.pop("_input")) or "{}")
        block.pop("_input", None)
        if block:
            content.append(block)
    out["output"] = {"message": {"role": "assistant", "content": content}}
    return out


def bedrock_converse(client: Any, model_id: str, *, streaming: bool = True, **params):
    """A model function for ``run_agent`` backed by Bedrock's Converse API.

    ``client`` is ``boto3.client("bedrock-runtime")``. ``model_id`` is a
    Bedrock model id or inference profile. Other keyword arguments go to
    ``converse`` unchanged, for example
    ``inferenceConfig={"maxTokens": 4096}`` or ``guardrailConfig={...}``.

    When the agent streams, ``converse_stream`` is used and the text is passed
    on as it arrives. ``streaming=False`` keeps to ``converse``, for a model
    that cannot stream with tools; each turn's text is then passed on whole.
    """

    async def call(messages: list[dict], tools: list[dict], on_text=None) -> dict:
        """``on_text``, if given, is called with each piece of text as the model writes it."""
        system, history = to_request(messages)
        request = dict(modelId=model_id, messages=history, **params)
        if system:
            request["system"] = [{"text": system}]
        if tools:
            request["toolConfig"] = {"tools": [{"toolSpec": {
                "name": t["name"], "description": t.get("description") or t["name"],
                "inputSchema": {"json": t.get("parameters") or {"type": "object", "properties": {}}}}}
                for t in tools]}
        if on_text is not None and streaming:
            response = await asyncio.to_thread(lambda: _read_stream(client.converse_stream(**request)["stream"], on_text))
        else:
            response = await invoke(client.converse, **request)
        reason = response.get("stopReason")
        if reason in ("guardrail_intervened", "content_filtered"):
            raise TerminalError(f"the reply was blocked ({reason})", code="refusal")
        if reason == "max_tokens":
            raise TerminalError("the reply was cut off at the token limit; raise inferenceConfig.maxTokens",
                                code="max_tokens")
        blocks = response["output"]["message"]["content"]
        if on_text is not None and not streaming:
            whole = "".join(b["text"] for b in blocks if "text" in b)
            if whole:
                on_text(whole)
        out = {
            "content": "".join(b["text"] for b in blocks if "text" in b) or None,
            "tool_calls": [{"id": b["toolUse"]["toolUseId"], "name": b["toolUse"]["name"],
                            "arguments": b["toolUse"].get("input") or {}} for b in blocks if "toolUse" in b],
            "usage": response.get("usage"),
        }
        try:
            # Keep the provider's own blocks (reasoning and its signature) when they are plain data.
            out["raw"] = {"provider": PROVIDER, "content": json.loads(json.dumps(blocks))}
        except (TypeError, ValueError):
            pass
        return out

    return call
