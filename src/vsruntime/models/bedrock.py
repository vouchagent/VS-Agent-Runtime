"""Any model on Amazon Bedrock, through the Converse API."""
from __future__ import annotations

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


def bedrock_converse(client: Any, model_id: str, **params):
    """A model function for ``run_agent`` backed by Bedrock's Converse API.

    ``client`` is ``boto3.client("bedrock-runtime")``. ``model_id`` is a
    Bedrock model id or inference profile. Other keyword arguments go to
    ``converse`` unchanged, for example
    ``inferenceConfig={"maxTokens": 4096}`` or ``guardrailConfig={...}``.
    """

    async def call(messages: list[dict], tools: list[dict]) -> dict:
        system, history = to_request(messages)
        request = dict(modelId=model_id, messages=history, **params)
        if system:
            request["system"] = [{"text": system}]
        if tools:
            request["toolConfig"] = {"tools": [{"toolSpec": {
                "name": t["name"], "description": t.get("description") or t["name"],
                "inputSchema": {"json": t.get("parameters") or {"type": "object", "properties": {}}}}}
                for t in tools]}
        response = await invoke(client.converse, **request)
        reason = response.get("stopReason")
        if reason in ("guardrail_intervened", "content_filtered"):
            raise TerminalError(f"the reply was blocked ({reason})", code="refusal")
        if reason == "max_tokens":
            raise TerminalError("the reply was cut off at the token limit; raise inferenceConfig.maxTokens",
                                code="max_tokens")
        blocks = response["output"]["message"]["content"]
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
