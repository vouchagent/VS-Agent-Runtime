"""The model adapters, exercised through the providers' real SDKs against a
local stand-in server. This checks the requests each SDK accepts and sends and
the replies it parses; it does not call any provider."""
import json
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from vsruntime import Runtime, durable_step
from vsruntime.agents import Tool, run_agent

from conftest import run, worker

TEXT = "Acme has 3 overdue invoices."
ARGS = {"customer": "acme"}

REPLIES = {
    "anthropic": [
        {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "stop_reason": "tool_use",
         "stop_sequence": None, "usage": {"input_tokens": 10, "output_tokens": 5},
         "content": [{"type": "thinking", "thinking": "", "signature": "sig1"},
                     {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": ARGS}]},
        {"id": "msg_2", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "stop_reason": "end_turn",
         "stop_sequence": None, "usage": {"input_tokens": 20, "output_tokens": 8},
         "content": [{"type": "text", "text": TEXT}]},
    ],
    "chat": [
        {"id": "c1", "object": "chat.completion", "created": 1, "model": "m",
         "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
         "choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
             "role": "assistant", "content": None,
             "tool_calls": [{"id": "call_1", "type": "function",
                             "function": {"name": "lookup", "arguments": json.dumps(ARGS)}}]}}]},
        {"id": "c2", "object": "chat.completion", "created": 2, "model": "m",
         "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
         "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": TEXT}}]},
    ],
    "responses": [
        {"id": "resp_1", "object": "response", "created_at": 1, "model": "m", "status": "completed",
         "parallel_tool_calls": True, "tool_choice": "auto", "tools": [],
         "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2,
                   "input_tokens_details": {"cached_tokens": 0}, "output_tokens_details": {"reasoning_tokens": 0}},
         "output": [{"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "enc"},
                    {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "lookup",
                     "arguments": json.dumps(ARGS), "status": "completed"}]},
        {"id": "resp_2", "object": "response", "created_at": 2, "model": "m", "status": "completed",
         "parallel_tool_calls": True, "tool_choice": "auto", "tools": [],
         "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2,
                   "input_tokens_details": {"cached_tokens": 0}, "output_tokens_details": {"reasoning_tokens": 0}},
         "output": [{"type": "message", "id": "m_1", "role": "assistant", "status": "completed",
                     "content": [{"type": "output_text", "text": TEXT, "annotations": []}]}]},
    ],
    "bedrock": [
        {"output": {"message": {"role": "assistant", "content": [
            {"toolUse": {"toolUseId": "tu_1", "name": "lookup", "input": ARGS}}]}},
         "stopReason": "tool_use", "usage": {"inputTokens": 1, "outputTokens": 1, "totalTokens": 2},
         "metrics": {"latencyMs": 1}},
        {"output": {"message": {"role": "assistant", "content": [{"text": TEXT}]}},
         "stopReason": "end_turn", "usage": {"inputTokens": 1, "outputTokens": 1, "totalTokens": 2},
         "metrics": {"latencyMs": 1}},
    ],
    "gemini": [
        {"candidates": [{"content": {"role": "model", "parts": [
            {"functionCall": {"name": "lookup", "args": ARGS}, "thoughtSignature": "YWJj"}]}, "finishReason": "STOP"}],
         "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1}},
        {"candidates": [{"content": {"role": "model", "parts": [{"text": TEXT}]}, "finishReason": "STOP"}],
         "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1}},
    ],
}


def _kind(path: str) -> str:
    if "/converse" in path:
        return "bedrock"
    if "generatecontent" in path.lower():
        return "gemini"
    if path.endswith("/chat/completions"):
        return "chat"
    if "/responses" in path:
        return "responses"
    return "anthropic"


def _pieces(text: str) -> list[str]:
    words = text.split(" ")
    return [w + (" " if n < len(words) - 1 else "") for n, w in enumerate(words)]


def _aws_event(kind: str, payload: dict) -> bytes:
    """One message in the AWS event stream encoding, as Bedrock sends a streamed reply."""
    import struct
    import zlib
    headers = b""
    for name, value in ((":event-type", kind), (":content-type", "application/json"), (":message-type", "event")):
        headers += bytes([len(name)]) + name.encode() + b"\x07" + struct.pack(">H", len(value)) + value.encode()
    body = json.dumps(payload).encode()
    prelude = struct.pack(">II", 16 + len(headers) + len(body), len(headers))
    message = prelude + struct.pack(">I", zlib.crc32(prelude)) + headers + body
    return message + struct.pack(">I", zlib.crc32(message))


def _sse(kind: str, reply: dict):
    """The same reply as the provider would stream it, a few characters at a time."""
    out = []

    def ev(name, data):
        out.append((f"event: {name}\n" if name else "") + f"data: {json.dumps(data)}\n\n")

    if kind == "anthropic":
        ev("message_start", {"type": "message_start", "message": {**reply, "content": [], "stop_reason": None,
                                                                 "usage": {"input_tokens": reply["usage"]["input_tokens"], "output_tokens": 0}}})
        for i, b in enumerate(reply["content"]):
            if b["type"] == "text":
                ev("content_block_start", {"type": "content_block_start", "index": i, "content_block": {"type": "text", "text": ""}})
                for piece in _pieces(b["text"]):
                    ev("content_block_delta", {"type": "content_block_delta", "index": i, "delta": {"type": "text_delta", "text": piece}})
            elif b["type"] == "tool_use":
                ev("content_block_start", {"type": "content_block_start", "index": i, "content_block": {**b, "input": {}}})
                ev("content_block_delta", {"type": "content_block_delta", "index": i,
                                           "delta": {"type": "input_json_delta", "partial_json": json.dumps(b["input"])}})
            else:
                ev("content_block_start", {"type": "content_block_start", "index": i, "content_block": {**b, "signature": ""}})
                ev("content_block_delta", {"type": "content_block_delta", "index": i,
                                           "delta": {"type": "signature_delta", "signature": b["signature"]}})
            ev("content_block_stop", {"type": "content_block_stop", "index": i})
        ev("message_delta", {"type": "message_delta", "delta": {"stop_reason": reply["stop_reason"], "stop_sequence": None},
                             "usage": {"output_tokens": reply["usage"]["output_tokens"]}})
        ev("message_stop", {"type": "message_stop"})
        return "".join(out)
    if kind == "responses":
        n = 0
        for item in reply["output"]:
            for part in item.get("content") or []:
                for piece in _pieces(part.get("text") or ""):
                    n += 1
                    ev("response.output_text.delta", {"type": "response.output_text.delta", "item_id": item["id"],
                                                      "output_index": 0, "content_index": 0, "delta": piece,
                                                      "sequence_number": n, "logprobs": []})
        ev("response.completed", {"type": "response.completed", "response": reply, "sequence_number": n + 1})
        return "".join(out)
    if kind == "gemini":
        parts = reply["candidates"][0]["content"]["parts"]
        if "text" not in parts[0]:
            ev(None, reply)                           # a function call arrives whole
        else:
            pieces = _pieces(parts[0]["text"])
            for i, piece in enumerate(pieces):
                chunk = {"candidates": [{"content": {"role": "model", "parts": [{"text": piece}]}}]}
                if i == len(pieces) - 1:
                    chunk["candidates"][0]["finishReason"] = "STOP"
                    chunk["usageMetadata"] = reply["usageMetadata"]
                ev(None, chunk)
        return "".join(out)
    if kind == "bedrock":
        frames = [_aws_event("messageStart", {"role": "assistant"})]
        for i, block in enumerate(reply["output"]["message"]["content"]):
            if "toolUse" in block:
                use, args = block["toolUse"], json.dumps(block["toolUse"]["input"])
                frames.append(_aws_event("contentBlockStart", {"contentBlockIndex": i, "start": {"toolUse": {
                    "toolUseId": use["toolUseId"], "name": use["name"]}}}))
                for part in (args[:6], args[6:]):
                    frames.append(_aws_event("contentBlockDelta", {"contentBlockIndex": i, "delta": {"toolUse": {"input": part}}}))
            else:
                for piece in _pieces(block["text"]):
                    frames.append(_aws_event("contentBlockDelta", {"contentBlockIndex": i, "delta": {"text": piece}}))
            frames.append(_aws_event("contentBlockStop", {"contentBlockIndex": i}))
        frames.append(_aws_event("messageStop", {"stopReason": reply["stopReason"]}))
        frames.append(_aws_event("metadata", {"usage": reply["usage"], "metrics": reply["metrics"]}))
        return b"".join(frames)
    base = {"id": reply["id"], "object": "chat.completion.chunk", "created": 1, "model": reply["model"]}
    choice = reply["choices"][0]
    msg = choice["message"]
    for piece in _pieces(msg.get("content") or ""):
        ev(None, {**base, "choices": [{"index": 0, "delta": {"role": "assistant", "content": piece}, "finish_reason": None}]})
    for i, c in enumerate(msg.get("tool_calls") or []):
        ev(None, {**base, "choices": [{"index": 0, "finish_reason": None, "delta": {"tool_calls": [
            {"index": i, "id": c["id"], "type": "function", "function": {"name": c["function"]["name"], "arguments": ""}}]}}]})
        args = c["function"]["arguments"]
        for part in (args[:5], args[5:]):
            ev(None, {**base, "choices": [{"index": 0, "finish_reason": None, "delta": {"tool_calls": [
                {"index": i, "function": {"arguments": part}}]}}]})
    ev(None, {**base, "choices": [{"index": 0, "delta": {}, "finish_reason": choice["finish_reason"]}]})
    ev(None, {**base, "choices": [], "usage": reply["usage"]})
    return "".join(out) + "data: [DONE]\n\n"


@pytest.fixture
def provider():
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
            kind = _kind(self.path)
            n = sum(1 for s in seen if s["kind"] == kind)
            seen.append({"kind": kind, "path": self.path, "body": body, "headers": dict(self.headers)})
            if body.get("stream") or "streamGenerateContent" in self.path or "converse-stream" in self.path:
                seen[-1]["streamed"] = True
                data = _sse(kind, REPLIES[kind][min(n, 1)])
                data = data if isinstance(data, bytes) else data.encode()
                self.send_response(200)
                self.send_header("content-type", "application/vnd.amazon.eventstream" if kind == "bedrock" else "text/event-stream")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            data = json.dumps(REPLIES[kind][min(n, 1)]).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}", seen
    server.shutdown()


def _agent(model, system=True):
    """Run the loop to the end with this model and return (result, tool uses)."""
    rt = Runtime("sqlite://")
    used = []

    def lookup(customer):
        used.append(customer)
        return {"customer": customer, "overdue": 3}

    tools = [Tool("lookup", lookup, "Find a customer's overdue invoices",
                  {"type": "object", "properties": {"customer": {"type": "string"}}, "required": ["customer"]})]
    svc = rt.service("agents")

    @svc.handler()
    async def chase(ctx, question):
        start = ([{"role": "system", "content": "Be brief."}] if system else []) + [{"role": "user", "content": question}]
        return await run_agent(ctx, model=model, tools=tools, messages=start)

    async def main():
        async with worker(rt):
            return await rt.call(chase, "What does Acme owe?", timeout=20)
    out = run(main())
    rt.close()
    assert out["output"] == TEXT and out["turns"] == 2 and used == ["acme"]
    return out


def test_claude(provider):
    anthropic = pytest.importorskip("anthropic")
    from vsruntime.models import claude
    url, seen = provider
    out = _agent(claude(anthropic.AsyncAnthropic(api_key="test", base_url=url, max_retries=0)))
    first, second = [s["body"] for s in seen]
    assert first["model"] == "claude-opus-5-5" and first["system"] == "Be brief."
    assert first["tools"][0]["name"] == "lookup" and first["tools"][0]["input_schema"]["required"] == ["customer"]
    assert first["fallbacks"] == "default" and "server-side-fallback" in seen[0]["headers"]["anthropic-beta"]
    # the model's own blocks go back unchanged, thinking and its signature included
    assert second["messages"][1] == {"role": "assistant", "content": [
        {"type": "thinking", "thinking": "", "signature": "sig1"},
        {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": ARGS}]}
    assert second["messages"][2]["content"] == [
        {"type": "tool_result", "tool_use_id": "toolu_1", "content": json.dumps({"customer": "acme", "overdue": 3})}]
    assert out["usage"][0]["input_tokens"] == 10

    seen.clear()
    _agent(claude(anthropic.Anthropic(api_key="test", base_url=url, max_retries=0), fallbacks=None))   # blocking client
    assert "fallbacks" not in seen[0]["body"] and "anthropic-beta" not in seen[0]["headers"]


def test_openai_chat(provider):
    openai = pytest.importorskip("openai")
    from vsruntime.models import openai_chat
    url, seen = provider
    _agent(openai_chat(openai.AsyncOpenAI(api_key="test", base_url=url + "/v1", max_retries=0), "some-model"))
    first, second = [s["body"] for s in seen]
    assert first["messages"][0] == {"role": "system", "content": "Be brief."}
    assert first["tools"][0]["function"]["name"] == "lookup"
    assert second["messages"][2]["tool_calls"][0]["function"] == {"name": "lookup", "arguments": json.dumps(ARGS)}
    assert second["messages"][3] == {"role": "tool", "tool_call_id": "call_1",
                                     "content": json.dumps({"customer": "acme", "overdue": 3})}


def test_openai_responses(provider):
    openai = pytest.importorskip("openai")
    from vsruntime.models import openai_responses
    url, seen = provider
    _agent(openai_responses(openai.AsyncOpenAI(api_key="test", base_url=url + "/v1", max_retries=0), "some-model"))
    first, second = [s["body"] for s in seen]
    assert first["instructions"] == "Be brief." and first["store"] is False
    assert first["tools"][0] == {"type": "function", "name": "lookup",
                                 "description": "Find a customer's overdue invoices",
                                 "parameters": first["tools"][0]["parameters"]}
    kinds = [i.get("type", i.get("role")) for i in second["input"]]
    assert kinds == ["user", "reasoning", "function_call", "function_call_output"]
    assert second["input"][1]["encrypted_content"] == "enc"          # reasoning goes back unchanged
    assert second["input"][3]["call_id"] == "call_1"


def test_bedrock_converse(provider):
    boto3 = pytest.importorskip("boto3")
    from vsruntime.models import bedrock_converse
    url, seen = provider
    client = boto3.client("bedrock-runtime", region_name="us-east-1", endpoint_url=url,
                          aws_access_key_id="test", aws_secret_access_key="test")
    _agent(bedrock_converse(client, "some.model-id", inferenceConfig={"maxTokens": 500}))
    first, second = [s["body"] for s in seen]
    assert "/model/some.model-id/converse" in seen[0]["path"]
    assert first["system"] == [{"text": "Be brief."}] and first["inferenceConfig"] == {"maxTokens": 500}
    assert first["toolConfig"]["tools"][0]["toolSpec"]["inputSchema"]["json"]["required"] == ["customer"]
    assert second["messages"][1]["content"] == [{"toolUse": {"toolUseId": "tu_1", "name": "lookup", "input": ARGS}}]
    assert second["messages"][2]["content"] == [{"toolResult": {
        "toolUseId": "tu_1", "content": [{"json": {"customer": "acme", "overdue": 3}}], "status": "success"}}]


def test_gemini(provider):
    genai = pytest.importorskip("google.genai")
    from vsruntime.models import gemini
    url, seen = provider
    client = genai.Client(api_key="test", http_options={"base_url": url})
    out = _agent(gemini(client, "some-model", temperature=0))
    first, second = [s["body"] for s in seen]
    assert first["systemInstruction"]["parts"][0]["text"] == "Be brief."
    assert first["tools"][0]["functionDeclarations"][0]["name"] == "lookup"
    assert first["generationConfig"]["temperature"] == 0
    assert second["contents"][1]["parts"][0]["thoughtSignature"] == "YWJj"       # sent back unchanged
    assert second["contents"][2]["parts"][0]["functionResponse"] == {
        "name": "lookup", "response": {"customer": "acme", "overdue": 3}}
    assert out["messages"][3]["tool_call_id"] == "lookup-2-0"        # Gemini gave no id: a stable one is made


def test_a_refusal_is_not_retried(provider):
    anthropic = pytest.importorskip("anthropic")
    from vsruntime import InvocationFailed
    from vsruntime.models import claude
    url, seen = provider
    REPLIES["anthropic"][0] = dict(REPLIES["anthropic"][0], stop_reason="refusal", content=[])
    try:
        with pytest.raises(InvocationFailed) as err:
            _agent(claude(anthropic.AsyncAnthropic(api_key="test", base_url=url, max_retries=0)))
        assert err.value.data["error"]["code"] == "refusal" and len(seen) == 1
    finally:
        REPLIES["anthropic"][0] = dict(REPLIES["anthropic"][0], stop_reason="tool_use", content=[
            {"type": "thinking", "thinking": "", "signature": "sig1"},
            {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": ARGS}])


def test_durable_step_makes_any_framework_loop_durable():
    """A loop we do not control (it stands for any agent framework) calls our
    model and tools. Decorating them is enough to make its run survive a replay."""
    rt = Runtime("sqlite://")
    calls = {"model": 0, "tool": 0, "send": 0}

    @dataclass
    class Reply:
        text: str
        tool: str | None = None

    @durable_step(returns=Reply)
    async def model(history: list) -> Reply:
        calls["model"] += 1
        return Reply("done", None) if len(history) > 1 else Reply("", "lookup")

    @durable_step
    def lookup(customer: str) -> dict:
        calls["tool"] += 1
        return {"customer": customer, "overdue": 3}

    @durable_step(at_most_once=True)
    async def send(to: str) -> str:
        calls["send"] += 1
        return f"sent to {to}"

    async def framework_run(question: str) -> str:
        history = [question]
        while True:
            reply = await model(history)
            assert isinstance(reply, Reply)
            if reply.tool is None:
                return reply.text
            history.append(await lookup("acme"))

    svc = rt.service("agents")

    @svc.handler()
    async def chase(ctx, question):
        answer = await framework_run(question)
        await ctx.sleep(0.2)                     # parks; the handler runs again from the top afterwards
        return [answer, await send("acme")]

    async def main():
        assert await lookup("outside a handler") == {"customer": "outside a handler", "overdue": 3}
        async with worker(rt):
            i = await rt.submit(chase, "What does Acme owe?")
            assert await rt.result(i, 10) == ["done", "sent to acme"]
            assert [e["name"] for e in await rt.journal(i)] == ["model", "lookup", "model", "sleep", "send"]
    run(main())
    rt.close()
    assert calls == {"model": 2, "tool": 2, "send": 1}       # tool: once in the handler, once outside it


def _streamed(model, prices=None):
    """Run the loop with stream=True; return (result, text events, other event types, the worker)."""
    rt = Runtime("sqlite://", prices=prices)
    tools = [Tool("lookup", lambda customer: {"customer": customer, "overdue": 3}, "Find a customer's overdue invoices",
                  {"type": "object", "properties": {"customer": {"type": "string"}}, "required": ["customer"]})]

    @rt.service("agents").handler()
    async def chase(ctx, question):
        return await run_agent(ctx, model=model, tools=tools, messages=[{"role": "user", "content": question}], stream=True)

    async def main():
        w = worker(rt)
        async with w:
            inv = await rt.submit(chase, "What does Acme owe?")
            events = [e["data"] async for e in rt.stream(inv)]
            return await rt.result(inv, 20), events, w
    out, events, w = run(main())
    rt.close()
    assert out["output"] == TEXT
    return out, [e["text"] for e in events if e["type"] == "text"], [e["type"] for e in events if e["type"] != "text"], w


def test_the_models_words_are_streamed_as_they_arrive(provider):
    anthropic = pytest.importorskip("anthropic")
    openai = pytest.importorskip("openai")
    from vsruntime.models import bedrock_converse, claude, openai_chat
    url, seen = provider
    words = _pieces(TEXT)

    out, text, other, w = _streamed(claude(anthropic.AsyncAnthropic(api_key="test", base_url=url, max_retries=0)),
                                    prices={"claude-opus-5-5": (5.0, 25.0)})
    assert text == words and other == ["tool_call", "tool_result", "done"]          # piece by piece, in order
    assert all(s["body"].get("stream") for s in seen) and out["messages"][1]["raw"]["content"][0]["signature"] == "sig1"
    assert (w.counters["tokens_in"], w.counters["tokens_out"]) == (30, 13)          # 10+20 in, 5+8 out
    assert abs(w.cost - (30 * 5.0 + 13 * 25.0) / 1_000_000) < 1e-12

    seen.clear()
    out, text, other, w = _streamed(openai_chat(openai.AsyncOpenAI(api_key="test", base_url=url + "/v1", max_retries=0), "m"))
    assert text == words and other == ["tool_call", "tool_result", "done"]
    assert seen[0]["body"]["stream_options"] == {"include_usage": True}
    assert out["messages"][1]["tool_calls"] == [{"id": "call_1", "name": "lookup", "arguments": ARGS}]
    assert (w.counters["tokens_in"], w.counters["tokens_out"]) == (2, 2)

    seen.clear()
    from vsruntime.models import gemini, openai_responses
    out, text, other, w = _streamed(openai_responses(openai.AsyncOpenAI(api_key="test", base_url=url + "/v1", max_retries=0), "m"))
    assert text == words and other == ["tool_call", "tool_result", "done"] and all(s.get("streamed") for s in seen)
    assert out["messages"][1]["raw"]["content"][0]["encrypted_content"] == "enc"       # reasoning still goes back unchanged
    assert (w.counters["tokens_in"], w.counters["tokens_out"]) == (2, 2)

    seen.clear()
    boto3 = pytest.importorskip("boto3")
    client = boto3.client("bedrock-runtime", region_name="us-east-1", endpoint_url=url, aws_access_key_id="x",
                          aws_secret_access_key="x")
    out, text, other, w = _streamed(bedrock_converse(client, "some.model"))
    assert text == words and other == ["tool_call", "tool_result", "done"]
    assert all("converse-stream" in s["path"] for s in seen)
    assert out["messages"][1]["tool_calls"] == [{"id": "tu_1", "name": "lookup", "arguments": ARGS}]
    assert out["messages"][1]["raw"]["content"] == [{"toolUse": {"toolUseId": "tu_1", "name": "lookup", "input": ARGS}}]
    assert (w.counters["tokens_in"], w.counters["tokens_out"]) == (2, 2)

    seen.clear()
    genai = pytest.importorskip("google.genai")
    g = genai.Client(api_key="test", http_options={"base_url": url})
    out, text, other, w = _streamed(gemini(g, "gemini-test"))
    assert text == words and other == ["tool_call", "tool_result", "done"]
    assert all("streamGenerateContent" in s["path"] for s in seen)
    assert out["messages"][1]["raw"]["content"]["parts"][0]["thought_signature"]       # the signature still goes back
    assert out["messages"][3]["raw"]["content"]["parts"] == [{"text": TEXT}]            # the pieces are one part again

    # A blocking client, or an adapter told not to stream, gives each turn's text whole.
    _, text, _, _ = _streamed(claude(anthropic.Anthropic(api_key="test", base_url=url, max_retries=0)))
    assert text == [TEXT]
    _, text, _, _ = _streamed(openai_responses(openai.OpenAI(api_key="test", base_url=url + "/v1", max_retries=0), "m"))
    assert text == [TEXT]
    _, text, _, _ = _streamed(bedrock_converse(client, "some.model", streaming=False))
    assert text == [TEXT]
