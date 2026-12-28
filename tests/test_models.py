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
    if "generateContent" in path:
        return "gemini"
    if path.endswith("/chat/completions"):
        return "chat"
    if "/responses" in path:
        return "responses"
    return "anthropic"


@pytest.fixture
def provider():
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
            kind = _kind(self.path)
            n = sum(1 for s in seen if s["kind"] == kind)
            seen.append({"kind": kind, "path": self.path, "body": body, "headers": dict(self.headers)})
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
