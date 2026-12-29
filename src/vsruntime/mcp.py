"""The Model Context Protocol, both ways.

**As a server.** ``runtime.expose_mcp(handler, ...)`` makes a handler a tool that any MCP client (an
agent, an IDE, another runtime) can call. The HTTP application serves them at ``/mcp`` (Streamable HTTP,
JSON responses), behind the same tokens as the rest of the API: a call needs the operator role. A call
starts an invocation and waits up to ``wait`` seconds for its result; when the work takes longer the
reply names the invocation, and the built-in tool ``vsrt_get_result`` collects it later. Every call is
an invocation: durable, audited, tagged ``source:mcp``.

**As a client.** ``MCPClient`` talks to an MCP server over HTTP or over a command's standard input
and output. Calls to it are durable steps::

    docs = MCPClient("https://tools.example.com/mcp", headers={"Authorization": "Bearer ..."})

    @agents.handler()
    async def ask(ctx, question):
        specs = await ctx.step("tool list", docs.tools)                # one listing, recorded
        out = await run_agent(ctx, model=claude(...), tools=docs.as_tools(specs), messages=[...])
        # or one call by hand, as a step of its own:
        row = await docs.call_step(ctx, "lookup", {"id": 7}, at_most_once=False)
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import urllib.request
from typing import Any

from .errors import TerminalError

PROTOCOL = "2025-06-18"
SUPPORTED = ("2025-06-18", "2025-03-26", "2024-11-05")
_TOOL_NAME = re.compile(r"^[A-Za-z0-9_.\-]{1,128}$")


# ------------------------------------------------------------------------ server

class Exposed:
    def __init__(self, target, name, description, schema, wait, tags):
        self.target, self.name, self.description, self.schema, self.wait, self.tags = target, name, description, schema, wait, tags


def tool_text(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, default=str)


class MCPServer:
    """What the runtime serves at ``/mcp``."""

    def __init__(self, runtime):
        self.runtime = runtime
        self.tools: dict[str, Exposed] = {}

    def expose(self, target, *, name: str | None = None, description: str = "", input_schema: dict | None = None,
               wait: float = 25.0, tags: dict | None = None) -> str:
        rt = self.runtime
        spec = rt._spec(target)
        name = name or f"{spec.service}_{spec.name}"
        if not _TOOL_NAME.match(name) or name.startswith("vsrt_"):
            raise ValueError(f"bad tool name {name!r}: letters, digits, '_', '-' and '.'; 'vsrt_' is kept for built-in tools")
        schema = dict(input_schema or {"type": "object", "additionalProperties": True})
        if spec.needs_key:
            schema = {**schema, "properties": {**(schema.get("properties") or {}),
                                               "key": {"type": "string", "description": f"the key of the {spec.kind}"}},
                      "required": sorted({*(schema.get("required") or []), "key"})}
        self.tools[name] = Exposed((spec.service, spec.name), name, description or f"Runs {spec.service}.{spec.name}",
                                   schema, wait, {"source": "mcp", **(tags or {})})
        return name

    def listing(self) -> list[dict]:
        out = [{"name": t.name, "description": t.description, "inputSchema": t.schema} for t in self.tools.values()]
        out.append({"name": "vsrt_get_result", "description": "Collect the result of work an earlier call reported as still running.",
                    "inputSchema": {"type": "object", "properties": {
                        "invocation_id": {"type": "string"},
                        "wait": {"type": "number", "description": "seconds to wait, at most 25"}}, "required": ["invocation_id"]}})
        return out

    async def _outcome(self, inv_id: str, wait: float, namespaces) -> dict:
        rt = self.runtime
        try:
            result = await rt.result(inv_id, wait)
        except TimeoutError:
            return {"content": [{"type": "text", "text": f"Still running. Call vsrt_get_result with invocation_id {inv_id}."}],
                    "isError": False, "_meta": {"invocation_id": inv_id}}
        except Exception as exc:                       # the invocation failed or was cancelled
            return {"content": [{"type": "text", "text": getattr(exc, "message", None) or str(exc)}], "isError": True,
                    "_meta": {"invocation_id": inv_id}}
        out = {"content": [{"type": "text", "text": tool_text(result)}], "isError": False, "_meta": {"invocation_id": inv_id}}
        if isinstance(result, dict):
            out["structuredContent"] = result
        return out

    async def call(self, name: str, args: dict, namespace: str, namespaces) -> dict:
        rt = self.runtime
        if name == "vsrt_get_result":
            inv_id = str(args.get("invocation_id", ""))
            row = await rt.get(inv_id)
            if namespaces is not None and (row.get("namespace") or "default") not in namespaces:
                raise TerminalError("no such invocation", code="not_found")
            return await self._outcome(inv_id, min(float(args.get("wait") or 0), 25.0), namespaces)
        tool = self.tools.get(name)
        if tool is None:
            raise TerminalError(f"unknown tool {name}", code="unknown_tool")
        args = dict(args or {})
        spec = rt._spec(tool.target)
        key = str(args.pop("key")) if spec.needs_key and "key" in args else None
        inv_id = await rt.submit(tool.target, args, key=key, namespace=namespace, tags=tool.tags,
                                 headers={"source": f"mcp:{name}"})
        return await self._outcome(inv_id, tool.wait, namespaces)

    async def handle(self, msg: Any, namespace: str, namespaces) -> dict | None:
        """One JSON-RPC message. None for a notification."""
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "not a JSON-RPC 2.0 message"}}
        mid, method, params = msg.get("id"), msg.get("method"), msg.get("params") or {}
        if "id" not in msg:
            return None                                 # a notification: nothing to answer
        try:
            if method == "initialize":
                asked = params.get("protocolVersion")
                result = {"protocolVersion": asked if asked in SUPPORTED else PROTOCOL,
                          "capabilities": {"tools": {"listChanged": False}},
                          "serverInfo": {"name": "vs-agent-runtime", "version": _version()}}
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": self.listing()}
            elif method == "tools/call":
                result = await self.call(params.get("name", ""), params.get("arguments") or {}, namespace, namespaces)
            else:
                return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"unknown method {method}"}}
        except TerminalError as exc:
            if exc.code in ("unknown_tool",):
                return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32602, "message": exc.message}}
            result = {"content": [{"type": "text", "text": exc.message}], "isError": True}
        except (ValueError, TypeError) as exc:
            result = {"content": [{"type": "text", "text": str(exc)}], "isError": True}
        return {"jsonrpc": "2.0", "id": mid, "result": result}


def _version() -> str:
    from . import __version__
    return __version__


# ------------------------------------------------------------------------ client

class MCPError(RuntimeError):
    pass


class MCPClient:
    """A connection to an MCP server: ``MCPClient(url, headers=...)`` for HTTP, or
    ``MCPClient(command=["python", "server.py"], env={...})`` for a program speaking over standard input and output."""

    def __init__(self, url: str | None = None, *, headers: dict | None = None, command: list[str] | None = None,
                 env: dict | None = None, name: str | None = None, timeout: float = 60.0):
        if bool(url) == bool(command):
            raise ValueError("give a url or a command")
        self.url, self.headers, self.command, self.env = url, dict(headers or {}), command, env
        self.name = name or (re.sub(r"\W+", "_", url or command[0]).strip("_")[:40])
        self.timeout = timeout
        self._id = 0
        self._ready = False
        self._session: str | None = None
        self._proc: asyncio.subprocess.Process | None = None
        self._lock: asyncio.Lock | None = None
        self.server_info: dict = {}

    # transport

    def _http(self, doc: dict) -> dict | None:
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                   "MCP-Protocol-Version": PROTOCOL, "User-Agent": "vs-agent-runtime", **self.headers}
        if self._session:
            headers["Mcp-Session-Id"] = self._session
        req = urllib.request.Request(self.url, data=json.dumps(doc).encode(), method="POST", headers=headers)
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            self._session = r.headers.get("Mcp-Session-Id") or self._session
            raw = r.read().decode("utf-8", "replace")
            kind = r.headers.get("Content-Type", "")
        if "id" not in doc or not raw.strip():
            return None
        if "text/event-stream" in kind:
            for block in raw.split("\n\n"):
                data = "\n".join(l[5:].lstrip() for l in block.splitlines() if l.startswith("data:"))
                if data:
                    msg = json.loads(data)
                    if isinstance(msg, dict) and msg.get("id") == doc["id"]:
                        return msg
            raise MCPError("the server's answer did not hold a reply to the request")
        return json.loads(raw)

    async def _stdio(self, doc: dict) -> dict | None:
        if self._proc is None or self._proc.returncode is not None:
            self._proc = await asyncio.create_subprocess_exec(
                *self.command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL, env={**os.environ, **(self.env or {})})
            self._ready = False
        self._proc.stdin.write((json.dumps(doc) + "\n").encode())
        await self._proc.stdin.drain()
        if "id" not in doc:
            return None
        while True:
            line = await asyncio.wait_for(self._proc.stdout.readline(), self.timeout)
            if not line:
                raise MCPError("the server program ended")
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            if isinstance(msg, dict) and msg.get("id") == doc["id"] and ("result" in msg or "error" in msg):
                return msg
            if isinstance(msg, dict) and "method" in msg and "id" in msg:      # a request from the server: we offer nothing
                self._proc.stdin.write((json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                    "code": -32601, "message": "not supported"}}) + "\n").encode())
                await self._proc.stdin.drain()

    async def _send(self, method: str, params: dict | None = None, *, notify: bool = False) -> Any:
        doc: dict = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            doc["params"] = params
        if not notify:
            self._id += 1
            doc["id"] = self._id
        reply = await (asyncio.to_thread(self._http, doc) if self.url else self._stdio(doc))
        if notify:
            return None
        if reply is None:
            raise MCPError("no reply")
        if "error" in reply:
            err = reply["error"]
            if err.get("code") in (-32601, -32602, -32600):
                raise TerminalError(f"{self.name}: {err.get('message')}", code="mcp_error", data=err)
            raise MCPError(f"{self.name}: {err.get('message')} ({err.get('code')})")
        return reply.get("result")

    async def _request(self, method: str, params: dict | None = None) -> Any:
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            if not self._ready:
                init = await self._send("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                                                       "clientInfo": {"name": "vs-agent-runtime", "version": _version()}})
                self.server_info = (init or {}).get("serverInfo") or {}
                await self._send("notifications/initialized", {}, notify=True)
                self._ready = True
            return await self._send(method, params)

    # use

    async def tools(self) -> list[dict]:
        """The server's tools as plain data: ``[{"name", "description", "inputSchema"}]``."""
        out, cursor = [], None
        while True:
            page = await self._request("tools/list", {"cursor": cursor} if cursor else {})
            out += page.get("tools") or []
            cursor = page.get("nextCursor")
            if not cursor:
                return out

    async def call(self, tool: str, arguments: dict | None = None) -> dict:
        """Call a tool. Returns ``{"text", "structured", "is_error", "content"}``; a tool that reports an error
        (``isError``) is returned, not raised, so the caller can decide. A broken connection raises."""
        res = await self._request("tools/call", {"name": tool, "arguments": arguments or {}}) or {}
        parts = res.get("content") or []
        return {"text": "\n".join(p.get("text", "") for p in parts if p.get("type") == "text"),
                "structured": res.get("structuredContent"), "is_error": bool(res.get("isError")), "content": parts}

    async def call_step(self, ctx, tool: str, arguments: dict | None = None, *, at_most_once: bool = False,
                        retry=None) -> dict:
        """Call a tool as a durable step of its own (named ``mcp:<server>:<tool>``). With ``at_most_once``
        the call is never made twice: use it for tools that act."""
        return await ctx.step(f"mcp:{self.name}:{tool}", self.call, tool, arguments or {}, at_most_once=at_most_once,
                              retry=retry)

    def as_tools(self, specs: list[dict], *, at_most_once: bool | list[str] = False, needs_approval: bool | list[str] = False,
                 only: list[str] | None = None) -> list:
        """The server's tools as agent tools for ``run_agent``. ``at_most_once`` and ``needs_approval`` are
        True for all, or a list of the tool names they apply to."""
        from .agents import Tool

        def flag(value, name: str) -> bool:
            return value if isinstance(value, bool) else name in value

        tools = []
        for spec in specs:
            if only is not None and spec["name"] not in only:
                continue

            async def fn(_tool=spec["name"], **arguments):
                got = await self.call(_tool, arguments)
                if got["is_error"]:
                    return {"error": got["text"] or "the tool reported an error"}
                return got["structured"] if got["structured"] is not None else got["text"]

            tools.append(Tool(name=spec["name"], fn=fn, description=spec.get("description") or "",
                              parameters=spec.get("inputSchema"), at_most_once=flag(at_most_once, spec["name"]),
                              needs_approval=flag(needs_approval, spec["name"])))
        return tools

    async def close(self) -> None:
        if self._proc is not None and self._proc.returncode is None:
            self._proc.stdin.close()
            try:
                await asyncio.wait_for(self._proc.wait(), 3)
            except asyncio.TimeoutError:
                self._proc.kill()
        self._ready = False
