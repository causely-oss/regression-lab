# SPDX-License-Identifier: Apache-2.0
"""Minimal MCP client (stdio or streamable HTTP) for operator-side calls.

Used by run_eval.py for the read-only Causely snapshot at the start of each
run and by the deploy/leak checks. Speaks just enough JSON-RPC: initialize,
tools/list, tools/call.
"""
from __future__ import annotations

import json
import os
import subprocess
import threading
import urllib.request
from typing import Any

PROTOCOL = "2025-06-18"


class StdioMCP:
    def __init__(self, command: str, args: list[str], env: dict | None = None, timeout: float = 120):
        self.timeout = timeout
        self.proc = subprocess.Popen(
            [command, *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, env={**os.environ, **(env or {})},
        )
        self._id = 0
        self._initialize()

    def _send(self, msg: dict) -> None:
        self.proc.stdin.write(json.dumps(msg) + "\n")
        self.proc.stdin.flush()

    def _request(self, method: str, params: dict | None = None) -> dict:
        self._id += 1
        rid = self._id
        self._send({"jsonrpc": "2.0", "id": rid, "method": method, "params": params or {}})
        result: dict = {}

        def read() -> None:
            for line in self.proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if msg.get("id") == rid:
                    result.update(msg)
                    return

        t = threading.Thread(target=read, daemon=True)
        t.start()
        t.join(self.timeout)
        if not result:
            raise TimeoutError(f"MCP {method} timed out")
        if "error" in result:
            raise RuntimeError(f"MCP {method}: {result['error']}")
        return result["result"]

    def _initialize(self) -> None:
        self._request("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                                     "clientInfo": {"name": "eval-harness", "version": "1"}})
        self._send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def list_tools(self) -> list[dict]:
        return self._request("tools/list").get("tools", [])

    def call(self, name: str, arguments: dict | None = None) -> Any:
        return self._request("tools/call", {"name": name, "arguments": arguments or {}})

    def close(self) -> None:
        try:
            self.proc.terminate()
            self.proc.wait(5)
        except Exception:
            self.proc.kill()


class HttpMCP:
    def __init__(self, url: str, headers: dict | None = None, timeout: float = 120):
        self.url, self.timeout = url, timeout
        self.headers = {"Content-Type": "application/json",
                        "Accept": "application/json, text/event-stream", **(headers or {})}
        self._id = 0
        self._request("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                                     "clientInfo": {"name": "eval-harness", "version": "1"}})
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def _post(self, msg: dict) -> tuple[dict, str]:
        req = urllib.request.Request(self.url, data=json.dumps(msg).encode(), headers=self.headers, method="POST")
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            sid = r.headers.get("Mcp-Session-Id")
            if sid:
                self.headers["Mcp-Session-Id"] = sid
            return dict(r.headers), r.read().decode()

    def _request(self, method: str, params: dict | None = None) -> dict:
        self._id += 1
        _, body = self._post({"jsonrpc": "2.0", "id": self._id, "method": method, "params": params or {}})
        msg = None
        if body.lstrip().startswith("{"):
            msg = json.loads(body)
        else:  # SSE
            for line in body.splitlines():
                if line.startswith("data:"):
                    cand = json.loads(line[5:].strip())
                    if cand.get("id") == self._id:
                        msg = cand
        if msg is None:
            raise RuntimeError(f"MCP {method}: no response")
        if "error" in msg:
            raise RuntimeError(f"MCP {method}: {msg['error']}")
        return msg["result"]

    def list_tools(self) -> list[dict]:
        return self._request("tools/list").get("tools", [])

    def call(self, name: str, arguments: dict | None = None) -> Any:
        return self._request("tools/call", {"name": name, "arguments": arguments or {}})

    def close(self) -> None:
        pass


def from_config(server: dict) -> StdioMCP | HttpMCP:
    """Build a client from one entry of an mcpServers config."""
    if server.get("type") in ("http", "streamable-http") or "url" in server:
        return HttpMCP(server["url"], server.get("headers"))
    return StdioMCP(server["command"], server.get("args", []), server.get("env"))


def text_of(result: Any) -> str:
    """Concatenate the text blocks of a tools/call result."""
    if isinstance(result, dict):
        parts = [c.get("text", "") for c in result.get("content", []) if isinstance(c, dict)]
        if parts:
            return "\n".join(parts)
    return json.dumps(result)
