"""Thin stdio JSON-RPC 2.0 MCP proxy forwarding all tool calls to the single local HTTP daemon.

CRITICAL: Does NOT load ONNX/fastembed or open SQLite in this process!
Each Claude Code session spawns one `python -m memservice.mcp_serve`, so keeping models + DB
exclusively inside the single persistent daemon prevents N copies of the embedding model in RAM.
"""

from __future__ import annotations

import json
import sys
from typing import Any

from memservice.daemon_client import daemon_request, ensure_daemon_running
from memservice.runtime_config import load_or_init_config

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "memory-service-proxy", "version": "0.5.0"}


class ThinMCPProxy:
    """Stateless stdio JSON-RPC proxy delegating tools/list & tools/call over HTTP to daemon."""

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._config = config or load_or_init_config()

    def handle_request(self, req: dict[str, Any]) -> dict[str, Any] | None:
        method = req.get("method")
        req_id = req.get("id")
        params = req.get("params") or {}

        if method == "notifications/initialized":
            return None

        if method == "initialize":
            # Trigger non-fatal daemon check/start on session init so first tool call is instant
            try:
                ensure_daemon_running(self._config)
            except Exception:
                pass
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": SERVER_INFO,
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            try:
                status, data = daemon_request("GET", "/mcp/tools", config=self._config, timeout=15.0)
                if status != 200:
                    raise RuntimeError(f"daemon /mcp/tools returned HTTP {status}: {data}")
                return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": data.get("tools", [])}}
            except Exception as exc:
                return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": str(exc)}}

        if method == "tools/call":
            tool_name = str(params.get("name") or "")
            tool_args = params.get("arguments") or {}
            if not isinstance(tool_args, dict):
                tool_args = {}
            try:
                status, out = daemon_request(
                    "POST",
                    "/mcp/call",
                    config=self._config,
                    body={"name": tool_name, "arguments": tool_args},
                    timeout=30.0,
                )
                if status != 200:
                    out = {"kind": "error", "code": f"http_{status}", "message": str(out), "retryable": True}
            except Exception as exc:
                out = {"kind": "error", "code": "daemon_unreachable", "message": str(exc), "retryable": True}

            is_err = out.get("kind") == "error"
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False)}],
                    "isError": is_err,
                },
            }

        if req_id is None:
            return None
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }


def main() -> int:
    proxy = ThinMCPProxy()
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError as exc:
            resp: dict[str, Any] | None = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": f"Parse error: {exc}"},
            }
        else:
            resp = proxy.handle_request(msg)
        if resp is not None:
            sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
            sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
