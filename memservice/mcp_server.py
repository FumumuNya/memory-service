"""Stdio JSON-RPC 2.0 MCP Server exposing M1 MemoryTools + M3 Proactive Probe (E2 live runtime).

Usage:
  python -m memservice.mcp_server --env test
  python -m memservice.mcp_server --env prod
  python -m memservice.mcp_server --db F:/Projects/memory-service/data/test/e2_pilot.db
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from typing import Any

from memservice.db_config import resolve_db_path
from memservice.probe import SQLiteProber, build_injection_payload, record_probe_response
from memservice.schema import init_db
from memservice.tools import MemoryTools

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "memory-service", "version": "0.4.0"}

TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "name": "memory_recall",
        "description": "4-channel memory recall (tag + sqlite-vec ANN + meta + graph) with dual token budgets.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Natural-language query"},
                "scope": {"type": "object", "description": "Optional Scope filters (workspace, session_id, harness, role, kind)"},
                "budget": {"type": "object", "description": "Optional Budget (core_tokens, sat_tokens, max_items)"},
            },
            "required": ["query"],
        },
    },
    {
        "name": "memory_current",
        "description": "Deterministic current value resolution for (subject, predicate, slot). Never collapses branches (F4/F11).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "subject": {"type": "string"},
                "predicate": {"type": "string"},
                "slot": {"type": "string"},
                "condition": {"type": "string", "description": "Optional explicit condition branch"},
            },
            "required": ["subject", "predicate", "slot"],
        },
    },
    {
        "name": "memory_drill",
        "description": "Verbatim raw event retrieval from visible_event by anchor_id or ev_ids.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "anchor_id": {"type": "string"},
                "ev_ids": {"type": "array", "items": {"type": "string"}},
                "budget": {"type": "integer"},
            },
        },
    },
    {
        "name": "memory_open_loops",
        "description": "List unresolved open loops with staleness flags.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "scope": {"type": "object"},
                "stale_days": {"type": "integer", "default": 14},
            },
        },
    },
    {
        "name": "memory_note",
        "description": "Append an explicit user note as kind='note' via M0 ingest (async embed queued).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string"},
                "anchor_id": {"type": "string"},
                "session_id": {"type": "string"},
                "workspace": {"type": "string"},
            },
            "required": ["text"],
        },
    },
    {
        "name": "memory_probe",
        "description": "M3 low-cost turn-start proactive recall (tag + open_loop + <=800 gist dot product, NO ANN, F6/F8/F14 safe).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "turn_ctx": {"type": "string", "description": "Latest user turn text"},
                "session_id": {"type": "string"},
                "turn": {"type": "integer"},
            },
            "required": ["turn_ctx"],
        },
    },
    {
        "name": "memory_probe_response",
        "description": "Record whether the user engaged with a proactive suggestion (E2 metrics + 2-miss cooling).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "mention_id": {"type": "string"},
                "responded": {"type": "boolean"},
            },
            "required": ["mention_id", "responded"],
        },
    },
]


class MemoryMCPServer:
    """JSON-RPC 2.0 dispatcher for Memory Service MCP tools."""

    def __init__(self, conn: sqlite3.Connection, *, embedder: Any = None) -> None:
        self._conn = conn
        self._tools = MemoryTools(conn)
        self._prober = SQLiteProber(conn, embedder=embedder)

    def dispatch_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if name == "memory_recall":
            return self._tools.memory_recall(
                args.get("query", ""),
                scope=args.get("scope"),
                budget=args.get("budget"),
            )
        if name == "memory_current":
            return self._tools.memory_current(
                args.get("subject", ""),
                args.get("predicate", ""),
                args.get("slot", ""),
                condition=args.get("condition"),
            )
        if name == "memory_drill":
            return self._tools.memory_drill(
                anchor_id=args.get("anchor_id"),
                ev_ids=args.get("ev_ids"),
                budget=args.get("budget"),
            )
        if name == "memory_open_loops":
            return self._tools.memory_open_loops(
                scope=args.get("scope"),
                stale_days=int(args.get("stale_days", 14)),
            )
        if name == "memory_note":
            return self._tools.memory_note(
                args.get("text", ""),
                anchor_id=args.get("anchor_id"),
                session_id=args.get("session_id") or "cc:note",
                workspace=args.get("workspace"),
            )
        if name == "memory_probe":
            sug = self._prober.probe(
                str(args.get("turn_ctx") or ""),
                session_id=args.get("session_id"),
                turn=args.get("turn"),
            )
            if sug is None:
                return {
                    "kind": "none",
                    "probe_mode": self._prober.last_probe_mode,
                    "elapsed_ms": round(self._prober.last_elapsed_ms, 2),
                }
            return {
                "kind": "suggestion",
                "mention_id": sug.mention_id,
                "payload": build_injection_payload(sug),
                "elapsed_ms": round(self._prober.last_elapsed_ms, 2),
            }
        if name == "memory_probe_response":
            try:
                res = record_probe_response(
                    self._conn,
                    str(args.get("mention_id") or ""),
                    bool(args.get("responded")),
                )
                return {"kind": "recorded", **res}
            except Exception as exc:
                return {"kind": "error", "code": "probe_response_failed", "message": str(exc), "retryable": False}
        return {"kind": "error", "code": "unknown_tool", "message": f"unknown tool: {name}", "retryable": False}

    def handle_request(self, req: dict[str, Any]) -> dict[str, Any] | None:
        method = req.get("method")
        req_id = req.get("id")
        params = req.get("params") or {}

        # Notifications have no id -> no response
        if method == "notifications/initialized":
            return None

        if method == "initialize":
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
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOL_SCHEMAS}}
        if method == "tools/call":
            tool_name = str(params.get("name") or "")
            tool_args = params.get("arguments") or {}
            if not isinstance(tool_args, dict):
                tool_args = {}
            out = self.dispatch_tool(tool_name, tool_args)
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


def serve_stdio(conn: sqlite3.Connection, *, embedder: Any = None, warmup: bool = True) -> None:
    server = MemoryMCPServer(conn, embedder=embedder)
    if warmup:
        server._prober.warmup()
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
            resp = server.handle_request(msg)
        if resp is not None:
            sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
            sys.stdout.flush()


def main() -> int:
    parser = argparse.ArgumentParser(description="Memory Service stdio MCP server (M1 + M3/E2)")
    parser.add_argument("--env", choices=["prod", "test"], default="test", help="Target DB env (default: test)")
    parser.add_argument("--db", default=None, help="Explicit SQLite DB path (overrides --env)")
    args = parser.parse_args()

    db_path = args.db if args.db is not None else str(resolve_db_path(args.env))
    conn = init_db(db_path)
    try:
        serve_stdio(conn)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
