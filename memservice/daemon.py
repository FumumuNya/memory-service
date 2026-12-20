"""Persistent HTTP daemon for M0 hook ingestion, thin MCP HTTP proxy, warmup, token auth, and daily backup.

Aligned with:
  - 20-M0-INGEST.md §2 & §5 (synchronous zero-LLM /ingest)
  - F1: NO LLM/HTTP client modules reachable from daemon.py or ingest.py
"""

from __future__ import annotations

import argparse
import hmac
import json
import os
import socket
import threading
import time
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from memservice.ingest import SQLiteIngestor
from memservice.mcp_server import MemoryMCPServer, TOOL_SCHEMAS
from memservice.runtime_config import load_or_init_config
from memservice.schema import init_db

MAX_BODY_BYTES = 10 * 1024 * 1024  # 10 MiB safety cap


class _IngestHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    request_queue_size = 128
    daemon_threads = True


def _run_daily_backup_loop(
    db_path: Path,
    backup_dir: Path,
    stop_evt: threading.Event,
    *,
    keep: int = 14,
    check_interval_sec: float = 3600.0,
) -> None:
    """Background daily VACUUM INTO backup loop (runs once per UTC calendar day)."""
    import sqlite3
    import re

    name_re = re.compile(r"^memory-(\d{8})\.db$")
    last_day: str | None = None

    while not stop_evt.is_set():
        today = datetime.now(timezone.utc).strftime("%Y%m%d")
        target = backup_dir / f"memory-{today}.db"
        if last_day != today and not target.exists() and db_path.exists():
            try:
                backup_dir.mkdir(parents=True, exist_ok=True)
                tmp = backup_dir / f"memory-{today}.db.tmp"
                if tmp.exists():
                    tmp.unlink()
                escaped = tmp.resolve().as_posix().replace("'", "''")
                bconn = sqlite3.connect(str(db_path), timeout=30.0)
                try:
                    bconn.execute("PRAGMA busy_timeout = 10000")
                    bconn.execute(f"VACUUM INTO '{escaped}'")
                finally:
                    bconn.close()
                tmp.replace(target)
                # Retention: keep latest `keep` daily backups
                backups = sorted(
                    (p for p in backup_dir.iterdir() if p.is_file() and name_re.match(p.name)),
                    key=lambda p: p.name,
                    reverse=True,
                )
                for stale in backups[max(1, keep) :]:
                    stale.unlink(missing_ok=True)
                last_day = today
            except Exception:
                pass
        else:
            last_day = today
        stop_evt.wait(check_interval_sec)


def create_server(
    db_path: str | Path = ":memory:",
    host: str = "127.0.0.1",
    port: int = 7717,
    *,
    auth_token: str | None = None,
    embedder: Any = None,
    backup_dir: str | Path | None = None,
) -> ThreadingHTTPServer:
    conn = init_db(db_path)
    ingestor = SQLiteIngestor(conn)
    mcp_server = MemoryMCPServer(conn, embedder=embedder)
    mcp_lock = threading.Lock()
    db_path_str = str(db_path)

    def _is_authorized(headers: Any) -> bool:
        if not auth_token:
            return True
        auth_hdr = headers.get("Authorization", "")
        if auth_hdr.startswith("Bearer "):
            candidate = auth_hdr[7:].strip()
            if hmac.compare_digest(candidate, auth_token):
                return True
        alt = headers.get("X-Memory-Token", "").strip()
        if alt and hmac.compare_digest(alt, auth_token):
            return True
        return False

    def _collect_status() -> dict[str, Any]:
        with mcp_lock:
            ev_total = conn.execute("SELECT COUNT(*) FROM event_log WHERE kind != 'audit'").fetchone()[0]
            vis_total = conn.execute("SELECT COUNT(*) FROM visible_event WHERE kind != 'audit'").fetchone()[0]
            ev_vecs = conn.execute("SELECT COUNT(*) FROM embedding_vec WHERE target_kind='event'").fetchone()[0]
            active_nodes = conn.execute("SELECT COUNT(*) FROM core_node WHERE state='active'").fetchone()[0]
            sunk_nodes = conn.execute("SELECT COUNT(*) FROM core_node WHERE state='sunk'").fetchone()[0]
            claims = conn.execute("SELECT COUNT(*) FROM claim").fetchone()[0]
            live_claims = conn.execute(
                "SELECT COUNT(*) FROM claim WHERE valid_to IS NULL AND invalidated_by IS NULL"
            ).fetchone()[0]
            conflict_shadow = conn.execute("SELECT COUNT(*) FROM conflict_shadow").fetchone()[0]
            loops_by_state = dict(
                conn.execute("SELECT state, COUNT(*) FROM open_loop GROUP BY state").fetchall()
            )
            jobs_by_status = dict(
                conn.execute("SELECT status, COUNT(*) FROM extraction_job GROUP BY status").fetchall()
            )
            recent_probes = [
                {
                    "mention_id": r["mention_id"],
                    "probe_mode": r["probe_mode"],
                    "rendered": r["rendered"],
                    "responded": r["responded"],
                    "created_ts": r["created_ts"],
                }
                for r in conn.execute(
                    "SELECT mention_id, probe_mode, rendered, responded, created_ts "
                    "FROM probe_mention ORDER BY created_ts DESC LIMIT 5"
                ).fetchall()
            ]
        return {
            "status": "ok",
            "db_path": db_path_str,
            "events": ev_total,
            "visible_events": vis_total,
            "event_vectors": ev_vecs,
            "active_nodes": active_nodes,
            "sunk_nodes": sunk_nodes,
            "claims": claims,
            "live_claims": live_claims,
            "conflict_shadow": conflict_shadow,
            "open_loops_by_state": loops_by_state,
            "jobs_by_status": jobs_by_status,
            "recent_probes": recent_probes,
        }

    class IngestHandler(BaseHTTPRequestHandler):
        def setup(self) -> None:
            super().setup()
            try:
                self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status: int, body: dict[str, Any], *, close: bool = False) -> None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            if close:
                self.send_header("Connection", "close")
                self.close_connection = True
            self.end_headers()
            self.wfile.write(data)
            self.wfile.flush()

        def _read_json_body(self) -> dict[str, Any] | None:
            raw_len = self.headers.get("Content-Length", "0")
            length = int(raw_len)
            if length < 0 or length > MAX_BODY_BYTES:
                self._send_json(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    {"error": "invalid_content_length"},
                    close=True,
                )
                return None
            raw_body = self.rfile.read(length)
            payload = json.loads(raw_body.decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("JSON body must be an object")
            return payload

        def do_GET(self) -> None:
            if self.path == "/health":
                self._send_json(HTTPStatus.OK, {"status": "ok"})
                return
            if not _is_authorized(self.headers):
                self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
                return
            if self.path == "/mcp/tools":
                self._send_json(HTTPStatus.OK, {"tools": TOOL_SCHEMAS})
                return
            if self.path == "/status":
                try:
                    self._send_json(HTTPStatus.OK, _collect_status())
                except Exception as exc:  # pragma: no cover
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

        def do_POST(self) -> None:
            if self.path not in ("/ingest", "/mcp/call"):
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            if not _is_authorized(self.headers):
                self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
                return
            try:
                payload = self._read_json_body()
                if payload is None:
                    return
                if self.path == "/ingest":
                    event_id = ingestor.on_hook(payload)
                    self._send_json(HTTPStatus.OK, {"event_id": event_id})
                    return
                # /mcp/call -> dispatch through single in-process MemoryMCPServer
                tool_name = str(payload.get("name") or "")
                tool_args = payload.get("arguments") or {}
                if not isinstance(tool_args, dict):
                    raise ValueError("arguments must be a dict")
                with mcp_lock:
                    result = mcp_server.dispatch_tool(tool_name, tool_args)
                self._send_json(HTTPStatus.OK, result)
            except (ValueError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except Exception as exc:  # pragma: no cover
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    server = _IngestHTTPServer((host, port), IngestHandler)
    server.db_conn = conn  # type: ignore[attr-defined]
    server.ingestor = ingestor  # type: ignore[attr-defined]
    server.mcp_server = mcp_server  # type: ignore[attr-defined]
    server.backup_stop_evt = threading.Event()  # type: ignore[attr-defined]

    if backup_dir is not None and db_path_str != ":memory:":
        b_th = threading.Thread(
            target=_run_daily_backup_loop,
            args=(Path(db_path_str), Path(backup_dir), server.backup_stop_evt),  # type: ignore[attr-defined]
            daemon=True,
        )
        b_th.start()
        server.backup_thread = b_th  # type: ignore[attr-defined]

    return server


def main() -> None:
    from memservice.db_config import resolve_db_path
    from memservice.embeddings import warmup_embedder

    parser = argparse.ArgumentParser(description="Memory Service persistent local HTTP daemon")
    parser.add_argument("--env", choices=["prod", "test"], default=None, help="Target repo DB env (prod/test)")
    parser.add_argument("--db", default=None, help="Explicit SQLite database path (overrides --env / config)")
    parser.add_argument("--config", default=None, help="Path to runtime config.json (default: ~/.memory-service/config.json)")
    parser.add_argument("--host", default=None, help="Bind host (default from config: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=None, help="Bind port (default from config: 7717)")
    parser.add_argument("--token", default=None, help="Explicit auth token (default from config.json)")
    parser.add_argument("--no-auth", action="store_true", help="Disable token auth (local debug only)")
    parser.add_argument("--backup-dir", default=None, help="Daily VACUUM INTO backup directory")
    parser.add_argument("--no-warmup", action="store_true", help="Skip startup embedder warmup")
    args = parser.parse_args()

    if args.config:
        os.environ["MEMSERVICE_CONFIG"] = args.config
    cfg = load_or_init_config(host=args.host, port=args.port, db_path=args.db)

    if args.db is not None:
        db_path = args.db
    elif args.env is not None:
        db_path = str(resolve_db_path(args.env))
    else:
        db_path = str(cfg["db_path"])

    host = str(cfg["host"])
    port = int(cfg["port"])
    auth_token = None if args.no_auth else (args.token or str(cfg["token"]))
    backup_dir = args.backup_dir or str(cfg["backup_dir"])

    if not args.no_warmup:
        warm_ms = warmup_embedder()
        print(f"Embedder warmed up in {warm_ms:.1f}ms.", flush=True)

    server = create_server(
        db_path=db_path,
        host=host,
        port=port,
        auth_token=auth_token,
        backup_dir=backup_dir,
    )
    if not args.no_warmup:
        server.mcp_server._prober.warmup()  # type: ignore[attr-defined]

    print(
        f"Memory Service daemon listening on http://{host}:{port} "
        f"(db={db_path}, auth={'on' if auth_token else 'off'}, backup={backup_dir})",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.backup_stop_evt.set()  # type: ignore[attr-defined]
        server.server_close()
        server.db_conn.close()  # type: ignore[attr-defined]


if __name__ == "__main__":
    main()
