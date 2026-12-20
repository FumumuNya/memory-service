"""Verification tests for Steps A (Plugin & Thin MCP Proxy), B (Daemon Auto-Start & Auth),
C (Quota Tiering & Deferred State), and D (VACUUM INTO Backup & 14-Copy Retention).
"""

from __future__ import annotations

import ast
import concurrent.futures
import http.client
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from memservice.daemon import create_server
from memservice.daemon_client import daemon_request, ensure_daemon_running, probe_health
from memservice.extractor import extract_events_batched
from memservice.ingest import SQLiteIngestor
from memservice.jobs import resume_deferred_jobs
from memservice.mcp_serve import ThinMCPProxy
from memservice.quota import evaluate_quota_tier, is_quota_error
from memservice.retrieval import HashNgramEmbedder
from memservice.runtime_config import load_or_init_config
from memservice.schema import init_db
from scripts.backup_db import run_backup


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class TestPluginDaemonQuotaBackup(unittest.TestCase):
    def test_a_plugin_package_structure_hooks_and_thin_mcp_proxy(self) -> None:
        plugin_root = REPO_ROOT / "memory-service-plugin"
        required_files = [
            ".claude-plugin/plugin.json",
            ".claude-plugin/marketplace.json",
            "hooks/hooks.json",
            ".mcp.json",
            "scripts/cc_hook_bridge.py",
            "commands/memory-setup.md",
            "commands/memory-status.md",
            "README.md",
        ]
        for rel in required_files:
            self.assertTrue((plugin_root / rel).is_file(), f"missing plugin file: {rel}")

        # Verify hooks.json has all 10 hooks, uses ${CLAUDE_PLUGIN_ROOT}, and NO absolute paths
        hooks_raw = (plugin_root / "hooks" / "hooks.json").read_text(encoding="utf-8")
        for bad_abs in ("C:\\", "F:\\", "c:\\", "f:\\", "/Users/", "/home/"):
            self.assertNotIn(bad_abs, hooks_raw, f"hooks.json must not contain absolute path {bad_abs!r}")
        self.assertIn("${CLAUDE_PLUGIN_ROOT}", hooks_raw)

        hooks_cfg = json.loads(hooks_raw)["hooks"]
        expected_hooks = {
            "SessionStart",
            "PreCompact",
            "UserPromptSubmit",
            "MessageDisplay",
            "PreToolUse",
            "PostToolUse",
            "PostToolUseFailure",
            "SubagentStart",
            "SubagentStop",
            "Stop",
        }
        self.assertEqual(set(hooks_cfg.keys()), expected_hooks)
        for cmd_hook in ("SessionStart", "PreCompact"):
            self.assertEqual(hooks_cfg[cmd_hook][0]["hooks"][0]["type"], "command")
        for http_hook in expected_hooks - {"SessionStart", "PreCompact"}:
            entry = hooks_cfg[http_hook][0]["hooks"][0]
            self.assertEqual(entry["type"], "http")
            self.assertIn("Authorization", entry.get("headers", {}))

        # Verify .mcp.json launches thin proxy `python -m memservice.mcp_serve`
        mcp_cfg = json.loads((plugin_root / ".mcp.json").read_text(encoding="utf-8"))
        srv = mcp_cfg["mcpServers"]["memory-service"]
        self.assertEqual(srv["args"], ["-m", "memservice.mcp_serve"])

        # Verify memservice/mcp_serve.py does NOT import ONNX / fastembed / numpy / sqlite3
        proxy_src = (REPO_ROOT / "memservice" / "mcp_serve.py").read_text(encoding="utf-8")
        tree = ast.parse(proxy_src)
        forbidden_heavy = {"fastembed", "onnxruntime", "numpy", "sqlite3", "sqlite_vec", "memservice.embeddings"}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    self.assertNotIn(a.name, forbidden_heavy)
            elif isinstance(node, ast.ImportFrom) and node.module:
                self.assertNotIn(node.module, forbidden_heavy)

        # Functional test of ThinMCPProxy + Bearer token auth against local daemon
        emb = HashNgramEmbedder()
        token = "test-random-token-abcdef1234567890"
        server = create_server(":memory:", host="127.0.0.1", port=0, auth_token=token, embedder=emb)
        host, port = server.server_address
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            # Unauthorized request must be rejected with HTTP 401
            hc = http.client.HTTPConnection(host, port, timeout=5.0)
            try:
                hc.request("GET", "/mcp/tools")
                resp = hc.getresponse()
                resp.read()
                self.assertEqual(resp.status, 401)
            finally:
                hc.close()

            # Authenticated ThinMCPProxy succeeds end-to-end
            proxy = ThinMCPProxy({"host": host, "port": port, "token": token, "lock_path": "", "log_path": ""})
            list_r = proxy.handle_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            assert list_r is not None
            names = {t["name"] for t in list_r["result"]["tools"]}
            self.assertIn("memory_recall", names)
            self.assertIn("memory_probe", names)

            call_r = proxy.handle_request({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": "memory_note", "arguments": {"text": "薄代理写入测试笔记"}},
            })
            assert call_r is not None
            payload = json.loads(call_r["result"]["content"][0]["text"])
            self.assertEqual(payload["kind"], "written")
        finally:
            server.shutdown()
            server.server_close()
            server.db_conn.close()
            th.join(timeout=5.0)

    def test_b_daemon_autostart_file_lock_and_random_token(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            port = _pick_free_port()
            cfg = load_or_init_config(home_dir=td, port=port)
            self.assertGreaterEqual(len(cfg["token"]), 32)
            self.assertEqual(cfg["port"], port)
            self.assertTrue(Path(cfg["config_path"]).is_file())

            # 3 concurrent callers race ensure_daemon_running -> file lock ensures single daemon
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                futs = [
                    pool.submit(ensure_daemon_running, cfg, no_warmup=True, startup_timeout=15.0)
                    for _ in range(3)
                ]
                results = [f.result() for f in futs]

            self.assertTrue(all(ok for ok, _reason, _c in results), f"autostart failed: {results}")
            reasons = [r for _ok, r, _c in results]
            self.assertEqual(reasons.count("started"), 1, f"expected exactly 1 spawner, got {reasons}")
            self.assertIsNotNone(probe_health("127.0.0.1", port, timeout=2.0))

            # Authenticated /status works
            code, st = daemon_request("GET", "/status", config=cfg, auto_start=False, timeout=5.0)
            self.assertEqual(code, 200)
            self.assertEqual(st["status"], "ok")

            # Cleanly terminate the spawned test daemon (find process listening on our ephemeral port on Windows)
            if os.name == "nt":
                ps = (
                    f"Get-NetTCPConnection -LocalPort {port} -State Listen -ErrorAction SilentlyContinue "
                    "| Select-Object -ExpandProperty OwningProcess -Unique"
                )
                out = subprocess.check_output(["powershell", "-NoProfile", "-Command", ps], text=True).strip()
                for line in out.splitlines():
                    if line.strip().isdigit():
                        subprocess.run(["taskkill", "/PID", line.strip(), "/F"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def test_c_quota_tiering_e2_claim_protection_and_deferred_state(self) -> None:
        # 1) Pure tier ladder check
        d_full = evaluate_quota_tier(50_000, 100_000, e2_protect_claim=True)
        self.assertEqual(d_full.tier, "tier_full")
        self.assertTrue(d_full.run_route and d_full.run_claim and d_full.run_satellite)

        d_nosat = evaluate_quota_tier(85_000, 100_000, e2_protect_claim=True)
        self.assertEqual(d_nosat.tier, "tier_no_satellite")
        self.assertTrue(d_nosat.run_route and d_nosat.run_claim)
        self.assertFalse(d_nosat.run_satellite)
        self.assertEqual(d_nosat.skipped_stages, ("satellite_summary",))

        # 95-100% WITH E2 claim protection -> claim MUST NOT downgrade!
        d_e2 = evaluate_quota_tier(97_000, 100_000, e2_protect_claim=True)
        self.assertEqual(d_e2.tier, "tier_route_only")
        self.assertTrue(d_e2.run_claim and d_e2.e2_claim_protected)
        self.assertFalse(d_e2.run_satellite)

        # 95-100% WITHOUT E2 protection -> route only
        d_non_e2 = evaluate_quota_tier(97_000, 100_000, e2_protect_claim=False)
        self.assertFalse(d_non_e2.run_claim)
        self.assertIn("claim", d_non_e2.skipped_stages)

        # 100% exhausted -> deferred
        d_ex = evaluate_quota_tier(100_000, 100_000, e2_protect_claim=True)
        self.assertEqual(d_ex.tier, "tier_exhausted")
        self.assertFalse(d_ex.run_route)

        self.assertTrue(is_quota_error(RuntimeError("HTTP Error 429: Too Many Requests")))

        # 2) End-to-end extractor reactive 429 -> status='deferred' & attempts=0 (NOT dead-lettered!)
        db = init_db(":memory:")
        try:
            ing = SQLiteIngestor(db)
            now = datetime(2026, 12, 20, 22, 0, 0, tzinfo=timezone.utc)
            ev1 = ing.on_hook({
                "harness": "cc", "session_id": "cc:q1", "turn": 1, "ts": now.isoformat(),
                "role": "user", "kind": "prompt", "raw": "测试 429 限流延迟入队",
            })

            def quota_429_llm(_s: str, _u: str):
                raise RuntimeError("429 resource_exhausted: daily quota exceeded")

            st = extract_events_batched(db, ["cc:q1"], quota_429_llm, daily_token_budget=100_000, now=now)
            self.assertEqual(st["deferred_batches"], 1)
            self.assertEqual(st["deferred_events"], 1)
            self.assertEqual(st["quota_history"][0]["tier"], "tier_exhausted")

            jrow = db.execute(
                "SELECT status, attempts FROM extraction_job WHERE event_id = ? AND stage = 'route'", (ev1,)
            ).fetchone()
            self.assertEqual(jrow["status"], "deferred")
            self.assertEqual(int(jrow["attempts"]), 0, "quota deferral MUST NOT increment attempts")

            # Resume deferred jobs -> returns to pending cleanly
            resumed = resume_deferred_jobs(db, "route", force=True, now=now + timedelta(hours=2))
            self.assertEqual(resumed, 1)
            self.assertEqual(
                db.execute("SELECT status FROM extraction_job WHERE event_id = ? AND stage = 'route'", (ev1,)).fetchone()[0],
                "pending",
            )
        finally:
            db.close()

    def test_d_vacuum_into_wal_backup_and_14_copy_retention(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_path = td_path / "memory.db"
            backup_dir = td_path / "backup"

            # Keep a live WAL connection open with freshly written rows (raw cp would miss -wal!)
            live_conn = init_db(db_path)
            try:
                ing = SQLiteIngestor(live_conn)
                now = datetime(2026, 12, 20, 22, 0, 0, tzinfo=timezone.utc)
                for i in range(5):
                    ing.on_hook({
                        "harness": "cc", "session_id": "cc:bk", "turn": i + 1, "ts": now.isoformat(),
                        "role": "user", "kind": "prompt", "raw": f"WAL 备份一致性校验事件 #{i}",
                    })

                # Seed 17 older daily backups -> keep=14 must prune 4 oldest after creating today's
                backup_dir.mkdir(parents=True, exist_ok=True)
                for d_off in range(1, 18):
                    day = (now - timedelta(days=d_off)).strftime("%Y%m%d")
                    (backup_dir / f"memory-{day}.db").write_bytes(b"placeholder")

                res = run_backup(db_path, backup_dir, keep=14, now=now)
                self.assertEqual(res["kept_count"], 14)
                self.assertEqual(len(res["pruned"]), 4)

                # Verify backed-up DB contains ALL 5 WAL rows cleanly!
                bconn = sqlite3.connect(res["backup_path"])
                try:
                    self.assertEqual(bconn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
                    self.assertEqual(bconn.execute("SELECT COUNT(*) FROM event_log").fetchone()[0], 5)
                finally:
                    bconn.close()
            finally:
                live_conn.close()


if __name__ == "__main__":
    unittest.main()
