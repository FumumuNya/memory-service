"""M0 Ingest acceptance tests (20-M0-INGEST.md §7)."""

from __future__ import annotations

import json
import sys
import threading
import unittest
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.daemon import create_server
from memservice.ingest import SQLiteIngestor
from memservice.schema import init_db
from scripts.reconcile_hooks import reconcile


class TestM0Ingest(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ingestor = SQLiteIngestor(self.db)

    def tearDown(self) -> None:
        self.db.close()

    def _now_iso(self) -> str:
        return datetime.now(timezone.utc).isoformat()

    def test_duplicate_payload_idempotent_and_logged(self) -> None:
        """20 §7 ①: Same payload delivered twice -> 1 event_log row, 2nd hook_delivery is duplicate."""
        payload = {
            "hook_name": "UserPromptSubmit",
            "harness": "cc",
            "session_id": "cc:sess-1",
            "turn": 1,
            "ts": self._now_iso(),
            "raw": "帮我看看导出时区的问题",
            "workspace": "/repo/app",
            "meta": {"agent_type": "main"},
        }
        ev1 = self.ingestor.on_hook({**payload, "delivery_id": "d-1"})
        ev2 = self.ingestor.on_hook({**payload, "delivery_id": "d-2"})
        self.assertEqual(ev1, ev2)

        ev_count = self.db.execute("SELECT count(*) FROM event_log").fetchone()[0]
        self.assertEqual(ev_count, 1)

        statuses = [
            row["status"]
            for row in self.db.execute(
                "SELECT status FROM hook_delivery ORDER BY delivery_id"
            ).fetchall()
        ]
        self.assertEqual(statuses, ["ok", "duplicate"])

    def test_reused_delivery_id_does_not_overwrite_prior_audit(self) -> None:
        """hook_delivery must preserve prior 'ok' row even if harness reuses delivery_id."""
        payload = {
            "delivery_id": "same-delivery-id",
            "hook_name": "UserPromptSubmit",
            "harness": "cc",
            "session_id": "cc:sess-dup-deliv",
            "turn": 1,
            "ts": self._now_iso(),
            "raw": "retry same delivery id",
        }
        self.ingestor.on_hook(payload)
        self.ingestor.on_hook(payload)
        statuses = sorted(
            row["status"]
            for row in self.db.execute("SELECT status FROM hook_delivery").fetchall()
        )
        self.assertEqual(statuses, ["duplicate", "ok"])

    def test_raw_preserved_byte_for_byte(self) -> None:
        """20 §7 ②: raw must be byte-for-byte identical to harness original text."""
        original_raw = "  line1\r\n\tline2 🚀  \n  trailing spaces   "
        ev_id = self.ingestor.on_hook(
            {
                "hook_name": "PostToolUse",
                "harness": "cc",
                "session_id": "cc:sess-2",
                "turn": 2,
                "ts": self._now_iso(),
                "raw": original_raw,
                "meta": {"tool_name": "read_file", "agent_type": "main"},
            }
        )
        stored = self.db.execute(
            "SELECT raw FROM event_log WHERE event_id = ?", (ev_id,)
        ).fetchone()["raw"]
        self.assertEqual(stored.encode("utf-8"), original_raw.encode("utf-8"))

    def test_unmapped_kind_defaults_to_message_without_drop(self) -> None:
        """20 §3.1: Unmapped kind must be stored as 'message', never dropped."""
        ev_id = self.ingestor.on_hook(
            {
                "hook_name": "SomeFutureHook",
                "harness": "cc",
                "session_id": "cc:sess-3",
                "turn": 1,
                "ts": self._now_iso(),
                "role": "system",
                "kind": "unknown_future_kind",
                "raw": "hello",
            }
        )
        kind = self.db.execute(
            "SELECT kind FROM event_log WHERE event_id = ?", (ev_id,)
        ).fetchone()["kind"]
        self.assertEqual(kind, "message")

    def test_missing_required_fields_rejected_no_silent_defaults(self) -> None:
        """00 §8: Missing harness or turn must raise ValueError instead of silently defaulting."""
        with self.assertRaises(ValueError):
            self.ingestor.on_hook(
                {
                    "hook_name": "UserPromptSubmit",
                    "session_id": "cc:no-harness",
                    "turn": 1,
                    "ts": self._now_iso(),
                    "raw": "x",
                }
            )
        with self.assertRaises(ValueError):
            self.ingestor.on_hook(
                {
                    "hook_name": "UserPromptSubmit",
                    "harness": "cc",
                    "session_id": "cc:no-turn",
                    "ts": self._now_iso(),
                    "raw": "x",
                }
            )

    def test_naive_timestamp_rejected(self) -> None:
        """00 §10: Naive datetime without timezone must be rejected and recorded."""
        with self.assertRaises(ValueError):
            self.ingestor.on_hook(
                {
                    "delivery_id": "d-bad-ts",
                    "hook_name": "UserPromptSubmit",
                    "harness": "cc",
                    "session_id": "cc:sess-4",
                    "turn": 1,
                    "ts": "2026-12-01T10:00:00",
                    "raw": "no tz",
                }
            )
        row = self.db.execute(
            "SELECT status FROM hook_delivery WHERE delivery_id = 'd-bad-ts'"
        ).fetchone()
        self.assertEqual(row["status"], "rejected")

    def test_e1_reconcile_coverage_and_imported_lag_exclusion(self) -> None:
        """20 §7 ③ & §8.2: Coverage >= 99%, missing kind enumerable, imported events excluded from lag p99."""
        now = datetime.now(timezone.utc)
        transcript = []
        for i in range(100):
            rec = {
                "hook_name": "PostToolUse" if i % 2 == 0 else "UserPromptSubmit",
                "harness": "cc",
                "session_id": "cc:sess-e1",
                "turn": i,
                "ts": now.isoformat(),
                "raw": f"event-{i}",
                "meta": {"agent_type": "main"},
            }
            transcript.append(rec)
            # Drop 1 event (99% coverage) to verify missing_by_kind attribution
            if i != 50:
                self.ingestor.on_hook(rec)

        # Ingest a 30-day-old imported historical event in the SAME session (20 §8.2)
        old_ts = (now - timedelta(days=30)).isoformat()
        self.ingestor.on_hook(
            {
                "hook_name": "Import",
                "harness": "gemini_app",
                "session_id": "cc:sess-e1",
                "turn": 999,
                "ts": old_ts,
                "role": "user",
                "kind": "prompt",
                "raw": "old history",
                "meta": {"imported": True},
            }
        )

        # Empty transcript must NOT pass
        empty_report = reconcile(self.db, [])
        self.assertFalse(empty_report["passed"])

        report = reconcile(self.db, transcript)
        self.assertGreaterEqual(report["coverage"], 0.99)
        self.assertEqual(report["missing_by_kind"], {"tool_result": 1})
        self.assertLess(report["ingest_lag_p99_ms"], 200.0)
        self.assertTrue(report["passed"])

    def test_http_daemon_ingest_roundtrip(self) -> None:
        """20 §2 & §5: Persistent HTTP daemon accepts POST /ingest and GET /health."""
        server = create_server(":memory:", host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(json.loads(resp.read().decode("utf-8")), {"status": "ok"})

            body = json.dumps(
                {
                    "hook_name": "UserPromptSubmit",
                    "harness": "cc",
                    "session_id": "cc:http-1",
                    "turn": 1,
                    "ts": self._now_iso(),
                    "raw": "via http hook",
                }
            ).encode("utf-8")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/ingest",
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=2) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(len(data["event_id"]), 32)
        finally:
            server.shutdown()
            server.server_close()
            server.db_conn.close()

    def test_claude_code_native_adapter_and_reconcile(self) -> None:
        """20 §3 & §6: Native CC hooks (MessageDisplay + PostToolUseFailure + PostToolUse) reconcile 100%."""
        sid = "11111111-2222-3333-4444-555555555555"
        pid = "prompt-abc"
        tid_fail = "toolu_fail"
        tid_ok = "toolu_ok"
        prompt_payload = {
            "hook_event_name": "UserPromptSubmit",
            "session_id": sid,
            "cwd": "F:\\Projects\\memory-service",
            "prompt_id": pid,
            "prompt": "Read missing then pyproject.toml",
        }
        ev1 = self.ingestor.on_hook(prompt_payload)
        ev1_retry = self.ingestor.on_hook(prompt_payload)
        self.assertEqual(ev1, ev1_retry)

        # Intermediate text before tool_use via MessageDisplay
        self.ingestor.on_hook(
            {
                "hook_event_name": "MessageDisplay",
                "session_id": sid,
                "cwd": "F:\\Projects\\memory-service",
                "prompt_id": pid,
                "message_id": "msg-1",
                "index": 0,
                "final": True,
                "delta": "我先看看结构",
            }
        )
        # Failed tool call -> PostToolUseFailure
        self.ingestor.on_hook(
            {
                "hook_event_name": "PreToolUse",
                "session_id": sid,
                "cwd": "F:\\Projects\\memory-service",
                "prompt_id": pid,
                "tool_name": "Read",
                "tool_use_id": tid_fail,
                "tool_input": {"file_path": "NON_EXISTENT.txt"},
            }
        )
        self.ingestor.on_hook(
            {
                "hook_event_name": "PostToolUseFailure",
                "session_id": sid,
                "cwd": "F:\\Projects\\memory-service",
                "prompt_id": pid,
                "tool_name": "Read",
                "tool_use_id": tid_fail,
                "error": "File does not exist.",
                "is_interrupt": False,
                "duration_ms": 15,
            }
        )
        # Successful tool call -> PostToolUse
        self.ingestor.on_hook(
            {
                "hook_event_name": "PreToolUse",
                "session_id": sid,
                "cwd": "F:\\Projects\\memory-service",
                "prompt_id": pid,
                "tool_name": "Read",
                "tool_use_id": tid_ok,
                "tool_input": {"file_path": "pyproject.toml"},
            }
        )
        self.ingestor.on_hook(
            {
                "hook_event_name": "PostToolUse",
                "session_id": sid,
                "cwd": "F:\\Projects\\memory-service",
                "prompt_id": pid,
                "tool_name": "Read",
                "tool_use_id": tid_ok,
                "tool_response": {"type": "text", "content": "ok"},
                "duration_ms": 12,
            }
        )
        # Final assistant message via MessageDisplay
        self.ingestor.on_hook(
            {
                "hook_event_name": "MessageDisplay",
                "session_id": sid,
                "cwd": "F:\\Projects\\memory-service",
                "prompt_id": pid,
                "message_id": "msg-2",
                "index": 0,
                "final": True,
                "delta": "memory-service",
            }
        )

        # Native Claude Code transcript format (includes intermediate text + is_error tool_result)
        cc_transcript = [
            {
                "type": "user",
                "sessionId": sid,
                "promptId": pid,
                "timestamp": self._now_iso(),
                "message": {"role": "user", "content": "Read missing then pyproject.toml"},
            },
            {
                "type": "assistant",
                "sessionId": sid,
                "timestamp": self._now_iso(),
                "message": {
                    "role": "assistant",
                    "stop_reason": "tool_use",
                    "content": [{"type": "text", "text": "我先看看结构"}],
                },
            },
            {
                "type": "assistant",
                "sessionId": sid,
                "timestamp": self._now_iso(),
                "message": {
                    "role": "assistant",
                    "stop_reason": "tool_use",
                    "content": [
                        {"type": "tool_use", "id": tid_fail, "name": "Read", "input": {"file_path": "NON_EXISTENT.txt"}}
                    ],
                },
            },
            {
                "type": "user",
                "sessionId": sid,
                "promptId": pid,
                "timestamp": self._now_iso(),
                "message": {
                    "role": "user",
                    "content": [
                        {"type": "tool_result", "tool_use_id": tid_fail, "is_error": True, "content": "File does not exist."}
                    ],
                },
            },
            {
                "type": "assistant",
                "sessionId": sid,
                "timestamp": self._now_iso(),
                "message": {
                    "role": "assistant",
                    "stop_reason": "tool_use",
                    "content": [
                        {"type": "tool_use", "id": tid_ok, "name": "Read", "input": {"file_path": "pyproject.toml"}}
                    ],
                },
            },
            {
                "type": "user",
                "sessionId": sid,
                "promptId": pid,
                "timestamp": self._now_iso(),
                "toolUseResult": {"type": "text", "content": "ok"},
                "message": {
                    "role": "user",
                    "content": [{"type": "tool_result", "tool_use_id": tid_ok, "content": "ok"}],
                },
            },
            {
                "type": "assistant",
                "sessionId": sid,
                "timestamp": self._now_iso(),
                "message": {
                    "role": "assistant",
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": "memory-service"}],
                },
            },
        ]
        # Allow 1 intentional retry duplicate in this unit test
        report = reconcile(self.db, cc_transcript, max_duplicate_ratio=0.3)
        self.assertEqual(report["format"], "claude_code_jsonl")
        self.assertEqual(report["coverage"], 1.0)
        self.assertEqual(report["byte_exact_matches"], 7)
        self.assertEqual(report["adversarial_coverage"]["failed_tools"], "1/1")
        self.assertEqual(report["adversarial_coverage"]["intermediate_messages"], "1/1")
        self.assertEqual(report["duplicate_deliveries"], 1)
        self.assertTrue(report["passed"])


if __name__ == "__main__":
    unittest.main()
