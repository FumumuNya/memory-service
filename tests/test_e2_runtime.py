"""E2 Runtime Tests: batch extractor (shadow queue, F7, cost audit, 20 §8.3) + stdio MCP server."""

from __future__ import annotations

import json
import pathlib
import sys
import unittest
from datetime import datetime, timedelta, timezone

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from memservice.extractor import extract_events_batched, extract_session, normalize_claim_object
from memservice.ingest import SQLiteIngestor
from memservice.jobs import run_embed_jobs
from memservice.mcp_server import MemoryMCPServer
from memservice.probe import SQLiteProber
from memservice.retrieval import HashNgramEmbedder
from memservice.schema import init_db


class TestE2ExtractorAndMCP(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ing = SQLiteIngestor(self.db)
        self.emb = HashNgramEmbedder()
        self.now = datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc)

    def tearDown(self) -> None:
        self.db.close()

    def test_extractor_core_writeback_shadow_queue_and_tombstone_exclusion(self) -> None:
        old_ts = (self.now - timedelta(days=30)).isoformat()
        ev1 = self.ing.on_hook({
            "harness": "deepseek_app", "session_id": "deepseek_app:s1", "turn": 1, "ts": old_ts,
            "role": "user", "kind": "prompt", "meta": {"imported": True},
            "raw": "本地跑 ComfyUI 内存不够，手机端打算远程连家里台式机。",
        })
        ev_tomb = self.ing.on_hook({
            "harness": "deepseek_app", "session_id": "deepseek_app:s1", "turn": 2, "ts": old_ts,
            "role": "user", "kind": "prompt", "meta": {"imported": True},
            "raw": "被墓碑删除的敏感消息不应送进抽取器",
        })
        self.ing.write_tombstone(ev_tomb, reason="user_delete")

        seen_prompts: list[str] = []

        def good_llm(_sys: str, user_prompt: str) -> tuple[str, dict[str, int]]:
            seen_prompts.append(user_prompt)
            out = {
                "classification": "core",
                "confidence": 0.9,
                "reason": "长期开发环境部署约束",
                "nodes": [
                    {
                        "kind": "project",
                        "entity": "comfyui-remote",
                        "title": "ComfyUI 远程部署",
                        "gist": "手机端通过远程连接台式机运行 ComfyUI",
                        "gist_safe": "移动端远程访问 ComfyUI 推理环境",
                        "first_ev_idx": 0,
                        "tags": ["ComfyUI", "远程部署"],
                        "turns": [{"ev_idx": 0, "note": "确认本地内存不足改远程"}],
                        "open_loops": [{"ev_idx": 0, "text": "配置内网穿透端口", "text_safe": "内网穿透端口未配置"}],
                    }
                ],
                "claims": [
                    {
                        "entity": "comfyui-remote",
                        "subject": "ComfyUI",
                        "predicate": "runs_on",
                        "slot": "host",
                        "object": "家里台式机",
                        "condition": "手机端访问",
                        "ev_idx": 0,
                        "confidence": 0.95,
                    }
                ],
                "satellites": [],
            }
            return json.dumps(out, ensure_ascii=False), {"prompt_tokens": 120, "completion_tokens": 80, "total_tokens": 200}

        st = extract_session(self.db, "deepseek_app:s1", good_llm, embedder=self.emb, now=self.now)
        self.assertEqual(st["events_seen"], 1, "tombstoned event must be excluded from extraction")
        self.assertNotIn("敏感消息", seen_prompts[0])
        self.assertEqual(st["nodes_upserted"], 1)
        self.assertEqual(st["claims_upserted"], 1)
        self.assertEqual(st["open_loops_added"], 1)

        # Verify 20 §8.3: imported claim confidence capped <= 0.5 & >14d imported open_loop frozen to 'cooling'
        c_row = self.db.execute("SELECT confidence, src_ev FROM claim").fetchone()
        self.assertLessEqual(float(c_row["confidence"]), 0.5)
        self.assertEqual(c_row["src_ev"], ev1)

        ol_row = self.db.execute("SELECT state FROM open_loop").fetchone()
        self.assertEqual(ol_row["state"], "cooling")

        # Verify K4 cost audit logged
        cost_cnt = self.db.execute(
            "SELECT COUNT(*) FROM event_log WHERE kind='audit' AND json_extract(meta,'$.action')='extraction_batch_cost'"
        ).fetchone()[0]
        self.assertEqual(cost_cnt, 1)

        # Verify low-confidence batch enters shadow queue ONLY (no core_node / claim mutation!)
        self.ing.on_hook({
            "harness": "cc", "session_id": "cc:s_low", "turn": 1, "ts": self.now.isoformat(),
            "role": "user", "kind": "prompt", "raw": "模糊讨论要不要换个字体。",
        })

        def low_conf_llm(_sys: str, _user: str) -> tuple[str, dict[str, int]]:
            return json.dumps({
                "classification": "core",
                "confidence": 0.35,
                "reason": "不确定是否长期影响",
                "nodes": [{"kind": "thread", "entity": "font-choice", "title": "字体选择", "gist": "可能换字体", "first_ev_idx": 0}],
            }, ensure_ascii=False), {"prompt_tokens": 50, "completion_tokens": 30, "total_tokens": 80}

        st_low = extract_session(self.db, "cc:s_low", low_conf_llm, embedder=self.emb, now=self.now)
        self.assertEqual(st_low["shadowed_batches"], 1)
        self.assertEqual(st_low["nodes_upserted"], 0)
        shadow_cnt = self.db.execute(
            "SELECT COUNT(*) FROM event_log WHERE kind='audit' AND json_extract(meta,'$.action')='extraction_shadow'"
        ).fetchone()[0]
        self.assertEqual(shadow_cnt, 1)

    def test_mcp_server_jsonrpc_and_all_seven_tools(self) -> None:
        server = MemoryMCPServer(self.db, embedder=self.emb)

        # initialize & tools/list
        init_resp = server.handle_request({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        assert init_resp is not None
        self.assertIn("result", init_resp)

        list_resp = server.handle_request({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        assert list_resp is not None
        tool_names = {t["name"] for t in list_resp["result"]["tools"]}
        self.assertEqual(
            tool_names,
            {
                "memory_recall",
                "memory_current",
                "memory_drill",
                "memory_open_loops",
                "memory_note",
                "memory_probe",
                "memory_probe_response",
            },
        )

        # Call memory_note -> embed -> memory_recall
        note_resp = server.handle_request({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "memory_note", "arguments": {"text": "MCP 工具集成测试记录一条笔记"}},
        })
        assert note_resp is not None
        note_data = json.loads(note_resp["result"]["content"][0]["text"])
        self.assertEqual(note_data["kind"], "written")
        run_embed_jobs(self.db, embedder=self.emb)

        rec_resp = server.handle_request({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": {"name": "memory_recall", "arguments": {"query": "MCP 工具集成测试"}},
        })
        assert rec_resp is not None
        rec_data = json.loads(rec_resp["result"]["content"][0]["text"])
        self.assertEqual(rec_data["kind"], "hits")
        self.assertGreaterEqual(len(rec_data["hits"]), 1)

        # Call memory_probe (empty coreline -> kind='none' with probe_mode)
        probe_resp = server.handle_request({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": {"name": "memory_probe", "arguments": {"turn_ctx": "测试探针", "session_id": "mcp_s1", "turn": 1}},
        })
        assert probe_resp is not None
        probe_data = json.loads(probe_resp["result"]["content"][0]["text"])
        self.assertEqual(probe_data["kind"], "none")
        self.assertIn("probe_mode", probe_data)

    def test_cross_session_50_event_batching_and_short_claim_object_normalization(self) -> None:
        # 1) Unit check on normalize_claim_object (<=20 chars, no '。', long prose -> evidence)
        s1, e1 = normalize_claim_object("1.21.1")
        self.assertEqual(s1, "1.21.1")
        self.assertIsNone(e1)

        s2, e2 = normalize_claim_object(
            "拉起Board-A1 NPU上的Qwen模型识别按钮，并截屏记录点击数据供下次复用。",
            None,
        )
        self.assertLessEqual(len(s2), 20)
        self.assertNotIn("。", s2)
        self.assertIsNotNone(e2)
        self.assertIn("截屏记录点击数据", e2 or "")

        # 2) Pack 3 short sessions (20 + 20 + 20 = 60 events) into 1 single LLM batch call (40 §3.1)
        for s_idx, cnt in enumerate((20, 20, 20), start=1):
            for t in range(1, cnt + 1):
                self.ing.on_hook({
                    "harness": "cc", "session_id": f"cc:batch_s{s_idx}", "turn": t,
                    "ts": (self.now - timedelta(minutes=100 - s_idx * 10 - t)).isoformat(),
                    "role": "user", "kind": "prompt", "raw": f"会话{s_idx}第{t}条工程记录",
                })

        call_count = [0]

        def batch_llm(_sys: str, user_prompt: str) -> tuple[str, dict[str, int]]:
            call_count[0] += 1
            self.assertIn("cc:batch_s1", user_prompt)
            self.assertIn("cc:batch_s2", user_prompt)
            self.assertIn("cc:batch_s3", user_prompt)
            return json.dumps({
                "classification": "core",
                "confidence": 0.9,
                "reason": "跨会话合并测试",
                "nodes": [{"kind": "project", "entity": "proj-x", "title": "项目X", "gist": "项目X主线", "first_ev_idx": 0}],
                "claims": [{
                    "entity": "proj-x", "subject": "项目X", "predicate": "uses", "slot": "db",
                    "object": "SQLite WAL模式开启后支持多读单写并发且无需外置数据库服务。",
                    "condition": None, "ev_idx": 0, "confidence": 0.9,
                }],
            }, ensure_ascii=False), {"prompt_tokens": 200, "completion_tokens": 50, "total_tokens": 250}

        st = extract_events_batched(
            self.db,
            ["cc:batch_s1", "cc:batch_s2", "cc:batch_s3"],
            batch_llm,
            embedder=self.emb,
            batch_size=60,
            now=self.now,
        )
        self.assertEqual(call_count[0], 1, "60 events across 3 sessions must fit in 1 LLM call")
        self.assertEqual(st["events_seen"], 60)
        self.assertEqual(st["llm_calls"], 1)
        self.assertEqual(st["claim_evidence_notes"], 1)

        obj_val = self.db.execute("SELECT object FROM claim").fetchone()["object"]
        self.assertLessEqual(len(obj_val), 20)
        self.assertNotIn("。", obj_val)

        # 3) Prober warmup smoke check
        prober = SQLiteProber(self.db, embedder=self.emb)
        warm_ms = prober.warmup()
        self.assertGreaterEqual(warm_ms, 0.0)


if __name__ == "__main__":
    unittest.main()
