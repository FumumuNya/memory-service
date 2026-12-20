"""M1 Retrieval & Reproducibility acceptance tests (30-M1-RETRIEVAL.md §1–§6)."""

from __future__ import annotations

import json
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.ingest import SQLiteIngestor
from memservice.retrieval import Budget, SQLiteRetriever, Scope, evaluate_compaction_reproducibility
from memservice.schema import init_db
from memservice.tools import MemoryTools


class TestM1Recall(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ingestor = SQLiteIngestor(self.db)
        self.retriever = SQLiteRetriever(self.db)
        self.tools = MemoryTools(self.db, self.ingestor, self.retriever)
        self.now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)

    def tearDown(self) -> None:
        self.db.close()

    def _add_event(
        self,
        raw: str,
        *,
        turn: int,
        workspace: str = "/repo/export",
        session_id: str = "cc:s1",
        kind: str = "prompt",
        role: str = "user",
        days_ago: int = 1,
    ) -> str:
        ts = (self.now - timedelta(days=days_ago)).isoformat()
        ev_id = self.ingestor.on_hook(
            {
                "hook_name": "UserPromptSubmit" if kind == "prompt" else "Note",
                "harness": "cc",
                "session_id": session_id,
                "turn": turn,
                "ts": ts,
                "role": role,
                "kind": kind,
                "workspace": workspace,
                "raw": raw,
                "meta": {"agent_type": "main"},
            }
        )
        self.retriever.index_event(ev_id)
        return ev_id

    def test_30_6_ev_ids_resolvable_and_snippet_substring_of_raw(self) -> None:
        """30 §6 ①: Every Hit.ev_ids resolves in visible_event and snippet is a substring of original raw."""
        ev1 = self._add_event("八月我们动过导出链路，当时卡在时区偏移，先绕过没回补", turn=1)
        ev2 = self._add_event("数据库连接池在高峰期超时，调整为 32 连接", turn=2)

        res = self.retriever.recall(
            "导出链路 时区",
            Scope(workspace="/repo/export"),
            Budget(core_tokens=200, sat_tokens=200, max_items=10),
            now=self.now,
        )
        self.assertEqual(res["kind"], "hits")
        self.assertIsNone(res["next_cursor"])
        self.assertGreaterEqual(len(res["hits"]), 1)

        all_ev_ids = []
        for hit in res["hits"]:
            self.assertGreater(len(hit["ev_ids"]), 0)
            all_ev_ids.extend(hit["ev_ids"])
            raws = [
                row["raw"]
                for row in self.db.execute(
                    f"SELECT raw FROM visible_event WHERE event_id IN ({','.join('?' for _ in hit['ev_ids'])})",
                    hit["ev_ids"],
                ).fetchall()
            ]
            self.assertEqual(len(raws), len(hit["ev_ids"]), "All ev_ids must exist in visible_event")
            self.assertTrue(
                any(hit["snippet"] in raw for raw in raws),
                f"snippet {hit['snippet']!r} must be a substring of original raw",
            )
        self.assertIn(ev1, all_ev_ids)
        self.assertNotIn(ev2, res["hits"][0]["ev_ids"])

    def test_30_6_budget_truncation_and_quota_isolation(self) -> None:
        """30 §6 ②: Over budget sets truncated=True and keeps tokens_used <= budget."""
        long_text = "导出链路时区问题排查记录：" + ("详细日志内容一二三四五六七八九十" * 20)
        for i in range(5):
            self._add_event(f"{long_text} #{i}", turn=i + 1)

        budget = Budget(core_tokens=30, sat_tokens=25, max_items=10)
        res = self.retriever.recall("导出链路时区", Scope(), budget, now=self.now)
        self.assertTrue(res["truncated"])
        self.assertLessEqual(res["tokens_used"], budget.core_tokens + budget.sat_tokens)
        self.assertGreaterEqual(len(res["hits"]), 1)
        for hit in res["hits"]:
            self.assertGreater(len(hit["ev_ids"]), 0)

    def test_30_6_deterministic_byte_identical_repeated_recall(self) -> None:
        """30 §6 ③: Running the same query twice returns byte-for-byte identical JSON."""
        for i in range(6):
            self._add_event(f"导出模块时区配置样例 {i}", turn=i + 1, days_ago=1)

        budget = Budget(core_tokens=200, sat_tokens=200, max_items=10)
        r1 = self.retriever.recall("导出模块时区", Scope(), budget, now=self.now)
        r2 = self.retriever.recall("导出模块时区", Scope(), budget, now=self.now)
        self.assertEqual(
            json.dumps(r1, ensure_ascii=False, sort_keys=True),
            json.dumps(r2, ensure_ascii=False, sort_keys=True),
        )

    def test_tombstoned_event_never_leaks_and_meta_filter_precedes_graph_expand(self) -> None:
        """30 §1: Tombstoned events never appear; meta_filter clips before graph_expand."""
        ev_secret = self._add_event("绝密口令导出链路时区泄漏测试", turn=1, workspace="/repo/a")
        ev_other_ws = self._add_event("另一个仓库的导出链路时区说明", turn=2, workspace="/repo/b")
        ev_valid = self._add_event("本仓库导出链路时区正常记录", turn=3, workspace="/repo/a")

        # Anchor ev_valid and ev_other_ws under same core_node to verify workspace filter stops cross-project leak
        self.db.execute(
            "INSERT INTO core_node(node_id,anchor_key,kind,title,gist,first_seen_ev,"
            "last_touch_ts,created_ts,updated_ts) VALUES('n1','ak-1','thread','导出','导出链路时区',?,?,?,?)",
            (ev_valid, self.now.isoformat(), self.now.isoformat(), self.now.isoformat()),
        )
        self.db.execute(
            "INSERT INTO satellite(sat_id,anchor_id,span_start_ts,span_end_ts,summary,ptr_events,created_ts)"
            " VALUES('s1','n1',?,?,?, ?,?)",
            (
                self.now.isoformat(),
                self.now.isoformat(),
                "跨库挂件",
                json.dumps([ev_other_ws]),
                self.now.isoformat(),
            ),
        )
        self.db.commit()

        # Tombstone ev_secret
        self.ingestor.write_tombstone(ev_secret)

        res = self.retriever.recall(
            "导出链路时区",
            Scope(workspace="/repo/a"),
            Budget(core_tokens=300, sat_tokens=300, max_items=20),
            now=self.now,
        )
        returned_evs = {eid for h in res["hits"] for eid in h["ev_ids"]}
        self.assertNotIn(ev_secret, returned_evs)
        self.assertNotIn(ev_other_ws, returned_evs)
        self.assertIn(ev_valid, returned_evs)

        # memory_drill also hides tombstoned event
        drill = self.tools.memory_drill(ev_ids=[ev_secret, ev_valid])
        self.assertEqual(drill["kind"], "raw")
        self.assertEqual([e["ev_id"] for e in drill["events"]], [ev_valid])

    def test_memory_note_writes_event_only_and_compaction_reproducibility(self) -> None:
        """30 §4 & §5: memory_note writes kind='note' event; compacted events have 100% pointer & >95% recall."""
        note_res = self.tools.memory_note("记住：导出回补要在下周评审", anchor_id=None)
        self.assertEqual(note_res["kind"], "written")
        row = self.db.execute(
            "SELECT kind FROM visible_event WHERE event_id = ?", (note_res["ev_id"],)
        ).fetchone()
        self.assertEqual(row["kind"], "note")
        self.assertEqual(self.db.execute("SELECT count(*) FROM core_node").fetchone()[0], 0)

        # Seed 25 distinct historical events before compaction
        topics = [
            "账单导出链路时区偏移临时绕过方案",
            "支付回调幂等锁超时导致重复扣款排查",
            "报表分页游标序列化防篡改规范讨论",
            "离线物理清除运维脚本审批人流程待定",
            "SQLite WAL 模式并发写入锁等待分析",
            "音频流解码缓冲区溢出边界修复记录",
            "容器镜像多阶段构建体积缩减优化方案",
            "前端移动端虚拟滚动白屏问题定位日志",
            "零拷贝协议头校验和字节序对齐错误",
            "灰度发布流量染色网关透传规则配置",
            "异步补抽取队列死信告警触发阈值设定",
            "用户登录态刷新令牌并发竞态复现步骤",
            "多语言全文检索分词器中文三元组测试",
            "对象存储分片上传断点续传校验和逻辑",
            "配置中心热更新回调死锁堆栈追踪记录",
            "定时巡检任务防雪崩抖动偏移参数调整",
            "日志脱敏正则性能回溯导致高延迟修复",
            "跨机房主从复制延迟突增慢查询定位",
            "证书自动轮换钩子权限最小化加固清单",
            "消息队列消费组重平衡重复消费幂等键",
            "内存缓存冷启动击穿互斥锁降级策略",
            "数据迁移双写对账差异抽样核验脚本",
            "客户端本地索引损坏自动重建恢复流程",
            "工单系统附件病毒扫描异步回调状态机",
            "接口限流令牌桶突发容量计算公式确认",
        ]
        for idx, text in enumerate(topics, start=1):
            self._add_event(text, turn=idx, days_ago=2)

        # Emit compaction boundary after all 25 events
        self._add_event(
            "compaction boundary",
            turn=99,
            kind="compaction",
            role="system",
            days_ago=0,
        )

        eval_res = evaluate_compaction_reproducibility(self.db, self.retriever, now=self.now)
        self.assertGreaterEqual(eval_res["compacted_count"], 25)
        self.assertEqual(eval_res["pointer_recall_rate"], 1.0)
        self.assertGreater(eval_res["retrieval_recall_rate"], 0.95)


if __name__ == "__main__":
    unittest.main()
