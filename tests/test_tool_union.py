"""M1 tool union & condition-branching tests covering F4 and F11 (00 §4, 30 §4 & §6)."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.ingest import SQLiteIngestor
from memservice.schema import init_db
from memservice.tools import MemoryTools


class TestToolUnionF4F11(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ingestor = SQLiteIngestor(self.db)
        self.tools = MemoryTools(self.db, self.ingestor)
        self.ev1 = self.ingestor.on_hook(
            {
                "hook_name": "UserPromptSubmit",
                "harness": "cc",
                "session_id": "cc:s1",
                "turn": 1,
                "ts": "2026-12-01T10:00:00+08:00",
                "raw": "生产环境导出用 UTC，测试环境用 Asia/Shanghai",
            }
        )
        self.ev2 = self.ingestor.on_hook(
            {
                "hook_name": "UserPromptSubmit",
                "harness": "cc",
                "session_id": "cc:s1",
                "turn": 2,
                "ts": "2026-12-02T10:00:00+08:00",
                "raw": "本地调试默认 Asia/Shanghai",
            }
        )

    def tearDown(self) -> None:
        self.db.close()

    def _add_claim(
        self,
        claim_id: str,
        *,
        subject: str = "export_pipeline",
        predicate: str = "uses",
        slot: str = "timezone",
        obj: str = "UTC",
        condition: str | None = None,
        condition_key: str = "",
        src_ev: str | None = None,
        confidence: float = 0.8,
        valid_from: str = "2026-12-01T10:00:00+08:00",
        valid_to: str | None = None,
    ) -> None:
        self.db.execute(
            "INSERT INTO claim(claim_id,subject,predicate,slot,object,condition,condition_key,"
            "src_ev,confidence,valid_from,valid_to,created_ts) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                claim_id,
                subject,
                predicate,
                slot,
                obj,
                condition,
                condition_key,
                src_ev or self.ev1,
                confidence,
                valid_from,
                valid_to,
                valid_from,
            ),
        )
        self.db.commit()

    def test_f4_f11_branched_claims_never_collapsed_to_single_value(self) -> None:
        """F4 / F11: Two live claims with different conditions must return kind=='branched' with len==2, never str or latest."""
        self._add_claim(
            "c-prod",
            obj="UTC",
            condition="production",
            condition_key="production",
            valid_from="2026-12-01T10:00:00+08:00",
        )
        self._add_claim(
            "c-dev",
            obj="Asia/Shanghai",
            condition="staging",
            condition_key="staging",
            src_ev=self.ev2,
            valid_from="2026-12-02T10:00:00+08:00",
        )

        res = self.tools.memory_current("export_pipeline", "uses", "timezone")
        self.assertIsInstance(res, dict)
        self.assertEqual(res["kind"], "branched")
        self.assertEqual(len(res["branches"]), 2)
        self.assertIn("hint", res)
        values = {b["condition"]: b["value"] for b in res["branches"]}
        self.assertEqual(values, {"production": "UTC", "staging": "Asia/Shanghai"})

    def test_f11_condition_lookup_and_general_fallback(self) -> None:
        """F11: Explicit condition selects exact match, falling back to general (condition_key=='') when unmatched."""
        self._add_claim(
            "c-general",
            obj="UTC",
            condition=None,
            condition_key="",
            valid_from="2026-12-01T10:00:00+08:00",
        )
        self._add_claim(
            "c-china",
            obj="Asia/Shanghai",
            condition="cn_customer",
            condition_key="cn_customer",
            src_ev=self.ev2,
            valid_from="2026-12-02T10:00:00+08:00",
        )

        # Without condition -> branched (general + special coexist)
        no_cond = self.tools.memory_current("export_pipeline", "uses", "timezone")
        self.assertEqual(no_cond["kind"], "branched")
        self.assertEqual(len(no_cond["branches"]), 2)

        # Specific condition -> exact match
        cn = self.tools.memory_current("export_pipeline", "uses", "timezone", condition="cn_customer")
        self.assertEqual(cn["kind"], "unique")
        self.assertEqual(cn["value"], "Asia/Shanghai")

        # Unspecified other condition -> falls back to general claim
        eu = self.tools.memory_current("export_pipeline", "uses", "timezone", condition="eu_customer")
        self.assertEqual(eu["kind"], "unique")
        self.assertEqual(eu["value"], "UTC")

    def test_unknown_reasons_and_tombstone_exclusion(self) -> None:
        """F4: Unknown distinguishes no_live_claim vs invalidated; tombstoned src_ev is invisible."""
        none_res = self.tools.memory_current("export_pipeline", "uses", "missing_slot")
        self.assertEqual(none_res, {"kind": "unknown", "reason": "no_live_claim"})

        self._add_claim(
            "c-old",
            slot="format",
            obj="csv",
            valid_from="2026-12-01T10:00:00+08:00",
            valid_to="2026-12-02T10:00:00+08:00",
        )
        inv_res = self.tools.memory_current("export_pipeline", "uses", "format")
        self.assertEqual(inv_res, {"kind": "unknown", "reason": "invalidated"})

        # Tombstone masking src_ev must hide the claim from memory_current
        self._add_claim("c-secret", slot="secret_slot", obj="token-123", src_ev=self.ev2)
        before = self.tools.memory_current("export_pipeline", "uses", "secret_slot")
        self.assertEqual(before["kind"], "unique")
        self.ingestor.write_tombstone(self.ev2)
        after = self.tools.memory_current("export_pipeline", "uses", "secret_slot")
        self.assertEqual(after["kind"], "unknown")


if __name__ == "__main__":
    unittest.main()
