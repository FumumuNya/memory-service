"""Forbidden-rule enforcement tests (00-CONTRACT.md §4, M0 baseline: F1, F2, F3)."""
# F-COVERAGE: F1
from __future__ import annotations

import ast
import re
import sqlite3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.schema import init_db

PKG_DIR = ROOT / "memservice"

FORBIDDEN_LLM_MODULES = frozenset(
    {
        "openai",
        "anthropic",
        "google.genai",
        "google.generativeai",
        "litellm",
        "httpx",
        "requests",
        "urllib.request",
        "aiohttp",
    }
)

FORBIDDEN_LLM_CALL_NAMES = frozenset(
    {
        "complete",
        "chat_complete",
        "generate_content",
        "create_completion",
        "call_llm",
        "invoke_llm",
    }
)


def _iter_package_py_files() -> list[Path]:
    return sorted(p for p in PKG_DIR.rglob("*.py") if "__pycache__" not in p.parts)


def _module_to_path(mod_name: str) -> Path | None:
    if not mod_name.startswith("memservice"):
        return None
    rel = Path(*mod_name.split("."))
    py_file = ROOT / (str(rel) + ".py")
    if py_file.is_file():
        return py_file
    init_file = ROOT / rel / "__init__.py"
    if init_file.is_file():
        return init_file
    return None


def _collect_reachable_modules(entry_paths: list[Path]) -> list[Path]:
    """Recursively collect all local memservice.* modules reachable from entry_paths."""
    visited: set[Path] = set()
    queue: list[Path] = list(entry_paths)
    ordered: list[Path] = []

    while queue:
        cur = queue.pop(0).resolve()
        if cur in visited or not cur.is_file():
            continue
        visited.add(cur)
        ordered.append(cur)
        tree = ast.parse(cur.read_text(encoding="utf-8"), filename=str(cur))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    target = _module_to_path(alias.name)
                    if target and target.resolve() not in visited:
                        queue.append(target)
            elif isinstance(node, ast.ImportFrom) and node.module:
                target = _module_to_path(node.module)
                if target and target.resolve() not in visited:
                    queue.append(target)
                for alias in node.names:
                    sub = _module_to_path(f"{node.module}.{alias.name}")
                    if sub and sub.resolve() not in visited:
                        queue.append(sub)
    return ordered


class TestForbiddenRulesM0(unittest.TestCase):
    def test_no_llm_in_ingest(self) -> None:
        """F1: Entire reachable import/call graph of on_hook must not import or call LLM/HTTP clients."""
        ingest_path = PKG_DIR / "ingest.py"
        daemon_path = PKG_DIR / "daemon.py"
        self.assertTrue(ingest_path.exists(), "memservice/ingest.py must exist")
        reachable = _collect_reachable_modules([ingest_path, daemon_path])
        self.assertIn(ingest_path.resolve(), [p.resolve() for p in reachable])

        for path in reachable:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        for bad in FORBIDDEN_LLM_MODULES:
                            self.assertFalse(
                                alias.name == bad or alias.name.startswith(bad + "."),
                                f"F1 violation: forbidden import '{alias.name}' in {path.name}",
                            )
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    for bad in FORBIDDEN_LLM_MODULES:
                        self.assertFalse(
                            mod == bad or mod.startswith(bad + "."),
                            f"F1 violation: forbidden from-import '{mod}' in {path.name}",
                        )
                elif isinstance(node, ast.Call):
                    fn_name = ""
                    if isinstance(node.func, ast.Name):
                        fn_name = node.func.id
                    elif isinstance(node.func, ast.Attribute):
                        fn_name = node.func.attr
                    self.assertNotIn(
                        fn_name,
                        FORBIDDEN_LLM_CALL_NAMES,
                        f"F1 violation: forbidden LLM call '{fn_name}' in {path.name}",
                    )

    def test_f2_no_update_or_delete_event_log_in_service_code_and_db(self) -> None:
        """F2: Service code has no UPDATE/DELETE event_log SQL literals AND DB triggers block both."""
        pattern = re.compile(r"\b(?:UPDATE\s+event_log|DELETE\s+FROM\s+event_log)\b", re.IGNORECASE)
        for path in _iter_package_py_files():
            src = path.read_text(encoding="utf-8")
            tree = ast.parse(src, filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    self.assertIsNone(
                        pattern.search(node.value),
                        f"F2 violation in {path.name}: SQL literal mutates event_log",
                    )

        db = init_db(":memory:")
        try:
            db.execute(
                "INSERT INTO event_log(event_id,harness,session_id,turn,ts,role,kind,raw,raw_hash,meta)"
                " VALUES('e1','cc','cc:1',1,'2026-12-01T00:00:00+08:00','user','prompt','x','h','{}')"
            )
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute("UPDATE event_log SET raw='y' WHERE event_id='e1'")
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute("DELETE FROM event_log WHERE event_id='e1'")
        finally:
            db.close()

    def test_f3_no_delete_claim_in_service_code_and_db(self) -> None:
        """F3: Service code has no DELETE FROM claim SQL literals AND DB trigger blocks delete."""
        pattern = re.compile(r"\bDELETE\s+FROM\s+claim\b", re.IGNORECASE)
        for path in _iter_package_py_files():
            src = path.read_text(encoding="utf-8")
            tree = ast.parse(src, filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    self.assertIsNone(
                        pattern.search(node.value),
                        f"F3 violation in {path.name}: SQL literal deletes from claim",
                    )

        db = init_db(":memory:")
        try:
            db.execute(
                "INSERT INTO event_log(event_id,harness,session_id,turn,ts,role,kind,raw,raw_hash,meta)"
                " VALUES('e1','cc','cc:1',1,'2026-12-01T00:00:00+08:00','user','prompt','x','h','{}')"
            )
            db.execute(
                "INSERT INTO claim(claim_id,subject,predicate,slot,object,src_ev,valid_from,created_ts)"
                " VALUES('c1','repo','default_branch','branch','main','e1','2026-12-01T00:00:00+08:00','2026-12-01T00:00:00+08:00')"
            )
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute("DELETE FROM claim WHERE claim_id='c1'")
        finally:
            db.close()

    def test_governance_stubs(self) -> None:
        """60 §6 & §1: All 6 M4 governance methods must raise GovernanceUnavailable with zero business logic and no M4 tables."""
        from memservice.embeddings import (
            DEFAULT_EMBED_DIM,
            DEFAULT_EMBED_MODEL,
            DEFAULT_EMBED_NORMALIZATION,
        )
        from memservice.governance import Governance, GovernanceStub, GovernanceUnavailable
        from memservice.retrieval import Scope

        stub = GovernanceStub()
        calls = [
            lambda: stub.snapshot(Scope()),
            lambda: stub.seal("node_1", "reason"),
            lambda: stub.shadow_eval("a", "b", ["q1"]),
            lambda: stub.rollback("snap_1"),
            lambda: stub.revive("seal_1"),
            lambda: stub.migrations("node_1"),
            lambda: Governance.snapshot(stub, Scope()),
            lambda: Governance.seal(stub, "node_1", "reason"),
            lambda: Governance.shadow_eval(stub, "a", "b", ["q1"]),
            lambda: Governance.rollback(stub, "snap_1"),
            lambda: Governance.revive(stub, "seal_1"),
            lambda: Governance.migrations(stub, "node_1"),
        ]
        for fn in calls:
            with self.assertRaises(GovernanceUnavailable):
                fn()

        # AST check: every method in Governance & GovernanceStub must ONLY raise GovernanceUnavailable (no business logic)
        gov_path = PKG_DIR / "governance.py"
        tree = ast.parse(gov_path.read_text(encoding="utf-8"), filename=str(gov_path))
        expected_methods = {"snapshot", "seal", "shadow_eval", "rollback", "revive", "migrations"}
        seen_classes: dict[str, set[str]] = {}
        for node in tree.body:
            if isinstance(node, ast.ClassDef) and node.name in ("Governance", "GovernanceStub"):
                methods: set[str] = set()
                for item in node.body:
                    if isinstance(item, ast.FunctionDef):
                        methods.add(item.name)
                        stmts = [
                            s
                            for s in item.body
                            if not (
                                isinstance(s, ast.Expr)
                                and isinstance(s.value, ast.Constant)
                                and isinstance(s.value.value, str)
                            )
                        ]
                        self.assertEqual(
                            len(stmts),
                            1,
                            f"{node.name}.{item.name} must contain only a single raise statement (60 §6)",
                        )
                        self.assertIsInstance(stmts[0], ast.Raise)
                        exc_call = stmts[0].exc
                        self.assertIsInstance(exc_call, ast.Call)
                        assert isinstance(exc_call, ast.Call)
                        self.assertIsInstance(exc_call.func, ast.Name)
                        assert isinstance(exc_call.func, ast.Name)
                        self.assertEqual(exc_call.func.id, "GovernanceUnavailable")
                seen_classes[node.name] = methods
        self.assertEqual(seen_classes.get("Governance"), expected_methods)
        self.assertEqual(seen_classes.get("GovernanceStub"), expected_methods)

        # 60 §1: No snapshot / seal / migration_log tables exist prior to M4
        db = init_db(":memory:")
        try:
            tables = {
                str(r[0]).lower()
                for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            for forbidden_tbl in ("snapshot", "seal", "migration_log"):
                self.assertNotIn(forbidden_tbl, tables, f"60 §1 violation: table {forbidden_tbl!r} must not exist before M4")
        finally:
            db.close()

        # 60 §4: Embedding version metadata is explicitly pinned
        self.assertTrue(isinstance(DEFAULT_EMBED_MODEL, str) and len(DEFAULT_EMBED_MODEL) > 0)
        self.assertEqual(DEFAULT_EMBED_DIM, 512)
        self.assertEqual(DEFAULT_EMBED_NORMALIZATION, "l2")


if __name__ == "__main__":
    unittest.main()
