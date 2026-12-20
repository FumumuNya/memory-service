"""Production vs Test/Sandbox database isolation layer.

Strict separation:
  - Production DB: <repo>/data/prod/memory.db  (never writable from test runs)
  - Test DB:       <repo>/data/test/memory.db  (ephemeral/resettable sandbox, never merged into prod)
"""

from __future__ import annotations

import os
import sqlite3
import sys
from pathlib import Path
from typing import Literal

from memservice.schema import init_db

DbEnv = Literal["prod", "test"]

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PROD_DB = REPO_ROOT / "data" / "prod" / "memory.db"
DEFAULT_TEST_DB = REPO_ROOT / "data" / "test" / "memory.db"


def get_prod_db_path() -> Path:
    return Path(os.environ.get("MEMSERVICE_PROD_DB", str(DEFAULT_PROD_DB))).resolve()


def get_test_db_path() -> Path:
    return Path(os.environ.get("MEMSERVICE_TEST_DB", str(DEFAULT_TEST_DB))).resolve()


def is_test_runtime() -> bool:
    """Detect whether code is executing inside unittest/pytest or MEMSERVICE_TEST_GUARD=1."""
    if os.environ.get("MEMSERVICE_TEST_GUARD") == "1":
        return True
    if os.environ.get("PYTEST_CURRENT_TEST"):
        return True
    if "unittest" in sys.modules:
        main_mod = sys.modules.get("__main__")
        main_file = getattr(main_mod, "__file__", "") or ""
        if "test_" in Path(main_file).name or main_file.endswith("unittest\\__main__.py"):
            return True
    return False


def resolve_db_path(env: DbEnv = "test") -> Path:
    """Resolve DB path by environment ('test' default; 'prod' requires explicit opt-in)."""
    if env == "prod":
        if is_test_runtime():
            raise RuntimeError(
                "REFUSED: test runtime must never open the production database (data/prod/memory.db)"
            )
        return get_prod_db_path()
    if env == "test":
        return get_test_db_path()
    raise ValueError(f"invalid db env: {env!r} (expected 'prod' or 'test')")


def open_db(env: DbEnv = "test") -> sqlite3.Connection:
    """Open and initialize either the production or test database with isolation guard."""
    path = resolve_db_path(env)
    return init_db(path)


def reset_test_db() -> Path:
    """Delete and recreate the isolated test database (never touches production DB)."""
    test_path = get_test_db_path()
    prod_path = get_prod_db_path()
    if test_path == prod_path:
        raise RuntimeError("REFUSED: test DB path must never equal production DB path")

    for suffix in ("", "-wal", "-shm"):
        p = Path(str(test_path) + suffix)
        if p.exists():
            p.unlink()

    conn = init_db(test_path)
    conn.close()
    return test_path
