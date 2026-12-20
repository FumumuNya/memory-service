"""Safe SQLite online backup using VACUUM INTO with 14-day retention (never raw cp, which misses -wal).

Usage:
  python scripts/backup_db.py --db data/prod/memory.db --backup-dir data/backup --keep 14
  python scripts/backup_db.py --env prod
"""

from __future__ import annotations

import argparse
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

BACKUP_NAME_RE = re.compile(r"^memory-(\d{8})\.db$")
DEFAULT_KEEP_BACKUPS = 14


def _escape_sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def run_backup(
    db_path: str | Path,
    backup_dir: str | Path,
    *,
    keep: int = DEFAULT_KEEP_BACKUPS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Create a consistent WAL-safe snapshot via SQLite VACUUM INTO and prune beyond `keep` copies."""
    src = Path(db_path).resolve()
    if str(db_path) == ":memory:" or not src.exists():
        raise FileNotFoundError(f"source database not found: {src}")

    dst_dir = Path(backup_dir).resolve()
    dst_dir.mkdir(parents=True, exist_ok=True)

    ref = now or datetime.now(timezone.utc)
    day_tag = ref.strftime("%Y%m%d")
    target = dst_dir / f"memory-{day_tag}.db"
    tmp_target = dst_dir / f"memory-{day_tag}.db.tmp"
    if tmp_target.exists():
        tmp_target.unlink()

    conn = sqlite3.connect(str(src), timeout=30.0)
    try:
        conn.execute("PRAGMA busy_timeout = 10000")
        conn.execute(f"VACUUM INTO '{_escape_sql_path(tmp_target)}'")
    finally:
        conn.close()

    # Verify backup integrity before promoting
    vconn = sqlite3.connect(str(tmp_target))
    try:
        ic = vconn.execute("PRAGMA integrity_check").fetchone()[0]
        if ic != "ok":
            raise RuntimeError(f"backup integrity_check failed: {ic!r}")
    finally:
        vconn.close()

    tmp_target.replace(target)

    # Retention: keep the most recent `keep` backups sorted by YYYYMMDD descending
    all_backups = sorted(
        (p for p in dst_dir.iterdir() if p.is_file() and BACKUP_NAME_RE.match(p.name)),
        key=lambda p: p.name,
        reverse=True,
    )
    pruned: list[str] = []
    for stale in all_backups[max(1, int(keep)) :]:
        stale.unlink(missing_ok=True)
        pruned.append(stale.name)

    return {
        "backup_path": str(target),
        "size_bytes": target.stat().st_size,
        "kept_count": min(len(all_backups), max(1, int(keep))),
        "pruned": pruned,
        "day": day_tag,
    }


def main() -> int:
    from memservice.db_config import resolve_db_path

    parser = argparse.ArgumentParser(description="WAL-safe SQLite backup via VACUUM INTO (14-copy retention)")
    parser.add_argument("--env", choices=["prod", "test"], default="prod")
    parser.add_argument("--db", default=None, help="Explicit SQLite DB path (overrides --env)")
    parser.add_argument("--backup-dir", default=str(REPO_ROOT / "data" / "backup"))
    parser.add_argument("--keep", type=int, default=DEFAULT_KEEP_BACKUPS)
    args = parser.parse_args()

    db_path = Path(args.db) if args.db else resolve_db_path(args.env)
    res = run_backup(db_path, args.backup_dir, keep=args.keep)
    print(f"Backup OK: {res['backup_path']} ({res['size_bytes']} bytes, kept={res['kept_count']}, pruned={len(res['pruned'])})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
