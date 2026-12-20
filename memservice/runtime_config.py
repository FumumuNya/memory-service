"""Single-machine runtime configuration & random token management (~/.memory-service/config.json).

Pure stdlib (no urllib.request / LLM imports) so daemon.py stays strictly F1-compliant.
"""

from __future__ import annotations

import json
import os
import secrets
from pathlib import Path
from typing import Any

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 7717
DEFAULT_DAILY_TOKEN_BUDGET = 200_000


def get_service_home(home_override: str | Path | None = None) -> Path:
    if home_override is not None:
        return Path(home_override).expanduser().resolve()
    env_home = os.environ.get("MEMSERVICE_HOME")
    if env_home:
        return Path(env_home).expanduser().resolve()
    return (Path.home() / ".memory-service").resolve()


def get_config_path(home_override: str | Path | None = None) -> Path:
    env_cfg = os.environ.get("MEMSERVICE_CONFIG")
    if env_cfg and home_override is None:
        return Path(env_cfg).expanduser().resolve()
    return get_service_home(home_override) / "config.json"


def load_or_init_config(
    *,
    home_dir: str | Path | None = None,
    host: str | None = None,
    port: int | None = None,
    db_path: str | Path | None = None,
) -> dict[str, Any]:
    """Load ~/.memory-service/config.json or initialize it with a random auth token."""
    home = get_service_home(home_dir)
    home.mkdir(parents=True, exist_ok=True)
    cfg_path = get_config_path(home_dir)

    cfg: dict[str, Any] = {}
    if cfg_path.exists():
        try:
            loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cfg = loaded
        except (OSError, json.JSONDecodeError):
            cfg = {}

    changed = False
    if not cfg.get("host"):
        cfg["host"] = DEFAULT_HOST
        changed = True
    if not isinstance(cfg.get("port"), int):
        cfg["port"] = DEFAULT_PORT
        changed = True
    if not isinstance(cfg.get("token"), str) or len(cfg["token"]) < 16:
        cfg["token"] = secrets.token_urlsafe(32)
        changed = True
    if not cfg.get("db_path"):
        cfg["db_path"] = str(home / "memory.db")
        changed = True
    if not cfg.get("backup_dir"):
        cfg["backup_dir"] = str(home / "backup")
        changed = True
    if "conflict_shadow_only" not in cfg:
        cfg["conflict_shadow_only"] = True
        changed = True
    if not isinstance(cfg.get("daily_token_budget"), int):
        cfg["daily_token_budget"] = DEFAULT_DAILY_TOKEN_BUDGET
        changed = True

    if changed or not cfg_path.exists():
        tmp = cfg_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        tmp.replace(cfg_path)

    # Apply explicit / environment overrides in-memory without clobbering stored defaults
    out = dict(cfg)
    if os.environ.get("MEMSERVICE_HOST"):
        out["host"] = os.environ["MEMSERVICE_HOST"]
    if os.environ.get("MEMSERVICE_PORT"):
        out["port"] = int(os.environ["MEMSERVICE_PORT"])
    if os.environ.get("MEMSERVICE_TOKEN"):
        out["token"] = os.environ["MEMSERVICE_TOKEN"]
    if os.environ.get("MEMSERVICE_DB"):
        out["db_path"] = os.environ["MEMSERVICE_DB"]
    if host is not None:
        out["host"] = host
    if port is not None:
        out["port"] = int(port)
    if db_path is not None:
        out["db_path"] = str(db_path)

    out["home_dir"] = str(home)
    out["config_path"] = str(cfg_path)
    out["lock_path"] = str(home / "daemon.lock")
    out["log_path"] = str(home / "daemon.log")
    return out
