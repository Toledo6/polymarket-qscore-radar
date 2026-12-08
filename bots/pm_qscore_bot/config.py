"""Bot config from environment. Phase 1 = info layer only (no wallet/execution).

Env file on GCP: /etc/alpha-lab/pm-qscore-bot.env (chmod 600), loaded via
systemd EnvironmentFile. All knobs optional except TG_BOT_TOKEN.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Optional


@dataclass(frozen=True)
class BotConfig:
    tg_token: str
    snapshot_path: Path
    execution_enabled: bool = False
    nex_date: str = "2026-12-14"
    retreat: float = 0.33
    top_pools: int = 4
    top_n: int = 10
    tail_bytes: int = 256 * 1024
    rate_limit_s: float = 3.0
    # Phase 2 execution layer
    clob_gateway_url: str = ""          # e.g. http://127.0.0.1:8787/clob (empty = direct)
    master_encryption_key: str = ""     # 32-byte urlsafe-base64 (vault)
    master_private_key: str = ""        # bot MM wallet signer (optional; generated if absent)
    builder_code: str = ""              # POLYMARKET_BUILDER_CODE from Builder Profile
    state_db_path: Path = Path("state.db")
    admin_chat_id: str = ""
    operator_chat_id: str = ""            # exec-command owner; empty = admin_chat_id
    max_single_order_pusd: float = 1000.0
    quote_budget: float = 200.0
    stale_after_min: float = 15.0
    # auto-rotation MM (speed lever for low-comp new-pool windows)
    auto_mm_enabled: bool = False
    auto_rotate_interval_s: float = 300.0
    auto_top_k: int = 3
    auto_budget_per_pool: float = 50.0
    auto_total_cap_pusd: float = 0.0      # 0 = auto (auto_top_k * auto_budget_per_pool)


def _default_snapshot_path() -> Path:
    gcp = Path("/var/lib/alpha-lab/track3_dev/pm_qscore_snapshots.jsonl")
    return gcp if gcp.exists() else Path("pm_qscore_snapshots.jsonl")


def _default_state_db_path() -> Path:
    gcp = Path("/var/lib/alpha-lab/track3_dev/qscore_bot")
    return gcp / "state.db" if gcp.is_dir() else Path("state.db")


def load_config(env: Optional[Mapping[str, str]] = None) -> BotConfig:
    env = os.environ if env is None else env
    token = env.get("TG_BOT_TOKEN", "").strip()
    if not token:
        raise SystemExit(
            "TG_BOT_TOKEN missing: create the bot via @BotFather and set it in "
            "/etc/alpha-lab/pm-qscore-bot.env"
        )
    snap = env.get("PM_QSCORE_SNAPSHOTS", "").strip()
    db = env.get("BOT_STATE_DB_PATH", "").strip()
    return BotConfig(
        tg_token=token,
        snapshot_path=Path(snap) if snap else _default_snapshot_path(),
        execution_enabled=env.get("BOT_EXECUTION_ENABLED", "false").strip().lower()
        in ("1", "true", "yes"),
        nex_date=env.get("NEX_DATE", "2026-12-14").strip(),
        retreat=float(env.get("RETREAT", "0.33")),
        top_pools=int(env.get("TOP_POOLS", "4")),
        top_n=int(env.get("TOP_N", "10")),
        clob_gateway_url=env.get("CLOB_GATEWAY_URL", "").strip(),
        master_encryption_key=env.get("MASTER_ENCRYPTION_KEY", "").strip(),
        master_private_key=env.get("POLYMARKET_MASTER_PRIVATE_KEY", "").strip(),
        builder_code=env.get("POLYMARKET_BUILDER_CODE", "").strip(),
        state_db_path=Path(db) if db else _default_state_db_path(),
        admin_chat_id=env.get("TG_ADMIN_CHAT_ID", "").strip(),
        operator_chat_id=env.get("TG_OPERATOR_CHAT_ID", "").strip(),
        max_single_order_pusd=float(env.get("MAX_SINGLE_ORDER_PUSD", "1000")),
        quote_budget=float(env.get("QUOTE_BUDGET", "200")),
        stale_after_min=float(env.get("STALE_AFTER_MIN", "15")),
        auto_mm_enabled=env.get("AUTO_MM_ENABLED", "false").strip().lower()
        in ("1", "true", "yes"),
        auto_rotate_interval_s=float(env.get("AUTO_ROTATE_INTERVAL_S", "300")),
        auto_top_k=int(env.get("AUTO_TOP_K", "3")),
        auto_budget_per_pool=float(env.get("AUTO_BUDGET_PER_POOL", "50")),
        auto_total_cap_pusd=float(env.get("AUTO_TOTAL_CAP_PUSD", "0")),
    )