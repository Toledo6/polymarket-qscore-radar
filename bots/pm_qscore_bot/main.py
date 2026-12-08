"""Entry point: Long-Polling Application (Phase 1 info layer).

GCP: /var/lib/alpha-lab/track3_dev/qscore_bot/.venv/bin/python main.py
systemd: pm-qscore-bot.service (MemoryMax=256M, CPUQuota=40%, Restart=on-failure).
Acceptance: /top < 300ms, 48h RSS < 150MB, 0 uncaught exceptions (PTB logs
per-update errors; the poller survives any single bad update).
"""

from __future__ import annotations

import logging

from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    InlineQueryHandler,
)

import config as bot_config
import handlers
import quote_engine as qe
from snapshot_store import SnapshotStore

log = logging.getLogger(__name__)


async def _auto_mm_post_init(app: Application) -> None:
    """Start the auto-rotation MM loop after initialize (AUTO_MM_ENABLED)."""
    import asyncio

    from auto_mm import AutoMM
    from wallet_vault import Vault

    cfg = app.bot_data.get("cfg")
    if cfg is None or not cfg.auto_mm_enabled:
        return
    vault = Vault(cfg.state_db_path, cfg.master_encryption_key)

    async def stack_getter():
        return await handlers._stack(app)

    task = asyncio.create_task(
        AutoMM(cfg, app.bot_data["store"], vault, stack_getter).run()
    )
    app.bot_data["_auto_mm_task"] = task
    log.info("auto-mm loop started: top_k=%d interval=%ss budget=%.0f/pool",
             cfg.auto_top_k, cfg.auto_rotate_interval_s, cfg.auto_budget_per_pool)


def build_application(cfg: bot_config.BotConfig) -> Application:
    app = Application.builder().token(cfg.tg_token).build()
    app.bot_data["cfg"] = cfg
    app.bot_data["store"] = SnapshotStore(cfg.snapshot_path)
    app.post_init = _auto_mm_post_init
    app.add_handler(CommandHandler("start", handlers.cmd_start))
    app.add_handler(CommandHandler("top", handlers.cmd_top))
    app.add_handler(CommandHandler("pool", handlers.cmd_pool))
    app.add_handler(CommandHandler("quote", handlers.cmd_quote))
    app.add_handler(CommandHandler("sim", handlers.cmd_sim))
    app.add_handler(CommandHandler("wallet", handlers.cmd_wallet))
    app.add_handler(CommandHandler("qquote", handlers.cmd_qquote))
    app.add_handler(CommandHandler("buy", handlers.cmd_buy))
    app.add_handler(CommandHandler("orders", handlers.cmd_orders))
    app.add_handler(CommandHandler("cancel", handlers.cmd_cancel))
    app.add_handler(CommandHandler("alerts", handlers.cmd_alerts))
    app.add_handler(CommandHandler("myid", handlers.cmd_myid))
    app.add_handler(CallbackQueryHandler(handlers.confirm_callback))
    app.add_handler(InlineQueryHandler(handlers.inline_query))
    return app


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    cfg = bot_config.load_config()
    app = build_application(cfg)
    log.info(
        "qscore bot: snapshot=%s radar=%s exec=%s retreat=%s nex=%s",
        cfg.snapshot_path, qe.RADAR_DIR, cfg.execution_enabled, cfg.retreat, cfg.nex_date,
    )
    app.run_polling()


if __name__ == "__main__":
    main()