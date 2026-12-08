"""Telegram command handlers.

Info layer (Phase 1): /start /top /pool /quote /sim + inline mode.
Execution layer (Phase 2, gated by BOT_EXECUTION_ENABLED): /wallet /qquote
(confirm card, 30s TTL) /buy /orders /cancel /alerts. CLOB writes egress via
the aws-hk gateway; secrets/audit live in wallet_vault (SQLite + AES-GCM).

Per-user rate limit (default 3s) via context.bot_data; PTB logs per-update
exceptions so one bad update never kills the poller.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InlineQueryResultArticle,
    InputTextMessageContent,
    Update,
)
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

import config as bot_config
import formatting as fmt
import quote_engine as qe
from sim_stream import latest_rows as stream_latest
from sim_stream import rows_for_pools
from snapshot_store import SnapshotStore

log = logging.getLogger(__name__)

HELP = (
    "<b>Polymarket Q-Score Radar Bot</b>\n"
    "<b>Info layer</b>\n"
    "/top [n] - top pools by cliff-applied payout ($1/UTC-day cliff applied)\n"
    "/pool &lt;slug|#rank&gt; - pool detail + quote breakdown\n"
    "/quote &lt;slug|#rank&gt; [budget] [retreat] - live re-estimate\n"
    "/sim - paper simulation over accumulated snapshots (NEX-split Sharpe)\n"
    "Inline mode: @bot + query filters pools\n"
    "<b>Execution layer</b> (aws-hk gateway, builder-attributed postOnly)\n"
    "/wallet - deposit wallet / session key / balance status\n"
    "/qquote &lt;slug|#rank&gt; [size] - two-sided Q-Score quote (confirm card)\n"
    "/buy &lt;slug|#rank&gt; &lt;pUSD&gt; - FAK market buy\n"
    "/orders - open orders + scoring status\n"
    "/cancel [all|#id] - cancel orders\n"
    "/alerts - snapshot staleness + builder trades reconciliation\n"
    "/myid - your Telegram user/chat id (for admin alerts)"
)

EXEC_COMMANDS = ("wallet", "qquote", "buy", "orders", "cancel", "alerts")
CONFIRM_TTL_S = 30.0


def _cfg(ctx: ContextTypes.DEFAULT_TYPE) -> bot_config.BotConfig:
    return ctx.bot_data["cfg"]


def _store(ctx: ContextTypes.DEFAULT_TYPE) -> SnapshotStore:
    return ctx.bot_data["store"]


def _vault(ctx: ContextTypes.DEFAULT_TYPE):
    from wallet_vault import Vault

    v = ctx.bot_data.get("_vault")
    if v is None:
        cfg = _cfg(ctx)
        v = Vault(cfg.state_db_path, cfg.master_encryption_key)
        ctx.bot_data["_vault"] = v
    return v


async def _stack(ctx: ContextTypes.DEFAULT_TYPE):
    """Lazy, lock-guarded execution stack (idempotent key reuse via vault)."""
    st = ctx.bot_data.get("_stack")
    if st is not None:
        return st
    lock: asyncio.Lock = ctx.bot_data.setdefault("_stack_lock", asyncio.Lock())
    async with lock:
        st = ctx.bot_data.get("_stack")
        if st is None:
            from execution import ensure_stack

            st = await ensure_stack(_cfg(ctx), _vault(ctx))
            ctx.bot_data["_stack"] = st
            log.info("execution stack ready: wallet=%s gateway=%s", st.deposit_wallet, st.using_gateway)
    return st


def _exec_gate(ctx: ContextTypes.DEFAULT_TYPE, update: Update) -> Optional[str]:
    """None when execution is available FOR THIS CHAT, else the user-facing reason.

    Private execution entries default-deny: only the operator chat (TG_OPERATOR_CHAT_ID,
    falling back to TG_ADMIN_CHAT_ID) may place/cancel (astra #1).
    """
    cfg = _cfg(ctx)
    if not cfg.execution_enabled:
        return "execution layer disabled (BOT_EXECUTION_ENABLED=false; Phase 2 lands on the aws-hk gateway)"
    if not cfg.master_encryption_key:
        return "MASTER_ENCRYPTION_KEY missing in env (vault cannot seal session/builder keys)"
    operator = cfg.operator_chat_id or cfg.admin_chat_id
    if operator and str(update.effective_chat.id) != operator:
        return "operator-only command (TG_OPERATOR_CHAT_ID / TG_ADMIN_CHAT_ID)"
    return None


def _rate_limited(ctx: ContextTypes.DEFAULT_TYPE, user_id: int) -> bool:
    cd: Dict[int, float] = ctx.bot_data.setdefault("_cooldown", {})
    now = time.monotonic()
    if now - cd.get(user_id, 0.0) < _cfg(ctx).rate_limit_s:
        return True
    cd[user_id] = now
    return False


def _find_pool(ctx: ContextTypes.DEFAULT_TYPE, token: str) -> Optional[Dict[str, Any]]:
    """Resolve a /pool|/quote|/qquote token: rank number (N or #N) or slug/cid prefix."""
    rows = _store(ctx).latest_rows()
    tok = token.strip().lstrip("#")
    if tok.isdigit():
        ranked = qe.rank_pools(rows)
        idx = int(tok) - 1
        return ranked[idx] if 0 <= idx < len(ranked) else None
    for r in rows:
        if str(r.get("market_slug", "")) == token or str(r.get("condition_id", "")).startswith(token):
            return r
    return None


def _parse_float(args: List[str], idx: int, default: float) -> float:
    if idx < len(args):
        try:
            return float(args[idx])
        except ValueError:
            pass
    return default


def esc(s: Any) -> str:
    # telegram 22.x: telegram.utils.helpers is gone; telegram.helpers.escape is the
    # HTML escaper (signature escape(s, quote=True)).
    from telegram.helpers import escape

    return escape(str(s))


def _num_or(x: Any, fmt_str: str = "{:.2f}") -> str:
    try:
        return fmt_str.format(float(x))
    except (TypeError, ValueError):
        return "-"


# --------------------------------------------------------------------------
# Info layer
# --------------------------------------------------------------------------


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(HELP, parse_mode=ParseMode.HTML)


async def cmd_top(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if _rate_limited(context, update.effective_user.id):
        return
    top_n = _cfg(context).top_n
    if context.args:
        try:
            top_n = max(1, min(25, int(context.args[0])))
        except ValueError:
            pass
    rows = _store(context).latest_rows()
    if not rows:
        await update.message.reply_text("no snapshot yet (cron writes every 5 min)")
        return
    stale = fmt.stale_badge(rows, max_age_min=_cfg(context).stale_after_min)
    await update.message.reply_text(
        fmt.top_message(rows, top_n, stale=stale), parse_mode=ParseMode.HTML
    )


async def cmd_pool(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if _rate_limited(context, update.effective_user.id):
        return
    if not context.args:
        await update.message.reply_text("usage: /pool &lt;slug|#rank&gt;", parse_mode=ParseMode.HTML)
        return
    r = _find_pool(context, context.args[0])
    if r is None:
        await update.message.reply_text(f"pool not found: {esc(context.args[0])}")
        return
    await update.message.reply_text(fmt.detail_message(r), parse_mode=ParseMode.HTML)


async def cmd_quote(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if _rate_limited(context, update.effective_user.id):
        return
    if not context.args:
        await update.message.reply_text("usage: /quote &lt;slug|#rank&gt; [budget] [retreat]",
                                        parse_mode=ParseMode.HTML)
        return
    r = _find_pool(context, context.args[0])
    if r is None:
        await update.message.reply_text(f"pool not found: {esc(context.args[0])}")
        return
    budget = _parse_float(context.args, 1, 200.0)
    retreat = _parse_float(context.args, 2, _cfg(context).retreat)
    await update.message.reply_text(fmt.quote_message(r, budget, retreat),
                                    parse_mode=ParseMode.HTML)


async def cmd_sim(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if _rate_limited(context, update.effective_user.id):
        return
    path = _cfg(context).snapshot_path
    if not path.exists():
        await update.message.reply_text(f"no snapshot file at {path}")
        return
    cfg = _cfg(context)
    latest = stream_latest(path)
    ranked = qe.rank_pools(latest)
    selected = {str(r["condition_id"]) for r in ranked[: cfg.top_pools]}
    if not selected:
        await update.message.reply_text("no eligible+affordable pools to simulate yet")
        return
    sim_rows = rows_for_pools(path, selected)
    # off the poller: sim over 14d snapshots is CPU-heavy (neon top-5 #4)
    result = await asyncio.to_thread(
        qe.run_simulation, sim_rows, cfg.retreat, cfg.top_pools, cfg.nex_date or None
    )
    days = len({str(r.get("ts", ""))[:10] for r in sim_rows})
    hint = f"window: {days} distinct day(s), {len(sim_rows)} rows, top {len(selected)} pools"
    await update.message.reply_text(fmt.sim_message(result, hint), parse_mode=ParseMode.HTML)


# --------------------------------------------------------------------------
# Execution layer (Phase 2)
# --------------------------------------------------------------------------


async def cmd_wallet(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    gate = _exec_gate(context, update)
    if gate:
        await update.message.reply_text(f"/wallet: {gate}")
        return
    try:
        stack = await _stack(context)
    except Exception as e:
        log.exception("stack init failed")
        await update.message.reply_text(f"/wallet: stack init failed: {esc(e)}")
        return
    from execution import closed_only, collateral_balance

    co = await closed_only(stack)
    try:
        bal = await collateral_balance(stack)
        bal_s = f"{int(bal.balance) / 1e6:.2f} pUSD"
    except Exception as e:
        bal_s = f"balance query failed: {e}"
    await update.message.reply_text(
        "<b>wallet status</b>\n"
        f"master: <code>{esc(stack.master_address)}</code>\n"
        f"deposit wallet: <code>{esc(stack.deposit_wallet)}</code>\n"
        f"session key valid until: {esc(stack.session_valid_until or '?')}\n"
        f"builder code: {esc(stack.builder_code or '(none - unattributed)')}\n"
        f"gateway: {'yes (' + esc(stack.env._config.clob_url) + ')' if stack.using_gateway else 'direct'}\n"
        f"closed-only mode: {co}\n"
        f"collateral: {esc(bal_s)}\n"
        + ("\nnotes:\n" + "\n".join(f"- {esc(n)}" for n in stack.notes) if stack.notes else ""),
        parse_mode=ParseMode.HTML,
    )


async def cmd_qquote(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    gate = _exec_gate(context, update)
    if gate:
        await update.message.reply_text(f"/qquote: {gate}")
        return
    if _rate_limited(context, update.effective_user.id):
        return
    if not context.args:
        await update.message.reply_text("usage: /qquote &lt;slug|#rank&gt; [size]", parse_mode=ParseMode.HTML)
        return
    row = _find_pool(context, context.args[0])
    if row is None:
        await update.message.reply_text(f"pool not found: {esc(context.args[0])}")
        return
    size_override: Optional[int] = None
    if len(context.args) > 1:
        try:
            size_override = int(context.args[1])
        except ValueError:
            pass
    from execution import format_plan, plan_two_sided_quote

    try:
        stack = await _stack(context)
        book = await stack.public_client.get_order_book(token_id=row.get("yes_token"))
        plan = plan_two_sided_quote(
            row,
            book,
            retreat=_cfg(context).retreat,
            budget=_cfg(context).quote_budget,
            size_override=size_override,
            market=None,
        )
    except Exception as e:
        log.exception("qquote plan failed")
        await update.message.reply_text(f"/qquote: {esc(e)}")
        return
    if plan is None:
        await update.message.reply_text(
            "cannot plan quote (missing yes/no token in snapshot row, v/minSize/rate <= 0, "
            "or no mid). Re-run /top after the next cron tick (v2.1 rows carry token ids)."
        )
        return
    cfg = _cfg(context)
    if plan.total_cost > cfg.max_single_order_pusd:
        await update.message.reply_text(
            f"risk gate: total cost ${plan.total_cost:.2f} > MAX_SINGLE_ORDER_PUSD "
            f"${cfg.max_single_order_pusd:.0f} (pass a smaller size to /qquote)"
        )
        return
    nonce = uuid.uuid4().hex[:8]
    confirms: Dict[str, Dict[str, Any]] = context.bot_data.setdefault("_confirms", {})
    confirms[nonce] = {
        "plan": plan,
        "ts": time.monotonic(),
        "user": update.effective_user.id,
        "chat_id": update.effective_chat.id,
        "message_id": None,
    }
    kb = InlineKeyboardMarkup([[
        InlineKeyboardButton("Confirm", callback_data=f"q:{nonce}"),
        InlineKeyboardButton("Cancel", callback_data=f"c:{nonce}"),
    ]])
    msg = await update.message.reply_text(
        "<b>Two-sided Q-Score quote</b>\n" + esc(format_plan(plan))
        + f"\n\nconfirm within {int(CONFIRM_TTL_S)}s",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )
    confirms[nonce]["message_id"] = msg.message_id


async def confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    data = query.data or ""
    kind, _, nonce = data.partition(":")
    confirms: Dict[str, Dict[str, Any]] = context.bot_data.get("_confirms", {})
    # consume once: a replayed callback on the same card cannot place twice (astra #1)
    conf = confirms.pop(nonce, None)
    if conf is None or (time.monotonic() - conf["ts"]) > CONFIRM_TTL_S:
        await query.answer("expired")
        await query.edit_message_text("confirm expired (30s TTL) - re-run /qquote")
        return
    if kind == "c":
        await query.answer("cancelled")
        await query.edit_message_text("quote cancelled")
        return
    if query.from_user.id != conf["user"] or query.message.message_id != conf["message_id"]:
        await query.answer("not your card")
        return
    await query.answer()
    from execution import (
        audit_pair,
        classify_order_response,
        place_two_sided,
        scoring_status,
    )

    plan = conf["plan"]
    ts = datetime.now(timezone.utc).isoformat()
    try:
        stack = await _stack(context)
        results = await place_two_sided(stack, plan)
        audit_pair(_vault(context), ts, plan, results, tg_user_id=conf["user"])
    except Exception as e:
        log.exception("qquote placement failed")
        await query.edit_message_text(f"placement failed: {esc(e)}")
        return
    lines = ["<b>quote placed</b>", esc(fmt_pool_results(plan, results))]
    ids = [
        r[2].order_id for r in results
        if classify_order_response(r[2])[0] == "ACCEPTED"
    ]
    if ids:
        try:
            scoring = await scoring_status(stack, ids)
            lines.append("scoring: " + ", ".join(
                f"{oid[:10]}..={'YES' if s else 'no'}" for oid, s in zip(ids, scoring)
            ))
        except Exception as e:
            lines.append(f"scoring check failed: {esc(e)}")
    await query.edit_message_text("\n".join(lines), parse_mode=ParseMode.HTML)


def fmt_pool_results(plan, results) -> str:
    from execution import classify_order_response

    out = []
    for side, price, resp in results:
        kind, detail = classify_order_response(resp)
        out.append(f"BUY {side} @ {price} x{plan.size}: {kind}" + (f" ({detail})" if kind != "ACCEPTED" else f" id={detail[:12]}"))
    return "\n".join(out)


async def cmd_orders(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    gate = _exec_gate(context, update)
    if gate:
        await update.message.reply_text(f"/orders: {gate}")
        return
    from execution import list_open_orders, scoring_status

    try:
        stack = await _stack(context)
        orders = await list_open_orders(stack)
    except Exception as e:
        await update.message.reply_text(f"/orders: {esc(e)}")
        return
    if not orders:
        await update.message.reply_text("no open orders")
        return
    shown = orders[:10]
    ids = [str(o.id) for o in shown]
    scoring = await scoring_status(stack, ids)
    lines = [f"<b>{len(orders)} open order(s)</b>"]
    for o, s in zip(shown, scoring):
        lines.append(
            f"{esc(str(o.side))} {esc(str(o.outcome))} @ {o.price} "
            f"matched {o.size_matched}/{o.original_size} | scoring={'YES' if s else 'no'}"
        )
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    gate = _exec_gate(context, update)
    if gate:
        await update.message.reply_text(f"/cancel: {gate}")
        return
    from execution import cancel_orders

    ids: Optional[List[str]] = None
    if context.args and context.args[0].lower() != "all":
        ids = [a.lstrip("#") for a in context.args]
    try:
        stack = await _stack(context)
        resp = await cancel_orders(stack, ids)
    except Exception as e:
        await update.message.reply_text(f"/cancel: {esc(e)}")
        return
    nc = getattr(resp, "not_canceled", {}) or {}
    await update.message.reply_text(
        f"cancel: {len(getattr(resp, 'canceled', ()) or ())} ok"
        + (f", {len(nc)} not canceled: {esc(dict(list(nc.items())[:3]))}" if nc else "")
    )


async def cmd_buy(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    gate = _exec_gate(context, update)
    if gate:
        await update.message.reply_text(f"/buy: {gate}")
        return
    if not context.args or len(context.args) < 2:
        await update.message.reply_text("usage: /buy &lt;slug|#rank&gt; &lt;pUSD amount&gt;", parse_mode=ParseMode.HTML)
        return
    row = _find_pool(context, context.args[0])
    if row is None:
        await update.message.reply_text(f"pool not found: {esc(context.args[0])}")
        return
    try:
        amount = float(context.args[1])
    except ValueError:
        await update.message.reply_text("amount must be a number (pUSD)")
        return
    if amount > _cfg(context).max_single_order_pusd:
        await update.message.reply_text(
            f"risk gate: {amount} pUSD > MAX_SINGLE_ORDER_PUSD "
            f"{_cfg(context).max_single_order_pusd:.0f}"
        )
        return
    from execution import classify_order_response

    try:
        stack = await _stack(context)
        resp = await stack.session_client.place_market_order(
            token_id=row.get("yes_token"),
            side="BUY",
            amount=amount,
            order_type="FAK",
            builder_code=stack.builder_code or None,
        )
        kind, detail = classify_order_response(resp)
        _vault(context).audit_order(
            datetime.now(timezone.utc).isoformat(),
            tg_user_id=update.effective_user.id,
            order_id=detail if kind == "ACCEPTED" else None,
            token_id=row.get("yes_token"),
            side="BUY",
            price=None,
            size=str(amount),
            status=kind,
            message=None if kind == "ACCEPTED" else detail,
        )
        await update.message.reply_text(f"BUY {amount} pUSD YES: {kind}" + (f" ({esc(detail)})" if kind != "ACCEPTED" else f" id={detail[:12]}"))
    except Exception as e:
        await update.message.reply_text(f"/buy: {esc(e)}")


async def cmd_alerts(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    rows = _store(context).latest_rows()
    from execution import builder_trades, snapshot_age_minutes

    age = snapshot_age_minutes(rows)
    age_s = f"{age:.0f}m" if age is not None else "n/a"
    lines = [f"<b>alerts</b>", f"snapshot age: {esc(age_s)}" + (" (STALE)" if age is not None and age > _cfg(context).stale_after_min else "")]
    gate = _exec_gate(context, update)
    if gate:
        lines.append(f"reconciliation: {esc(gate)}")
    else:
        cfg = _cfg(context)
        try:
            stack = await _stack(context)
            if stack.builder_code:
                trades = await builder_trades(stack, stack.builder_code)
                vault = _vault(context)
                new = vault.record_builder_trades(
                    datetime.now(timezone.utc).isoformat(),
                    [
                        {
                            "id": t.id, "condition_id": str(t.condition_id),
                            "asset_id": str(t.asset_id), "side": t.side,
                            "price": str(t.price), "size": str(t.size),
                            "size_usdc": str(t.size_usdc), "fee_usdc": str(t.fee_usdc),
                            "status": t.status, "outcome": t.outcome,
                            "matched_at": str(t.matched_at),
                        }
                        for t in trades
                    ],
                )
                summary = vault.builder_trades_summary()
                lines.append(
                    f"builder trades: {summary['count']} recorded "
                    f"(${summary['size_usdc']:.2f} notional, last {esc(str(summary['last_recorded']))}); "
                    f"+{new} new this run"
                )
            else:
                lines.append("builder trades: no POLYMARKET_BUILDER_CODE configured")
        except Exception as e:
            log.exception("alerts reconciliation failed")
            lines.append(f"reconciliation failed: {esc(e)}")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


async def cmd_exec_stub(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cmd = update.message.text.split()[0].lstrip("/")
    await update.message.reply_text(
        f"/{cmd}: {esc(_exec_gate(context, update) or 'not implemented yet')}"
    )


async def cmd_myid(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    chat = update.effective_chat
    await update.message.reply_text(
        f"your user id: <code>{user.id}</code>\n"
        f"chat id: <code>{chat.id}</code>\n"
        f"(send these to the operator to set TG_ADMIN_CHAT_ID for alerts)",
        parse_mode=ParseMode.HTML,
    )


async def inline_query(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = (update.inline_query.query or "").strip().lower()
    rows = _store(context).latest_rows()
    ranked = qe.rank_pools(rows)
    if query:
        ranked = [r for r in ranked if query in str(r.get("question", "")).lower()]
    results: List[InlineQueryResultArticle] = []
    for i, r in enumerate(ranked[:5], 1):
        q = r.get("quote") or {}
        results.append(
            InlineQueryResultArticle(
                id=f"{i}-{r.get('condition_id', '')[:12]}",
                title=str(r.get("question", ""))[:64],
                description=(
                    f"${qe.payout(r):.2f}/d | comp {_num_or(r.get('comp'), '{:.1f}')} | "
                    f"share {_num_or(q.get('est_share_pct'))}%"
                )[:120],
                input_message_content=InputTextMessageContent(
                    fmt.pool_line(i, r), parse_mode=ParseMode.HTML
                ),
            )
        )
    await update.inline_query.answer(results, cache_time=60)