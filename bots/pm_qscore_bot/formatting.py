"""Pure Telegram HTML formatting for the bot. No telegram import, no network:
unit-testable with synthetic snapshot rows. All numbers/fields come from the
v2 radar snapshot schema (quote.payout_daily_usd, comp, flags, book.mid).
"""

from __future__ import annotations

import html
from typing import Any, Dict, List, Optional

import quote_engine as qe


def esc(s: Any) -> str:
    return html.escape(str(s))


def _num(x: Any, fmt: str = "{:.2f}", default: str = "-") -> str:
    try:
        return fmt.format(float(x))
    except (TypeError, ValueError):
        return default


def badges(r: Dict[str, Any]) -> str:
    f = r.get("flags") or {}
    q = r.get("quote") or {}
    tags: List[str] = []
    if f.get("news"):
        tags.append("NEWS")
    if f.get("catalyst_7d"):
        tags.append("CAT7")
    if f.get("catalyst_14d_macro"):
        tags.append("MAC14")
    if f.get("slow_info"):
        tags.append("SLOW")
    if f.get("new_pool"):
        tags.append("NEW")
    if q.get("cliff"):
        tags.append("CLIFF")
    if q.get("select_gate"):
        tags.append("GATE")
    return " ".join(tags)


def pool_line(rank: int, r: Dict[str, Any]) -> str:
    q = r.get("quote") or {}
    p = qe.payout(r)
    comp = r.get("comp")
    comp_s = _num(comp, "{:.1f}")
    return (
        f"{rank}. <b>{esc(str(r.get('question', ''))[:64])}</b>\n"
        f"    payout <b>${p:.2f}/d</b> | rate ${_num(r.get('daily_rate'), '{:.0f}')}/d | "
        f"comp {comp_s} | share {_num(q.get('est_share_pct'))}% | cost ${_num(q.get('cost_usd'), '{:.0f}')}\n"
        f"    v={_num(r.get('max_spread_cents'), '{:.1f}')}c minSz={esc(r.get('min_size', '?'))} "
        f"mid={_num((r.get('book') or {}).get('mid'), '{:.3f}')} {badges(r)}"
    ).rstrip()


def stale_badge(
    rows: List[Dict[str, Any]],
    now: Optional[Any] = None,
    max_age_min: float = 15.0,
) -> str:
    """[STALE: Xm ago] when the newest snapshot ts is older than max_age_min."""
    from datetime import datetime, timezone

    ts = qe.latest_ts(rows)
    if not ts:
        return ""
    try:
        t = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except ValueError:
        return ""
    now = now or datetime.now(timezone.utc)
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    age_min = (now - t).total_seconds() / 60.0
    if age_min <= max_age_min:
        return ""
    return f"[STALE: {int(age_min)}m ago]"


def top_message(
    rows: List[Dict[str, Any]], top_n: int = 10, *, stale: str = ""
) -> str:
    ranked = qe.rank_pools(rows)
    ts = qe.latest_ts(rows) or "-"
    n_gate = sum(1 for r in ranked if (r.get("quote") or {}).get("select_gate"))
    head = [
        "<b>Q-Score pools by cliff-applied payout</b>",
        (stale + " " if stale else "")
        + f"snapshot {esc(ts)} | {len(rows)} pools | {len(ranked)} eligible+affordable | "
        f"{n_gate} pass ${qe.SELECT_GATE_USD:.2f} gate",
        "",
    ]
    if not ranked:
        head.append("<i>no eligible+affordable pools in latest snapshot</i>")
        return "\n".join(head)
    body = [pool_line(i, r) for i, r in enumerate(ranked[: max(1, top_n)], 1)]
    return "\n".join(head + body)


def detail_message(r: Dict[str, Any]) -> str:
    q = r.get("quote") or {}
    f = r.get("flags") or {}
    slug = str(r.get("market_slug") or "")
    p = qe.payout(r)
    comp = r.get("comp")
    try:
        d = float(comp) * float(r.get("daily_rate") or 0)
        d_s = _num(d, "{:.0f}")
    except (TypeError, ValueError):
        d_s = "-"
    out = [f"<b>{esc(r.get('question', ''))}</b>"]
    if slug:
        out.append(f'<a href="https://polymarket.com/market/{esc(slug)}">{esc(slug)}</a>')
    out += [
        f"rate ${_num(r.get('daily_rate'), '{:.0f}')}/d | comp {_num(comp, '{:.1f}')} | "
        f"D=comp*rate {d_s}",
        f"v={_num(r.get('max_spread_cents'), '{:.1f}')}c minSz={esc(r.get('min_size', '?'))} "
        f"mid={_num((r.get('book') or {}).get('mid'), '{:.3f}')} "
        f"vol24h=${_num(r.get('volume_24hr'), '{:,.0f}')}",
        f"flags: {badges(r) or '-'} | eligible={f.get('eligible')} "
        f"slow={f.get('slow_info')} new={f.get('new_pool')}",
        f"quote @{_num(q.get('retreat_factor'))}v retreat: offset "
        f"{_num(q.get('offset_cents'), '{:.2f}')}c, {esc(q.get('shares_per_side', '?'))} "
        f"shares/side, cost ${_num(q.get('cost_usd'), '{:.0f}')}",
        f"  Q_me={_num(q.get('q_me'), '{:.1f}')} share={_num(q.get('est_share_pct'))}% "
        f"gross=${_num(q.get('est_gross_daily_usd'))}/d payout=<b>${p:.2f}/d</b>"
        + (" <b>CLIFF</b>" if q.get("cliff") else "")
        + (" <b>GATE</b>" if q.get("select_gate") else ""),
        f"start={esc(r.get('start_date', '?'))} end={esc(str(r.get('end_date', '?'))[:10])}",
    ]
    return "\n".join(out)


def quote_message(r: Dict[str, Any], budget: float, retreat: float) -> str:
    """Live re-estimate for one pool at custom budget/retreat (same model as radar)."""
    q = qe.estimate_quote(
        float(r.get("daily_rate") or 0),
        int(r.get("min_size") or 0),
        float(r.get("max_spread_cents") or 0),
        retreat,
        r.get("comp"),
        budget,
        eta=qe.ETA_ONLINE,
    )
    p = q["payout_daily_usd"]
    return (
        f"<b>{esc(str(r.get('question', ''))[:64])}</b>\n"
        f"re-estimate: budget ${budget:.0f} | retreat {retreat:.2f}v | "
        f"comp {_num(r.get('comp'), '{:.1f}')} | rate ${_num(r.get('daily_rate'), '{:.0f}')}/d\n"
        f"  offset {q['offset_cents']:.2f}c | {q['shares_per_side']} shares/side | "
        f"cost ${q['cost_usd']:.2f} | affordable={q['affordable']}\n"
        f"  Q_me={q['q_me']:.1f} | share={q['est_share_pct']:.2f}% | "
        f"gross=${q['est_gross_daily_usd']:.2f}/d | payout=<b>${p:.2f}/d</b>"
        + (" <b>CLIFF</b>" if q["cliff"] else "")
        + (" <b>GATE</b>" if q["select_gate"] else "")
    )


def sim_message(result: Dict[str, Any], window_hint: str = "") -> str:
    out = ["<b>Q-Score paper simulation</b> (Mark-out join)"]
    if window_hint:
        out.append(esc(window_hint))
    out.append(
        f"selected {result.get('selected_pools', 0)} pools | "
        f"portfolio net ${result.get('portfolio_net', 0):.4f}"
    )
    for r in sorted(result.get("pools", []), key=lambda x: -float(x.get("net", 0))):
        out.append(
            f"  net ${float(r.get('net', 0)):.4f} | fills b/a "
            f"{r.get('fills_bid', 0)}/{r.get('fills_ask', 0)} | "
            f"markout ${float(r.get('markout_pnl', 0)):.4f} | "
            f"rewards ${float(r.get('rewards', 0)):.4f} | "
            f"{esc(str(r.get('question', ''))[:44])}"
        )
    sh = result.get("sharpe")
    sh_s = f"{sh:.3f}" if isinstance(sh, (int, float)) else "PENDING (<2 days)"
    out.append(
        f"net Sharpe {sh_s} | sanity gate(>=1.5) "
        f"{'PASS' if result.get('gate_pass') else 'PENDING/FAIL'}"
        " | primary gate: live deviation <25%"
    )
    ns = result.get("nex_split")
    if ns:
        pre, post = ns.get("pre") or {}, ns.get("post") or {}
        out.append(
            f"NEX split @{esc(ns.get('nex_date', ''))}: "
            f"pre {pre.get('days', 0)}d net ${pre.get('net', 0)} | "
            f"post {post.get('days', 0)}d net ${post.get('net', 0)}"
        )
    return "\n".join(out)