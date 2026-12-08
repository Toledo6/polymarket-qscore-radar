"""Track 3 Polymarket Q-Score Radar: persistent query + HTML dashboard.

Reads the JSONL snapshots written by `fetch_pm_qscore_radar.py` (cron on old-gcp)
and renders a self-contained HTML dashboard ranking eligible & affordable USDC.e
reward pools by estimated gross daily reward. This is the Builders Program attack
deliverable core (open-source tool that surfaces Q-Score sweet spots and attracts
order flow); the Telegram Bot with builder-attributed order placement is the
Phase-2 amplification, and the 14d paper-simulation engine reuses the same
load/rank core.

Pure stdlib (json, pathlib, argparse, html, collections). No network, no keys.
"""

from __future__ import annotations

import argparse
import html
import json
from pathlib import Path
from typing import Any, Dict, List


def default_path() -> Path:
    gcp = Path("/var/lib/alpha-lab/track3_dev/pm_qscore_snapshots.jsonl")
    return gcp if gcp.exists() else Path("pm_qscore_snapshots.jsonl")


def load_rows(path: Path) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    with path.open(encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def latest_ts(rows: List[Dict[str, Any]]) -> str:
    return max((str(r.get("ts", "")) for r in rows), default="")


def _payout(r: Dict[str, Any]) -> float:
    """Cliff-applied daily payout; legacy rows fall back to est_gross_daily_usd."""
    q = r.get("quote") or {}
    p = q.get("payout_daily_usd")
    if p is None:
        p = q.get("est_gross_daily_usd") or 0.0
    try:
        return float(p or 0.0)
    except (TypeError, ValueError):
        return 0.0


def rank_pools(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Eligible & affordable pools from the LATEST snapshot, ranked by cliff-applied
    payout (payout_daily_usd) descending. Legacy rows (no payout field) fall back to
    est_gross_daily_usd. Rows hitting the $1 cliff (payout 0) rank below paying pools.
    """
    if not rows:
        return []
    ts = latest_ts(rows)
    latest = [r for r in rows if r.get("ts") == ts]
    scored = [
        r for r in latest
        if r.get("flags", {}).get("eligible")
        and (r.get("quote") or {}).get("affordable")
    ]
    scored.sort(key=lambda r: -_payout(r))
    return scored


def _is_band_empty(r: Dict[str, Any]) -> bool:
    return bool((r.get("quote") or {}).get("band_empty"))


def _flag_tag(r: Dict[str, Any]) -> str:
    f = r.get("flags", {})
    tag = "OK" if f.get("eligible") else ("NEWS" if f.get("news") else "CAT48")
    if f.get("slow_info"):
        tag += "+SLOW"
    return tag


_CSS = """
:root { color-scheme: light dark; }
body { font: 14px/1.5 ui-monospace, SFMono-Regular, Menlo, monospace; margin: 24px; }
h1 { font-size: 18px; margin-bottom: 4px; }
.meta { opacity: .7; margin-bottom: 16px; }
table { border-collapse: collapse; width: 100%; }
th, td { border-bottom: 1px solid rgba(128,128,128,.3); padding: 6px 8px; text-align: left; vertical-align: top; }
th { opacity: .8; }
td.g { font-weight: 700; }
td.q { max-width: 460px; }
.m { opacity: .6; font-size: 11px; margin-top: 2px; }
.be { background: #b45309; color: #fff; border-radius: 3px; padding: 0 4px; font-size: 10px; }
.gate { background: #15803d; color: #fff; border-radius: 3px; padding: 0 4px; font-size: 10px; }
tr:hover { background: rgba(128,128,128,.08); }
.links a { color:#2563eb; text-decoration:none; }
.links a:hover { text-decoration:underline; }
"""


def render_dashboard(rows: List[Dict[str, Any]], top: int = 25) -> str:
    scored = rank_pools(rows)[:top]
    ts = latest_ts(rows) or "-"
    n_latest = len({r.get("condition_id") for r in rows if r.get("ts") == ts})
    n_cliff = sum(1 for r in scored if (r.get("quote") or {}).get("cliff"))
    n_gate = sum(1 for r in scored if (r.get("quote") or {}).get("select_gate"))
    body: List[str] = []
    for i, r in enumerate(scored, 1):
        q = r.get("quote") or {}
        comp = r.get("comp")
        comp_s = f"{float(comp):.1f}" if isinstance(comp, (int, float)) else "-"
        payout = _payout(r)
        badges = ""
        if _is_band_empty(r):
            badges += ' <span class="be">BAND-EMPTY</span>'
        if q.get("cliff"):
            badges += ' <span class="be">CLIFF</span>'
        if q.get("select_gate"):
            badges += ' <span class="gate">GATE</span>'
        book = r.get("book") or {}
        mid = book.get("mid")
        mid_s = f"{mid:.3f}" if isinstance(mid, (int, float)) else "-"
        body.append(
            "<tr>"
            f"<td>{i}</td>"
            "<td class='q'>" + html.escape(str(r.get("question", ""))) + badges
            + "<div class='m'>" + html.escape(str(r.get("market_slug", "") or ""))
            + " | " + _flag_tag(r) + "</div></td>"
            f"<td>${float(r.get('daily_rate') or 0):.0f}/d</td>"
            f"<td>{comp_s}</td>"
            f"<td>{float(q.get('est_share_pct') or 0):.2f}%</td>"
            f"<td>${float(q.get('est_gross_daily_usd') or 0):.2f}/d</td>"
            f"<td class='g'>${payout:.2f}/d</td>"
            f"<td>${float(q.get('cost_usd') or 0):.0f}</td>"
            f"<td>{mid_s}</td>"
            f"<td>{r.get('max_spread_cents', '?')}c</td>"
            f"<td>{r.get('min_size', '?')}</td>"
            "</tr>"
        )
    return (
        "<!doctype html>\n<html>\n<head>\n<meta charset='utf-8'>\n"
        "<title>Polymarket Q-Score Radar</title>\n<style>" + _CSS + "</style>\n</head>\n<body>\n"
        "<h1>Polymarket Q-Score Reward Pool Radar</h1>\n"
        f"<div class='meta'>latest snapshot {html.escape(ts)} | {n_latest} pools scanned | "
        f"{len(scored)} eligible+affordable ranked | {n_gate} pass $1.50 gate | {n_cliff} hit $1 cliff | "
        "comp-based estimator, ranked by cliff-applied payout ($200/pool, 0.33v retreat, eta 0.85)</div>\n"
        "<div class='meta links'>source + fork: "
        "<a href='https://github.com/Toledo6/polymarket-qscore-radar'>github.com/Toledo6/polymarket-qscore-radar</a>"
        " | Telegram bot: <a href='https://t.me/Qscore423_bot'>@Qscore423_bot</a></div>\n"
        "<table>\n<thead><tr><th>#</th><th>Market</th><th>Rate</th><th>comp</th><th>Share</th>"
        "<th>Gross/d</th><th>Payout/d</th><th>Cost</th><th>Mid</th><th>v</th><th>minSz</th></tr></thead>\n<tbody>\n"
        + "\n".join(body) +
        "\n</tbody>\n</table>\n</body>\n</html>\n"
    )


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Q-Score radar dashboard from accumulated snapshots")
    ap.add_argument("--path", default=None, help="snapshot JSONL path (default: GCP path if present, else ./)")
    ap.add_argument("--top", type=int, default=25, help="max rows in dashboard")
    ap.add_argument("--out", default=None, help="output HTML path (default: ./pm_qscore_radar_dashboard.html)")
    args = ap.parse_args(argv)
    if args.path is None:
        args.path = str(default_path())
    if args.out is None:
        args.out = "pm_qscore_radar_dashboard.html"
    return args


def main(argv=None) -> int:
    args = parse_args(argv)
    path = Path(args.path)
    if not path.exists():
        print(f"ERROR: no snapshot file at {path}", flush=True)
        return 1
    rows = load_rows(path)
    if not rows:
        print(f"ERROR: empty snapshot file {path}", flush=True)
        return 1
    html_doc = render_dashboard(rows, args.top)
    out = Path(args.out)
    out.write_text(html_doc, encoding="utf-8")
    scored = rank_pools(rows)
    print(f"dashboard: {out} ({len(rows)} rows, latest {latest_ts(rows)}, {len(scored)} ranked)")
    for r in scored[:5]:
        q = r["quote"]
        print(f"  ${q['est_gross_daily_usd']:>6.2f}/d share {q['est_share_pct']:>5.2f}% "
              f"cost ${q['cost_usd']:>4.0f}  {r['question'][:60]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())