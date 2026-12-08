"""Track 3 Polymarket Q-Score paper-simulation engine (Mark-out join).

Consumes the cron snapshots (`pm_qscore_snapshots.jsonl`) and simulates, per pool,
a retreated two-sided quote (bid = mid - retreat*v, ask = mid + retreat*v, minSz
shares per side) over the snapshot window:

1. Fill detection (passive cross approximation): our bid fills if a LATER snapshot's
   best_ask <= our bid; our ask fills if best_bid >= our ask. Intra-window crosses
   between snapshots are missed by design (5-min sampling).
2. Mark-out: after a fill at price p, mark to the later snapshot's mid; bid-fill PnL
   = (mid_x - p) * minSz, ask-fill PnL = (p - mid_x) * minSz. Negative = toxic flow.
3. Reward accrual: the snapshot's `est_gross_daily_usd` * elapsed days, credited for
   every active period (rewards are earned for quoting in-band, independent of fills).
4. Net = rewards - mark-out losses, per pool and portfolio (top-N eligible+affordable
   pools by latest est gross daily). Portfolio daily-net series -> net Sharpe, the
   Stage 0 -> 1 gate (>= 1.5).

Reuses load_rows / rank_pools / default_path from fetch_pm_qscore_radar_report.
Pure stdlib. Run on GCP once >= 14 days of snapshots have accumulated.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

_COLLECTOR_DIR = Path(__file__).resolve().parent
if str(_COLLECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(_COLLECTOR_DIR))

from fetch_pm_qscore_radar_report import (  # noqa: E402
    default_path,
    load_rows,
    rank_pools,
)


def _parse_ts(ts: str) -> datetime:
    return datetime.fromisoformat(str(ts).replace("Z", "+00:00"))


def group_by_pool(rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    g: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        cid = r.get("condition_id")
        if cid:
            g[cid].append(r)
    for cid in g:
        g[cid].sort(key=lambda r: str(r.get("ts", "")))
    return dict(g)


def simulate_pool(
    rows: List[Dict[str, Any]],
    retreat: float,
    selected: Optional[Dict[str, Set[str]]] = None,
) -> Dict[str, Any]:
    """Simulate a retreated two-sided quote across consecutive snapshots of one pool.

    `selected` (astra #6): ts -> condition_id set chosen at that point in time; only
    periods where the pool was actually selected accrue. Mark-out losses are booked at
    the ACTUAL quoted share count (row quote shares_per_side), not min_size, so sim
    accounting matches the live planner.
    """
    fills_bid = fills_ask = 0
    markout_pnl = 0.0
    rewards = 0.0
    periods = 0
    period_nets: Dict[str, float] = {}
    for i in range(len(rows) - 1):
        T, Tx = rows[i], rows[i + 1]
        if selected is not None:
            cid_i = str(T.get("condition_id") or "")
            if cid_i not in selected.get(str(T.get("ts", "")), set()):
                continue
        bookT = T.get("book") or {}
        mid = bookT.get("mid")
        v = T.get("max_spread_cents") or 0
        ms = T.get("min_size") or 0
        if mid is None or v <= 0 or ms <= 0:
            continue
        try:
            dt = (_parse_ts(Tx["ts"]) - _parse_ts(T["ts"])).total_seconds() / 86400.0
        except (KeyError, ValueError):
            continue
        if dt <= 0:
            continue
        bid = mid - retreat * v / 100.0
        ask = mid + retreat * v / 100.0
        bookX = Tx.get("book") or {}
        midx = bookX.get("mid")
        qt = T.get("quote") or {}
        # v2 radar rows carry payout_daily_usd ($1 cliff applied); legacy rows fall back.
        reward_daily = qt.get("payout_daily_usd")
        if reward_daily is None:
            reward_daily = qt.get("est_gross_daily_usd") or 0.0
        reward = float(reward_daily or 0.0) * dt
        qsz = int(qt.get("shares_per_side") or ms)
        # Mid-based fill detection (v2 rows carry book.mid only, not best_bid/best_ask):
        # bid fills if the later mid drops to/below our retreated bid; ask fills if it
        # rises to/above our retreated ask. Lower-bound proxy (misses intra-window sweeps).
        mo = 0.0
        if midx is not None:
            midx = float(midx)
            if midx <= bid:
                fills_bid += 1
                mo += (midx - bid) * qsz
            if midx >= ask:
                fills_ask += 1
                mo += (ask - midx) * qsz
        markout_pnl += mo
        rewards += reward
        periods += 1
        period_nets[T["ts"]] = period_nets.get(T["ts"], 0.0) + (reward + mo)
    return {
        "condition_id": rows[0].get("condition_id"),
        "question": rows[0].get("question"),
        "periods": periods,
        "fills_bid": fills_bid,
        "fills_ask": fills_ask,
        "markout_pnl": round(markout_pnl, 4),
        "rewards": round(rewards, 4),
        "net": round(rewards + markout_pnl, 4),
        "period_nets": period_nets,
    }


def _sharpe(values: List[float]) -> Optional[float]:
    if len(values) < 2:
        return None
    mean = statistics.fmean(values)
    sd = statistics.stdev(values)
    if sd <= 0:
        return None
    return mean / sd * (365.0 ** 0.5)


def run_simulation(
    rows: List[Dict[str, Any]],
    retreat: float = 0.30,
    top_pools: int = 4,
    nex_date: Optional[str] = None,
) -> Dict[str, Any]:
    pools = group_by_pool(rows)
    # point-in-time rotation (astra #6): at every snapshot ts, rank THAT snapshot's
    # rows and select top-N; a pool only accrues periods where it was selected then.
    by_ts: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_ts[str(r.get("ts", ""))].append(r)
    selected: Dict[str, Set[str]] = {
        ts: {str(r["condition_id"]) for r in rank_pools(snap)[:top_pools]}
        for ts, snap in by_ts.items()
    }
    results = [
        res
        for res in (simulate_pool(prows, retreat, selected=selected) for prows in pools.values())
        if res["periods"] > 0
    ]
    portfolio_period: Dict[str, float] = defaultdict(float)
    for res in results:
        for ts, net in res["period_nets"].items():
            portfolio_period[ts] += net
    daily: Dict[str, float] = defaultdict(float)
    for ts, net in portfolio_period.items():
        daily[str(ts)[:10]] += net
    daily_net = [daily[d] for d in sorted(daily)]
    sharpe = _sharpe(daily_net)
    result: Dict[str, Any] = {
        "role": "sanity",  # primary gate = live deviation <25%, not this Sharpe (astra #6)
        "selected_pools": len(results),
        "pools": results,
        "portfolio_net": round(sum(r["net"] for r in results), 4),
        "daily_net": {d: round(v, 4) for d, v in sorted(daily.items())},
        "sharpe": round(sharpe, 3) if sharpe is not None else None,
        "gate_pass": bool(sharpe is not None and sharpe >= 1.5),
    }
    if nex_date:
        # NEX (Rust engine, AWS London) flips on ~2026-12-14: split the daily-net
        # series pre/post so old-engine data does not overstate new-engine Sharpe.
        pre = [daily[d] for d in sorted(daily) if d < nex_date]
        post = [daily[d] for d in sorted(daily) if d >= nex_date]
        def _r(v):
            return round(v, 3) if v is not None else None
        result["nex_split"] = {
            "nex_date": nex_date,
            "pre": {"days": len(pre), "net": round(sum(pre), 4), "sharpe": _r(_sharpe(pre))},
            "post": {"days": len(post), "net": round(sum(post), 4), "sharpe": _r(_sharpe(post))},
        }
    return result


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Q-Score paper-simulation (Mark-out join) over cron snapshots")
    ap.add_argument("--path", default=None, help="snapshot JSONL path")
    ap.add_argument("--retreat", type=float, default=0.33, help="retreat factor s = retreat * max_spread (0.33 = equilibrium)")
    ap.add_argument("--top-pools", type=int, default=4, help="portfolio size (top-N eligible+affordable pools)")
    ap.add_argument("--nex-date", default="2026-12-14", help="NEX Rust-engine flip date; split Sharpe pre/post (empty to disable)")
    ap.add_argument("--json", default=None, help="optional JSON result output path")
    args = ap.parse_args(argv)
    path = Path(args.path) if args.path else default_path()
    if not path.exists():
        print(f"ERROR: no snapshot file at {path}", flush=True)
        return 1
    rows = load_rows(path)
    if not rows:
        print(f"ERROR: empty snapshot file {path}", flush=True)
        return 1
    result = run_simulation(rows, args.retreat, args.top_pools, args.nex_date or None)
    print(f"sim: {len(rows)} rows -> {result['selected_pools']} pools selected, "
          f"{sum(r['periods'] for r in result['pools'])} periods simulated")
    for r in sorted(result["pools"], key=lambda x: -x["net"]):
        print(f"  net {r['net']:>8.4f}  fills(b/a) {r['fills_bid']}/{r['fills_ask']}  "
              f"markout {r['markout_pnl']:>8.4f}  rewards {r['rewards']:>7.4f}  {str(r['question'])[:48]}")
    print(f"portfolio_net {result['portfolio_net']}  daily_net {result['daily_net']}")
    print(f"net Sharpe {result['sharpe']}  gate(>=1.5) {'PASS' if result['gate_pass'] else 'PENDING/FAIL'}")
    if result.get("nex_split"):
        ns = result["nex_split"]
        print(f"NEX split @{ns['nex_date']}: pre {ns['pre']} | post {ns['post']}")
    if args.json:
        Path(args.json).write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())