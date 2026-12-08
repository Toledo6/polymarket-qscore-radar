"""Track 3 Polymarket Q-Score Reward Pool Radar Collector (v2: comp-based).

Runs strictly on remote GCP host under `/var/lib/alpha-lab/` (NEVER on local Mac
for accumulation; local runs are authoring/smoke only).
Zero live API keys required (100% public CLOB endpoints).

v2 rewrite (2026-12-08, Gemini decay-landscape + builders-psusd findings):

1. Enumeration switched from paginated `/sampling-markets` + per-pool detail +
   `/book` to the single official sorted endpoint
   `GET /rewards/markets/multi?order_by=rate_per_day&position=DESC`. It natively
   returns `market_competitiveness` (comp), token prices (mid), `volume_24hr`,
   `rewards_config[].start_date/rate_per_day/asset_address`, `rewards_min_size`,
   `rewards_max_spread`, and `spread` -- covering the full ~7,500-pool universe
   and eliminating the detail/book round-trips.
2. Asset whitelist relaxed to {USDC.e, pUSD}. pUSD (0xc011...82dfb) is the CLOB V2
   collateral (migrated 2026-04-28); reward pools are still overwhelmingly USDC.e
   but the whitelist future-proofs the silent-migration case. `version` is NOT
   returned by this endpoint (Phase-2 order-placement concern).
3. `estimate_quote()` replaced the raw in-band sum (which over-counted competition
   ~7-10x: unweighted bid+ask vs one-sided Q-weighted) with the comp-based model
   validated on 28 ATM pools (comp ~= sum(Q_min)/daily_rate, median ratio 1.001):
       Q_me      = ((v - s)/v)^2 * N,  N = budget_per_pool / (1 - 2*s/v)  (1c tick)
       D         = comp * daily_rate
       share     = Q_me / (D + Q_me)
       gross_eff = eta * daily_rate * share        (eta = online-rate factor)
       payout    = gross_eff * I(gross_eff >= $1)  (official $1/market/UTC-day cliff)
   `select_gate` flags gross_eff >= $1.50 (1.5x cliff safety margin).
4. Blacklist tightened: catalyst_48h -> catalyst_7d (end_date <= 7d) plus a 14d
   macro/election window, and hard mid in [0.15, 0.85] + spread <= 1.2*v filters
   (extreme mids force two-sided / score 0). `new_pool` (start_date <= 7d) is a
   discovery bonus flag, not an eligibility gate.

Output: append-only JSONL at `--out`. The 14-day paper simulation
(`fetch_pm_qscore_sim.py`) joins successive snapshots by `condition_id` and uses
`payout_daily_usd` (cliff-applied) for reward accrual.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

_COLLECTOR_DIR = Path(__file__).resolve().parent
if str(_COLLECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(_COLLECTOR_DIR))

from fetch_prediction_markets import (  # noqa: E402
    CLOB_BASE,
    RateLimitedSession,
)

USDC_E_ADDRESS = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
PUSD_ADDRESS = "0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb"
REWARD_ASSETS = frozenset({USDC_E_ADDRESS, PUSD_ADDRESS})
MULTI_ENDPOINT = f"{CLOB_BASE}/rewards/markets/multi"

ETA_ONLINE = 0.85            # live-balance online rate (one-sided 1/3 penalty, cancel cooldown, re-quote gap)
CLIFF_USD = 1.0              # official $1/market/UTC-day minimum payout (below -> zero, no rollover)
SELECT_GATE_USD = 1.50       # 1.5x cliff safety margin for pool selection
MID_LO, MID_HI = 0.15, 0.85  # mid hard filter (extreme mids force two-sided / score 0)
SPREAD_V_FACTOR = 1.2        # current spread must be <= 1.2 * max_spread to stay in-band
NEW_POOL_DAYS = 7            # start_date within this many days = discovery bonus

NEWS_KEYWORDS = (" vs ", "tweets", "announc", "resign", "match", "game", "breaking", "election night")
SLOW_KEYWORDS = ("average", "index", "rental", "monthly", "annual", "yearly", "gdp", "payroll")
MACRO_KEYWORDS = ("fed ", "fomc", "cpi", "nfp", "ppi", "earnings", "tariff", "inflation", "recession", "interest rate", "payroll")
ELECTION_KEYWORDS = ("election", "president", "parliament", "prime minister", " mayor", "senate", "chancellor")


def extract_reward_pools(markets: List[Dict[str, Any]], min_rate: float = 20.0) -> List[Dict[str, Any]]:
    """Filter `/rewards/markets/multi` rows to whitelisted-asset pools paying >= min_rate/day.

    Each market's `rewards_config` is a list; the best (highest-rate, whitelisted)
    entry wins. Mid = YES token price. comp / spread / volume_24hr / start_date are
    carried through for the corrected estimator and the tightened blacklist.
    """
    pools: List[Dict[str, Any]] = []
    for m in markets:
        if not isinstance(m, dict):
            continue
        rcs = m.get("rewards_config")
        if not isinstance(rcs, list):
            continue
        best_rate, best_rc = 0.0, None
        for rc in rcs:
            if not isinstance(rc, dict):
                continue
            if str(rc.get("asset_address", "")).lower() not in REWARD_ASSETS:
                continue
            try:
                rate = float(rc.get("rate_per_day") or 0.0)
            except (TypeError, ValueError):
                continue
            if rate < min_rate:
                continue
            if rate > best_rate:
                best_rate, best_rc = rate, rc
        if best_rc is None:
            continue
        mid: Optional[float] = None
        yes_token: Optional[str] = None
        no_token: Optional[str] = None
        for t in m.get("tokens") or []:
            if not isinstance(t, dict):
                continue
            outcome = str(t.get("outcome", "")).lower()
            if outcome == "yes":
                try:
                    mid = float(t.get("price"))
                except (TypeError, ValueError):
                    mid = None
                yes_token = t.get("token_id")
            elif outcome == "no":
                no_token = t.get("token_id")
        pools.append({
            "condition_id": m.get("condition_id"),
            "question": m.get("question"),
            "market_slug": m.get("market_slug"),
            "end_date": m.get("end_date"),
            "start_date": best_rc.get("start_date"),
            "daily_rate": best_rate,
            "min_size": int(m.get("rewards_min_size") or 0),
            "max_spread_cents": float(m.get("rewards_max_spread") or 0.0),
            "comp": m.get("market_competitiveness"),
            "spread": m.get("spread"),
            "volume_24hr": m.get("volume_24hr"),
            "mid": mid,
            "yes_token": yes_token,
            "no_token": no_token,
            "asset_address": str(best_rc.get("asset_address", "")).lower(),
        })
    return pools


def q_score(size: float, offset: float, v_cents: float) -> float:
    """Polymarket Q-Score weight for one side: ((v - s)/v)^2 * size, 0 when s >= v."""
    if v_cents <= 0 or offset >= v_cents:
        return 0.0
    return ((v_cents - offset) / v_cents) ** 2 * size


def inband_depth(book: Dict[str, Any], mid: float, v_cents: float) -> Dict[str, Any]:
    """Sum order sizes inside [mid - v, mid + v] on both sides (legacy utility;
    v2 uses `comp` instead, kept for cross-checks and the report fallback path)."""
    half = v_cents / 100.0
    lo, hi = mid - half, mid + half
    bid_q = ask_q = 0.0
    n_bid = n_ask = 0
    for lvl in book.get("bids") or []:
        try:
            p = float(lvl["price"])
        except (KeyError, TypeError, ValueError):
            continue
        if lo <= p <= hi:
            bid_q += float(lvl["size"])
            n_bid += 1
    for lvl in book.get("asks") or []:
        try:
            p = float(lvl["price"])
        except (KeyError, TypeError, ValueError):
            continue
        if lo <= p <= hi:
            ask_q += float(lvl["size"])
            n_ask += 1
    return {
        "inband_bid_q": bid_q,
        "inband_ask_q": ask_q,
        "n_bid_levels": n_bid,
        "n_ask_levels": n_ask,
    }


def _parse_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    s = str(value).strip()
    if not s:
        return None
    try:
        if len(s) == 10:  # date-only (start_date "2026-12-04")
            return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


_DEADLINE_RE = re.compile(
    r"(?:by|before|until)\s+((?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)"
    r"[a-z]*\.?\s+\d{1,2}(?:,?\s*\d{4})?)",
    re.IGNORECASE,
)


def parse_question_deadline(question: Optional[str], now: datetime) -> Optional[datetime]:
    """Market-level settlement deadline stated in the question ("... by Dec 10, 2026").

    The rewards `end_date` can be far in the future (rewards window) while Gamma
    settles the market days later; the question text is the reliable source (astra #5).
    """
    m = _DEADLINE_RE.search(question or "")
    if not m:
        return None
    parts = re.sub(r"[.,]", " ", m.group(1).lower()).split()
    try:
        mon = datetime.strptime(parts[0][:3], "%b").month
        day = int(parts[1])
    except (ValueError, IndexError):
        return None
    year = int(parts[2]) if len(parts) > 2 else now.year
    try:
        dt = datetime(year, mon, day, tzinfo=timezone.utc)
    except ValueError:
        return None
    if year == now.year and dt < now - timedelta(days=30):
        dt = dt.replace(year=now.year + 1)
    return dt


def classify_market(
    question: Optional[str],
    end_date: Optional[str],
    start_date: Optional[str],
    mid: Optional[float],
    spread: Optional[float],
    v_cents: float,
    now: datetime,
    comp: Optional[float] = None,
    volume_24hr: Optional[float] = None,
) -> Dict[str, Any]:
    """Tightened blacklist + selection gates (Gemini decay-landscape §6.2).

    eligible = NOT news AND NOT catalyst_7d AND NOT catalyst_14d_macro
               AND mid in [0.15, 0.85] AND spread <= 1.2*v.
    new_pool (start_date <= NEW_POOL_DAYS) is a discovery bonus, not a gate.
    """
    q = (question or "").lower()
    flags: Dict[str, Any] = {
        "news": any(k in q for k in NEWS_KEYWORDS),
        "catalyst_7d": False,
        "catalyst_14d_macro": False,
        "slow_info": any(k in q for k in SLOW_KEYWORDS),
        "mid_ok": mid is not None and MID_LO <= mid <= MID_HI,
        "spread_ok": bool(spread is not None and v_cents > 0 and float(spread) * 100.0 <= SPREAD_V_FACTOR * v_cents),
        "new_pool": False,
        "deadline_date": None,
        "ghost": False,
    }
    comp_v = float(comp) if comp is not None else None
    vol_v = float(volume_24hr) if volume_24hr is not None else None
    flags["ghost"] = (comp_v is not None and comp_v <= 0) or (vol_v is not None and vol_v <= 0)
    ed = _parse_dt(end_date)
    qd = parse_question_deadline(question, now)
    settle = min([d for d in (ed, qd) if d is not None], default=None)
    if settle is not None:
        flags["deadline_date"] = settle.isoformat()
        days_to_end = (settle - now).total_seconds() / 86400.0
        flags["catalyst_7d"] = days_to_end <= 7.0
        if any(k in q for k in MACRO_KEYWORDS) or any(k in q for k in ELECTION_KEYWORDS):
            flags["catalyst_14d_macro"] = days_to_end <= 14.0
    sd = _parse_dt(start_date)
    if sd is not None:
        flags["new_pool"] = 0 <= (now - sd).total_seconds() / 86400.0 <= NEW_POOL_DAYS
    flags["eligible"] = bool(
        not flags["news"]
        and not flags["catalyst_7d"]
        and not flags["catalyst_14d_macro"]
        and flags["mid_ok"]
        and flags["spread_ok"]
        and not flags["ghost"]
    )
    return flags


def estimate_quote(
    daily_rate: float,
    min_size: int,
    v_cents: float,
    retreat: float,
    comp: Optional[float],
    budget: float,
    eta: float = ETA_ONLINE,
) -> Dict[str, Any]:
    """Comp-based Q-Score estimator with the $1/day cliff (Gemini decay-landscape §2.2).

    `budget` is per-pool capital (C_pool). N = budget / (1 - 2*retreat*v) shares fit
    that capital; Q_me = ((v-s)/v)^2 * N; D = comp * daily_rate; share = Q_me/(D+Q_me);
    gross_eff = eta * daily_rate * share; payout = gross_eff * I(gross_eff >= $1).
    """
    offset = retreat * v_cents
    cost_per_share = 1.0 - 2.0 * offset / 100.0
    if cost_per_share <= 0:
        cost_per_share = 1.0
    n_fit = int(budget // cost_per_share)
    affordable = n_fit >= min_size and min_size > 0
    n_quote = n_fit if affordable else min_size
    q_me = q_score(float(n_quote), offset, v_cents)
    cost = n_quote * cost_per_share
    comp_val = float(comp) if comp is not None else 0.0
    no_comp = comp is None
    D = comp_val * daily_rate
    denom = D + q_me
    share = q_me / denom if denom > 0 else 0.0
    gross = daily_rate * share
    gross_eff = eta * gross
    payout = gross_eff if gross_eff >= CLIFF_USD else 0.0
    return {
        "retreat_factor": retreat,
        "offset_cents": round(offset, 3),
        "shares_per_side": int(n_quote),
        "cost_usd": round(cost, 2),
        "affordable": affordable,
        "comp": comp,
        "no_comp": no_comp,
        "q_me": round(q_me, 1),
        "est_share_pct": round(share * 100.0, 2),
        "est_gross_daily_usd": round(gross_eff, 2),
        "payout_daily_usd": round(payout, 2),
        "cliff": gross_eff < CLIFF_USD,
        "select_gate": gross_eff >= SELECT_GATE_USD,
    }


def default_out_path() -> Path:
    gcp = Path("/var/lib/alpha-lab/track3_dev")
    return gcp / "pm_qscore_snapshots.jsonl" if gcp.is_dir() else Path("pm_qscore_snapshots.jsonl")


def build_row(
    pool: Dict[str, Any],
    retreat: float,
    budget: float,
    eta: float,
    now: datetime,
) -> Dict[str, Any]:
    """Assemble one snapshot row from a multi-endpoint pool (no detail/book fetch)."""
    now_iso = now.isoformat()
    v = pool["max_spread_cents"]
    row: Dict[str, Any] = {
        "ts": now_iso,
        "condition_id": pool["condition_id"],
        "question": pool["question"],
        "market_slug": pool["market_slug"],
        "end_date": pool["end_date"],
        "start_date": pool["start_date"],
        "daily_rate": pool["daily_rate"],
        "min_size": pool["min_size"],
        "max_spread_cents": v,
        "comp": pool["comp"],
        "competitiveness": pool["comp"],
        "spread": pool["spread"],
        "volume_24hr": pool["volume_24hr"],
        "asset_address": pool["asset_address"],
        "yes_token": pool.get("yes_token"),
        "no_token": pool.get("no_token"),
    }
    row["flags"] = classify_market(
        pool["question"], pool["end_date"], pool["start_date"],
        pool["mid"], pool["spread"], v, now,
        comp=pool.get("comp"), volume_24hr=pool.get("volume_24hr"),
    )
    mid = pool["mid"]
    row["book"] = {"mid": mid} if mid is not None else None
    if v <= 0 or pool["min_size"] <= 0 or pool["daily_rate"] <= 0:
        row["depth"] = None
        row["quote"] = None
        return row
    row["depth"] = None
    row["quote"] = estimate_quote(
        pool["daily_rate"], pool["min_size"], v, retreat, pool["comp"], budget, eta,
    )
    return row


def _page_max_rate(page: List[Dict[str, Any]]) -> float:
    best = 0.0
    for m in page:
        for rc in (m.get("rewards_config") or []):
            if isinstance(rc, dict):
                try:
                    best = max(best, float(rc.get("rate_per_day") or 0.0))
                except (TypeError, ValueError):
                    pass
    return best


def run(args: argparse.Namespace) -> int:
    sess = RateLimitedSession(min_interval_sec=args.interval)
    markets: List[Dict[str, Any]] = []
    cursor: Optional[str] = None
    pages = 0
    while True:
        params: Dict[str, Any] = {
            "order_by": "rate_per_day",
            "position": "DESC",
            "page_size": args.page_size,
        }
        if cursor:
            params["next_cursor"] = cursor
        j = sess.get_json(MULTI_ENDPOINT, params=params)
        if not isinstance(j, dict):
            break
        data = j.get("data") or []
        markets.extend(data)
        pages += 1
        cursor = j.get("next_cursor")
        # Sorted rate DESC: once a whole page is below min_rate, every later page is too.
        if not cursor or not data or pages >= args.max_pages or _page_max_rate(data) < args.min_rate:
            break
    if not markets:
        print("ERROR: /rewards/markets/multi returned no data", file=sys.stderr)
        return 1
    pools = extract_reward_pools(markets, args.min_rate)
    pools.sort(key=lambda p: -p["daily_rate"])
    print(f"enumerated {len(markets)} reward markets ({pages} pages) -> {len(pools)} whitelisted pools >= ${args.min_rate}/d")
    now = datetime.now(timezone.utc)
    rows: List[Dict[str, Any]] = []
    for pool in pools[: args.limit]:
        row = build_row(pool, args.retreat, args.quote_budget, args.eta, now)
        rows.append(row)
        q = row.get("quote") or {}
        flags = row["flags"]
        tag = "OK " if flags["eligible"] else ("NEWS" if flags["news"] else ("MAC14" if flags["catalyst_14d_macro"] else "CAT7"))
        slow = "SLOW" if flags["slow_info"] else "    "
        new = "NEW" if flags["new_pool"] else "   "
        comp = row.get("comp")
        comp_s = f"{comp:6.1f}" if isinstance(comp, (int, float)) else "  n/a"
        if q:
            est = (f"payout ${q['payout_daily_usd']:>6.2f}/d gross_eff ${q['est_gross_daily_usd']:>6.2f} "
                   f"share {q['est_share_pct']:>5.2f}% comp {comp_s}{' [CLIFF]' if q['cliff'] else ''}{' [GATE]' if q['select_gate'] else ''}")
        else:
            est = "  (no quote)"
        print(f"[{tag}|{slow}|{new}] ${row['daily_rate']:>6.0f}/d minSz={row['min_size']:>3} v={row['max_spread_cents']:.1f}c "
              f"mid={(row['book'] or {}).get('mid', float('nan')):.3f} {est}  {str(pool['question'])[:46]}")
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("a", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    # atomic full-batch sidecar: kills cron/bot read tearing and the 256KB tail
    # truncation on big batches (neon top-5 #3); bot prefers it when fresher
    latest = out.with_name("latest_snapshot.json")
    tmp = latest.with_suffix(".tmp")
    tmp.write_text(json.dumps({"ts": now.isoformat(), "rows": rows}, ensure_ascii=False),
                   encoding="utf-8")
    os.replace(tmp, latest)
    scored = [r for r in rows if r["flags"]["eligible"] and r.get("quote") and r["quote"]["affordable"]]
    scored.sort(key=lambda r: -r["quote"]["payout_daily_usd"])
    gated = [r for r in scored if r["quote"]["select_gate"]]
    cliffed = [r for r in scored if r["quote"]["cliff"]]
    no_comp = [r for r in scored if r["quote"]["no_comp"]]
    print(f"\nsnapshot: {len(rows)} rows -> {out}")
    print(f"eligible & affordable: {len(scored)} | select_gate(>=$1.50): {len(gated)} | "
          f"cliff(<$1 -> $0): {len(cliffed)} | no_comp: {len(no_comp)}")
    for r in gated[:10]:
        q = r["quote"]
        print(f"  payout ${q['payout_daily_usd']:>6.2f}/d  share {q['est_share_pct']:>5.2f}%  "
              f"comp {r['comp']:>6.1f}  cost ${q['cost_usd']:>4.0f}  {r['question'][:52]}")
    return 0


def v_fmt(pool: Dict[str, Any]) -> str:
    return f"{pool['max_spread_cents']:.1f}c"


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Polymarket Q-Score reward pool radar snapshot (v2 comp-based)")
    ap.add_argument("--min-rate", type=float, default=20.0, help="min whitelisted-asset daily reward to include")
    ap.add_argument("--limit", type=int, default=400, help="max pools to score after rate filter")
    ap.add_argument("--max-pages", type=int, default=20, help="safety cap on /rewards/markets/multi pagination")
    ap.add_argument("--page-size", type=int, default=500, help="page size for multi endpoint (max observed 500)")
    ap.add_argument("--quote-budget", type=float, default=200.0, help="per-pool capital C_pool in USDC/pUSD for the Q-me model")
    ap.add_argument("--retreat", type=float, default=0.33, help="retreat factor s = retreat * max_spread (0.33 = equilibrium 2nd tick)")
    ap.add_argument("--eta", type=float, default=ETA_ONLINE, help="online-rate factor for gross_eff")
    ap.add_argument("--interval", type=float, default=0.15, help="per-host throttle interval seconds")
    ap.add_argument("--out", default=None, help="JSONL snapshot output path")
    args = ap.parse_args(argv)
    if args.out is None:
        args.out = str(default_out_path())
    return args


if __name__ == "__main__":
    t0 = time.monotonic()
    rc = run(parse_args())
    print(f"elapsed {time.monotonic() - t0:.1f}s")
    sys.exit(rc)