"""Track 3 Prediction Markets Real Data Collector (Polymarket + Kalshi).

Runs strictly on remote GCP host under `/var/lib/alpha-lab/` (NEVER on local Mac).
Zero live API keys required (100% public endpoints).

Collects two strictly audited datasets:
1. Historical Settled Binary Markets (>= 500, target 1,200-1,800) with causal pre-expiry
   price trajectories at T-7d, T-3d, T-24h, T-6h before `anchor_ts = min(end_ts, close_ts)`,
   exact 0/1 settlement outcome, category, volume, event_cluster_id, and true capital unlock
   timestamp `unlock_ts`. Physically splits strictly chronologically into:
     - `/var/lib/alpha-lab/track3_dev/settled_markets_dev.jsonl` (earliest 70%)
     - `/var/lib/alpha-lab/track3_sealed/settled_markets_sealed.jsonl` (latest 30%, sealed 0444)
2. Live Multi-Outcome Event L2 Orderbook Snapshot (>= 100 active Polymarket + Kalshi events)
   saved to `/var/lib/alpha-lab/track3_dev/live_multi_outcome_snapshot.jsonl` for exact
   executable sum-to-1 bracket arbitrage measurement at $100, $500, and $2,000 trade sizes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import stat
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    import requests
except ImportError:  # Allow pure-function unit testing in minimal local venvs
    requests = None  # type: ignore[assignment]


USER_AGENT = "Mozilla/5.0 alpha-lab-track3-research/1.0"
GAMMA_BASE = "https://gamma-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"

# (label, horizon_seconds, max_staleness_seconds)
HORIZONS: List[Tuple[str, int, int]] = [
    ("T-7d", 7 * 86400, 36 * 3600),
    ("T-3d", 3 * 86400, 24 * 3600),
    ("T-24h", 24 * 3600, 6 * 3600),
    ("T-6h", 6 * 3600, 3 * 3600),
]


class RateLimitedSession:
    """Thread-safe requests session with per-host polite throttling and retries."""

    def __init__(self, min_interval_sec: float = 0.06, timeout: float = 20.0) -> None:
        self.min_interval_sec = min_interval_sec
        self.timeout = timeout
        self._lock = threading.Lock()
        self._last_ts = 0.0
        self._local = threading.local()

    def _session(self) -> requests.Session:
        sess = getattr(self._local, "sess", None)
        if sess is None:
            sess = requests.Session()
            sess.headers.update({"User-Agent": USER_AGENT})
            self._local.sess = sess
        return sess

    def get_json(self, url: str, params: Optional[Dict[str, Any]] = None, retries: int = 4) -> Optional[Any]:
        for attempt in range(retries):
            with self._lock:
                now = time.monotonic()
                wait = self.min_interval_sec - (now - self._last_ts)
                if wait > 0:
                    time.sleep(wait)
                self._last_ts = time.monotonic()
            try:
                r = self._session().get(url, params=params, timeout=self.timeout)
                if r.status_code == 200:
                    return r.json()
                if r.status_code in (429, 500, 502, 503, 504):
                    time.sleep(min(2.0 ** attempt * 0.5, 8.0))
                    continue
                return None
            except Exception:
                time.sleep(min(2.0 ** attempt * 0.4, 6.0))
        return None


def parse_iso_ts(val: Optional[str]) -> Optional[int]:
    """Parse ISO-8601 / Polymarket timestamp strings to UTC unix seconds."""
    if not val or not isinstance(val, str):
        return None
    s = val.strip().replace(" ", "T")
    if s.endswith("+00"):
        s += ":00"
    elif s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def normalize_category(raw_tags: Sequence[str], raw_cat: Optional[str] = None) -> str:
    """Map heterogeneous Polymarket tags and Kalshi categories into clean standard verticals."""
    bag = " ".join([str(t).lower() for t in raw_tags] + ([str(raw_cat).lower()] if raw_cat else []))
    if any(k in bag for k in ("election", "president", "senate", "congress", "governor", "prime minister", "mayor")):
        return "Elections"
    if any(k in bag for k in ("politic", "trump", "biden", "white house", "scotus", "tariff", "geopolitic", "ukraine", "israel", "war", "world")):
        return "Politics"
    if any(k in bag for k in ("sport", "nba", "nfl", "mlb", "nhl", "soccer", "fifa", "ufc", "tennis", "golf", "ncaa", "f1", "basketball", "football", "baseball", "hockey")):
        return "Sports"
    if any(k in bag for k in ("crypto", "bitcoin", "btc", "ethereum", "eth", "solana", "sol", "defi", "token")):
        return "Crypto"
    if any(k in bag for k in ("financ", "econ", "fed", "fomc", "cpi", "gdp", "inflation", "rate", "stock", "s&p", "nasdaq", "treasury", "companies", "earnings", "business")):
        return "Finance_Econ"
    if any(k in bag for k in ("tech", "science", "ai", "openai", "climate", "weather", "space", "health")):
        return "Tech_Science"
    if any(k in bag for k in ("entertain", "culture", "oscar", "grammy", "movie", "music", "box office", "tv", "pop", "mentions")):
        return "Culture_Ent"
    return "Other"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


# ---------------------------------------------------------------------------
# 1. Polymarket Historical Settled Markets Collector
# ---------------------------------------------------------------------------

def _extract_poly_snapshots(
    history: List[Dict[str, Any]],
    anchor_ts: int,
    start_ts: Optional[int],
) -> Dict[str, Dict[str, Any]]:
    """Extract strictly causal snapshots at T-7d, T-3d, T-24h, T-6h from sorted price history.

    Guarantees obs_ts <= anchor_ts - horizon_sec (zero post-event / post-close lookahead).
    """
    pts = sorted(
        [
            (int(pt["t"]), float(pt["p"]))
            for pt in history
            if pt.get("t") is not None and pt.get("p") is not None
        ],
        key=lambda x: x[0],
    )
    if not pts:
        return {}

    snaps: Dict[str, Dict[str, Any]] = {}
    for label, h_sec, max_age in HORIZONS:
        target_ts = anchor_ts - h_sec
        if start_ts is not None and target_ts < start_ts:
            continue
        # Latest point strictly <= target_ts
        best: Optional[Tuple[int, float]] = None
        for ts_p, px in pts:
            if ts_p <= target_ts:
                best = (ts_p, px)
            else:
                break
        if best is None:
            continue
        obs_ts, px = best
        age_sec = target_ts - obs_ts
        if age_sec < 0 or age_sec > max_age:
            continue
        if not (0.001 <= px <= 0.999):
            continue
        snaps[label] = {
            "target_ts": target_ts,
            "obs_ts": obs_ts,
            "age_sec": age_sec,
            "mid_yes": round(px, 6),
            "yes_bid": None,
            "yes_ask": None,
        }
    return snaps


def collect_polymarket_settled(
    target_markets: int = 1000,
    min_volume_usd: float = 5000.0,
    max_per_event: int = 8,
    max_workers: int = 8,
) -> List[Dict[str, Any]]:
    """Collect clean, deduplicated 2025-2026 Polymarket settled binary markets with causal histories."""
    gamma_http = RateLimitedSession(min_interval_sec=0.08)
    clob_http = RateLimitedSession(min_interval_sec=0.04)

    # Stratified chronological windows across 2025-01 through 2026-11 so DEV/SEALED cover full timeline
    windows = [
        ("2025-01-01T00:00:00Z", "2025-05-01T00:00:00Z"),
        ("2025-05-01T00:00:00Z", "2025-09-01T00:00:00Z"),
        ("2025-09-01T00:00:00Z", "2026-01-01T00:00:00Z"),
        ("2026-01-01T00:00:00Z", "2026-05-01T00:00:00Z"),
        ("2026-05-01T00:00:00Z", "2026-09-01T00:00:00Z"),
        ("2026-09-01T00:00:00Z", "2026-11-22T00:00:00Z"),
    ]

    candidates: Dict[str, Dict[str, Any]] = {}
    for w_start, w_end in windows:
        for offset in (0, 100):
            evs = gamma_http.get_json(
                f"{GAMMA_BASE}/events",
                params={
                    "closed": "true",
                    "limit": 100,
                    "offset": offset,
                    "order": "volume",
                    "ascending": "false",
                    "end_date_min": w_start,
                    "end_date_max": w_end,
                },
            )
            if not isinstance(evs, list) or not evs:
                break
            for ev in evs:
                ev_id = str(ev.get("id") or "")
                if not ev_id:
                    continue
                tags = [str(t.get("label") or "") for t in (ev.get("tags") or []) if isinstance(t, dict)]
                category = normalize_category(tags, ev.get("category"))
                raw_ms = ev.get("markets") or []
                # Sort child markets by volume descending and cap per event
                valid_ms = []
                for m in raw_ms:
                    mid = str(m.get("id") or "")
                    if not mid or mid in candidates:
                        continue
                    vol = float(m.get("volumeNum") or m.get("volume") or 0.0)
                    if vol < min_volume_usd:
                        continue
                    outcomes_raw = m.get("outcomes")
                    op_raw = m.get("outcomePrices")
                    tids_raw = m.get("clobTokenIds")
                    try:
                        outcomes = json.loads(outcomes_raw) if isinstance(outcomes_raw, str) else outcomes_raw
                        op = json.loads(op_raw) if isinstance(op_raw, str) else op_raw
                        tids = json.loads(tids_raw) if isinstance(tids_raw, str) else tids_raw
                    except Exception:
                        continue
                    if not (isinstance(outcomes, list) and len(outcomes) == 2 and outcomes[0] == "Yes" and outcomes[1] == "No"):
                        continue
                    if not (isinstance(op, list) and len(op) == 2 and isinstance(tids, list) and len(tids) >= 1):
                        continue
                    try:
                        p0, p1 = float(op[0]), float(op[1])
                    except Exception:
                        continue
                    # Strict binary settlement only (exclude 0.5/0.5 voids or unresolved)
                    if p0 >= 0.999 and p1 <= 0.001:
                        outcome_yes = 1
                    elif p0 <= 0.001 and p1 >= 0.999:
                        outcome_yes = 0
                    else:
                        continue

                    end_ts = parse_iso_ts(m.get("endDate"))
                    closed_ts = parse_iso_ts(m.get("closedTime"))
                    start_ts = parse_iso_ts(m.get("startDate") or m.get("createdAt"))
                    if end_ts is None and closed_ts is None:
                        continue
                    # Strict causal anchor: min(endDate, closedTime) prevents UMA oracle window leak
                    if end_ts is not None and closed_ts is not None:
                        anchor_ts = min(end_ts, closed_ts)
                        unlock_ts = max(closed_ts, anchor_ts + 3600)
                    elif closed_ts is not None:
                        anchor_ts = closed_ts
                        unlock_ts = closed_ts + 3600
                    else:
                        anchor_ts = end_ts  # type: ignore[assignment]
                        unlock_ts = end_ts + 7200  # type: ignore[operator]

                    # Filter out markets outside 2025-01..2026-11-22
                    if anchor_ts < 1735689600 or anchor_ts > 1795350000:
                        continue
                    # Require at least 12h trading lifetime before anchor
                    if start_ts is not None and (anchor_ts - start_ts) < 12 * 3600:
                        continue

                    fee_sched = m.get("feeSchedule") if isinstance(m.get("feeSchedule"), dict) else {}
                    fees_enabled = bool(m.get("feesEnabled", False))
                    fee_rate = float(fee_sched.get("rate") or 0.0) if fees_enabled else 0.0

                    valid_ms.append(
                        (
                            vol,
                            {
                                "platform": "polymarket",
                                "market_id": mid,
                                "condition_id": str(m.get("conditionId") or ""),
                                "event_id": ev_id,
                                "event_cluster_id": f"poly:{ev_id}",
                                "question": str(m.get("question") or "")[:240],
                                "category": category,
                                "tags": tags[:6],
                                "yes_token_id": str(tids[0]),
                                "volume_usd": round(vol, 2),
                                "outcome_yes": outcome_yes,
                                "start_ts": start_ts,
                                "end_ts": end_ts,
                                "closed_ts": closed_ts,
                                "anchor_ts": anchor_ts,
                                "unlock_ts": unlock_ts,
                                "fees_enabled": fees_enabled,
                                "fee_rate": fee_rate,
                                "tick_size": float(m.get("orderPriceMinTickSize") or 0.001),
                            },
                        )
                    )
                valid_ms.sort(key=lambda x: -x[0])
                for _, item in valid_ms[:max_per_event]:
                    candidates[item["market_id"]] = item

    cand_list = list(candidates.values())
    # Sort evenly across time (by window / volume) and cap fetch pool to ~1.4x target
    cand_list.sort(key=lambda x: (x["anchor_ts"] // (30 * 86400), -x["volume_usd"]))
    # Interleave across monthly buckets so we fetch evenly across 2025-2026
    by_month: Dict[int, List[Dict[str, Any]]] = {}
    for c in cand_list:
        m_idx = c["anchor_ts"] // (30 * 86400)
        by_month.setdefault(m_idx, []).append(c)
    ordered_fetch: List[Dict[str, Any]] = []
    max_len = max((len(v) for v in by_month.values()), default=0)
    for rank in range(max_len):
        for m_idx in sorted(by_month.keys()):
            if rank < len(by_month[m_idx]):
                ordered_fetch.append(by_month[m_idx][rank])
    ordered_fetch = ordered_fetch[: int(target_markets * 1.45)]

    print(f"[Poly] Candidate pool={len(candidates)}, fetching histories for {len(ordered_fetch)} markets...", flush=True)

    def _fetch_one(rec: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        tid = rec["yes_token_id"]
        anchor_ts = rec["anchor_ts"]
        # Fetch hourly history over [anchor_ts - 9d, anchor_ts]
        d60 = clob_http.get_json(
            f"{CLOB_BASE}/prices-history",
            params={
                "market": tid,
                "startTs": anchor_ts - 9 * 86400,
                "endTs": anchor_ts,
                "fidelity": 60,
            },
        )
        hist = list((d60 or {}).get("history") or [])
        snaps = _extract_poly_snapshots(hist, anchor_ts, rec["start_ts"])
        # Fallback to daily history if T-7d or T-3d missing
        if "T-7d" not in snaps or "T-3d" not in snaps:
            d1440 = clob_http.get_json(
                f"{CLOB_BASE}/prices-history",
                params={"market": tid, "interval": "max", "fidelity": 1440},
            )
            hist_d = list((d1440 or {}).get("history") or [])
            if hist_d:
                snaps_d = _extract_poly_snapshots(hist_d, anchor_ts, rec["start_ts"])
                for k, v in snaps_d.items():
                    if k not in snaps:
                        snaps[k] = v
        if not snaps:
            return None
        out = dict(rec)
        out["snapshots"] = snaps
        out["n_history_pts"] = len(hist)
        return out

    results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futs = [ex.submit(_fetch_one, c) for c in ordered_fetch]
        for fut in as_completed(futs):
            res = fut.result()
            if res is not None:
                results.append(res)
                if len(results) >= target_markets:
                    break

    print(f"[Poly] Collected {len(results)} clean settled markets with causal snapshots.", flush=True)
    return results


# ---------------------------------------------------------------------------
# 2. Kalshi Historical Settled Markets Collector
# ---------------------------------------------------------------------------

def _extract_kalshi_snapshots(
    candlesticks: List[Dict[str, Any]],
    anchor_ts: int,
    open_ts: Optional[int],
) -> Dict[str, Dict[str, Any]]:
    """Extract strictly causal snapshots at T-7d, T-3d, T-24h, T-6h from Kalshi candlesticks.

    CRITICAL CAUSALITY RULE:
    Kalshi candlesticks are timestamped by `end_period_ts` (end of the candle interval).
    We ONLY use candles with `end_period_ts <= target_ts = anchor_ts - horizon_sec`!
    """
    parsed: List[Tuple[int, Optional[float], Optional[float], Optional[float]]] = []
    for c in candlesticks:
        end_p = c.get("end_period_ts")
        if end_p is None:
            continue
        ts_e = int(end_p)
        yb_raw = (c.get("yes_bid") or {}).get("close_dollars")
        ya_raw = (c.get("yes_ask") or {}).get("close_dollars")
        px_block = c.get("price") or {}
        last_raw = px_block.get("close_dollars") or px_block.get("previous_dollars")
        yb = float(yb_raw) if yb_raw is not None else None
        ya = float(ya_raw) if ya_raw is not None else None
        last_p = float(last_raw) if last_raw is not None else None
        # Preserve valid boundary quotes (yes_bid=0.00 => no_ask=$1.00; yes_ask=1.00)
        if yb is not None and not (0.0 <= yb <= 1.0):
            yb = None
        if ya is not None and not (0.0 <= ya <= 1.0):
            ya = None
        if last_p is not None and not (0.001 <= last_p <= 0.999):
            last_p = None
        # Reject stale last_p falling outside the live [yes_bid, yes_ask] orderbook
        if last_p is not None:
            if ya is not None and last_p > ya + 1e-6:
                last_p = None
            elif yb is not None and last_p < yb - 1e-6:
                last_p = None
        parsed.append((ts_e, yb, ya, last_p))

    parsed.sort(key=lambda x: x[0])
    if not parsed:
        return {}

    snaps: Dict[str, Dict[str, Any]] = {}
    for label, h_sec, max_age in HORIZONS:
        target_ts = anchor_ts - h_sec
        if open_ts is not None and target_ts < open_ts:
            continue
        best: Optional[Tuple[int, Optional[float], Optional[float], Optional[float]]] = None
        for row in parsed:
            if row[0] <= target_ts:
                # Prefer rows that actually have a valid in-book price or valid two-sided quote
                if row[3] is not None or (row[1] is not None and row[2] is not None and row[1] <= row[2]):
                    best = row
            else:
                break
        if best is None:
            continue
        obs_ts, yb, ya, last_p = best
        age_sec = target_ts - obs_ts
        if age_sec < 0 or age_sec > max_age:
            continue
        # Derive causal midpoint strictly consistent with [yes_bid, yes_ask]
        if yb is not None and ya is not None and yb <= ya and (ya - yb) <= 0.25:
            mid = 0.5 * (yb + ya)
        elif last_p is not None:
            mid = last_p
        elif yb is not None and ya is not None and yb <= ya:
            mid = 0.5 * (yb + ya)
        else:
            continue
        if not (0.001 <= mid <= 0.999):
            continue
        if ya is not None and mid > ya + 1e-6:
            continue
        if yb is not None and mid < yb - 1e-6:
            continue
        snaps[label] = {
            "target_ts": target_ts,
            "obs_ts": obs_ts,
            "age_sec": age_sec,
            "mid_yes": round(mid, 6),
            "yes_bid": round(yb, 6) if yb is not None else None,
            "yes_ask": round(ya, 6) if ya is not None else None,
        }
    return snaps


def collect_kalshi_settled(
    target_markets: int = 650,
    min_volume_contracts: float = 500.0,
    max_per_event: int = 8,
    max_pages: int = 18,
    max_workers: int = 6,
) -> List[Dict[str, Any]]:
    """Collect clean, deduplicated Kalshi settled binary markets with causal hourly candlesticks."""
    http = RateLimitedSession(min_interval_sec=0.07)

    candidates: Dict[str, Dict[str, Any]] = {}
    cursor: Optional[str] = None
    for page in range(max_pages):
        params: Dict[str, Any] = {
            "status": "settled",
            "limit": 200,
            "with_nested_markets": "true",
        }
        if cursor:
            params["cursor"] = cursor
        data = http.get_json(f"{KALSHI_BASE}/events", params=params)
        if not isinstance(data, dict):
            break
        evs = data.get("events") or []
        for ev in evs:
            ev_tkr = str(ev.get("event_ticker") or "")
            ser_tkr = str(ev.get("series_ticker") or "")
            if not ev_tkr or not ser_tkr:
                continue
            raw_cat = str(ev.get("category") or "")
            category = normalize_category([], raw_cat)
            ms = ev.get("markets") or []
            valid_ms = []
            for m in ms:
                if m.get("mve_collection_ticker"):
                    continue
                tkr = str(m.get("ticker") or "")
                if not tkr or tkr in candidates:
                    continue
                res = str(m.get("result") or "").lower()
                if res not in ("yes", "no"):
                    continue
                vol = float(m.get("volume_fp") or m.get("volume") or 0.0)
                if vol < min_volume_contracts:
                    continue
                open_ts = parse_iso_ts(m.get("open_time") or m.get("created_time"))
                close_ts = parse_iso_ts(m.get("close_time"))
                exp_ts = parse_iso_ts(m.get("expected_expiration_time"))
                settle_ts = parse_iso_ts(m.get("settlement_ts"))
                if close_ts is None:
                    continue
                # Strict causal anchor before trading halt / settlement
                ts_list = [t for t in (close_ts, settle_ts) if t is not None]
                anchor_ts = min(ts_list)
                unlock_ts = max([t for t in (settle_ts, close_ts, anchor_ts + 1800) if t is not None])
                # Require >= 24h market lifetime to exclude 15m/1h intraday scalps
                if open_ts is not None and (anchor_ts - open_ts) < 24 * 3600:
                    continue
                valid_ms.append(
                    (
                        vol,
                        {
                            "platform": "kalshi",
                            "market_id": tkr,
                            "series_ticker": ser_tkr,
                            "event_id": ev_tkr,
                            "event_cluster_id": f"kalshi:{ev_tkr}",
                            "question": str(m.get("title") or ev.get("title") or tkr)[:240],
                            "category": category,
                            "raw_category": raw_cat,
                            "volume_usd": round(vol, 2),  # Kalshi contracts ($1 notional each)
                            "outcome_yes": 1 if res == "yes" else 0,
                            "start_ts": open_ts,
                            "end_ts": exp_ts,
                            "closed_ts": close_ts,
                            "anchor_ts": anchor_ts,
                            "unlock_ts": unlock_ts,
                            "fees_enabled": True,
                            "fee_rate": 0.07,
                            "tick_size": 0.01,
                        },
                    )
                )
            valid_ms.sort(key=lambda x: -x[0])
            for _, item in valid_ms[:max_per_event]:
                candidates[item["market_id"]] = item

        cursor = data.get("cursor")
        if not cursor or len(candidates) >= int(target_markets * 2.2):
            break

    # Spread across chronological order and volume
    cand_list = list(candidates.values())
    cand_list.sort(key=lambda x: (x["anchor_ts"] // (7 * 86400), -x["volume_usd"]))
    by_week: Dict[int, List[Dict[str, Any]]] = {}
    for c in cand_list:
        w = c["anchor_ts"] // (7 * 86400)
        by_week.setdefault(w, []).append(c)
    ordered_fetch: List[Dict[str, Any]] = []
    max_len = max((len(v) for v in by_week.values()), default=0)
    for rank in range(max_len):
        for w in sorted(by_week.keys()):
            if rank < len(by_week[w]):
                ordered_fetch.append(by_week[w][rank])
    ordered_fetch = ordered_fetch[: int(target_markets * 1.5)]

    print(f"[Kalshi] Candidate pool={len(candidates)}, fetching candlesticks for {len(ordered_fetch)} markets...", flush=True)

    def _fetch_one(rec: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        ser = rec["series_ticker"]
        tkr = rec["market_id"]
        anchor_ts = rec["anchor_ts"]
        d60 = http.get_json(
            f"{KALSHI_BASE}/series/{ser}/markets/{tkr}/candlesticks",
            params={
                "start_ts": anchor_ts - 9 * 86400,
                "end_ts": anchor_ts,
                "period_interval": 60,
            },
        )
        cands = list((d60 or {}).get("candlesticks") or [])
        snaps = _extract_kalshi_snapshots(cands, anchor_ts, rec["start_ts"])
        if "T-7d" not in snaps or "T-3d" not in snaps:
            d1440 = http.get_json(
                f"{KALSHI_BASE}/series/{ser}/markets/{tkr}/candlesticks",
                params={
                    "start_ts": anchor_ts - 14 * 86400,
                    "end_ts": anchor_ts,
                    "period_interval": 1440,
                },
            )
            cands_d = list((d1440 or {}).get("candlesticks") or [])
            if cands_d:
                snaps_d = _extract_kalshi_snapshots(cands_d, anchor_ts, rec["start_ts"])
                for k, v in snaps_d.items():
                    if k not in snaps:
                        snaps[k] = v
        if not snaps:
            return None
        out = dict(rec)
        out["snapshots"] = snaps
        out["n_history_pts"] = len(cands)
        return out

    results: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futs = [ex.submit(_fetch_one, c) for c in ordered_fetch]
        for fut in as_completed(futs):
            res = fut.result()
            if res is not None:
                results.append(res)
                if len(results) >= target_markets:
                    break

    print(f"[Kalshi] Collected {len(results)} clean settled markets with causal snapshots.", flush=True)
    return results


# ---------------------------------------------------------------------------
# 3. Live Multi-Outcome L2 Orderbook Snapshot Collector (Polymarket + Kalshi)
# ---------------------------------------------------------------------------

def _classify_kalshi_exhaustiveness(ev: Dict[str, Any], active_markets: List[Dict[str, Any]]) -> bool:
    """Heuristically classify whether a mutually exclusive Kalshi event is collectively exhaustive.

    True for numeric range/bracket partitions (contains 'above'/'below'/'between'/'or more'/'less than')
    or explicit 'Other'/'None'/'Draw'/'Tie' catch-all buckets; False for open candidate lists.
    """
    titles = " ".join(
        [str(m.get("yes_sub_title") or m.get("subtitle") or m.get("title") or "").lower() for m in active_markets]
    )
    ev_title = str(ev.get("title") or "").lower()
    if any(k in titles for k in ("other", "none of", "or more", "or above", "or higher", "or less", "or below", "or fewer", "tie", "draw")):
        return True
    if any(k in ev_title for k in ("how many", "what will", "range", "cpi", "gdp", "fed", "rate", "temperature", "margin", "score", "price of")):
        return True
    return False


def collect_live_multi_outcome_snapshots(
    poly_target_events: int = 65,
    kalshi_target_events: int = 65,
    max_legs_per_event: int = 35,
    max_workers: int = 8,
) -> List[Dict[str, Any]]:
    """Collect >= 100 live Polymarket & Kalshi multi-outcome events with full L2 orderbooks."""
    gamma_http = RateLimitedSession(min_interval_sec=0.08)
    clob_http = RateLimitedSession(min_interval_sec=0.03)
    kalshi_http = RateLimitedSession(min_interval_sec=0.06)
    snap_utc = datetime.now(timezone.utc)
    snap_ts = int(snap_utc.timestamp())

    snapshots: List[Dict[str, Any]] = []

    # --- A. Polymarket active negRisk multi-outcome events ---
    poly_events: List[Tuple[Dict[str, Any], List[Dict[str, Any]]]] = []
    seen_poly_ev = set()
    for offset in range(0, 600, 100):
        evs = gamma_http.get_json(
            f"{GAMMA_BASE}/events",
            params={
                "active": "true",
                "closed": "false",
                "limit": 100,
                "offset": offset,
                "order": "volume",
                "ascending": "false",
            },
        )
        if not isinstance(evs, list) or not evs:
            break
        for ev in evs:
            ev_id = str(ev.get("id") or "")
            if not ev_id or ev_id in seen_poly_ev or not ev.get("negRisk"):
                continue
            ms = [
                m
                for m in (ev.get("markets") or [])
                if m.get("active") and not m.get("closed") and m.get("enableOrderBook")
            ]
            if 3 <= len(ms) <= max_legs_per_event:
                seen_poly_ev.add(ev_id)
                poly_events.append((ev, ms))
                if len(poly_events) >= poly_target_events:
                    break
        if len(poly_events) >= poly_target_events:
            break

    print(f"[Live-L2] Fetching Polymarket L2 books for {len(poly_events)} multi-outcome events...", flush=True)

    def _fetch_poly_event(ev: Dict[str, Any], ms: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        ev_id = str(ev["id"])
        tags = [str(t.get("label") or "") for t in (ev.get("tags") or []) if isinstance(t, dict)]
        cat = normalize_category(tags, ev.get("category"))
        end_ts = parse_iso_ts(ev.get("endDate"))
        days_exp = max(1.0, (end_ts - snap_ts) / 86400.0) if end_ts and end_ts > snap_ts else 30.0
        neg_aug = bool(ev.get("negRiskAugmented", False))
        # Check explicit "Other" placeholder
        has_other = any(
            "other" in str(m.get("groupItemTitle") or m.get("question") or "").lower()
            for m in ms
        )
        is_exhaustive = (not neg_aug) or has_other

        legs_out: List[Dict[str, Any]] = []
        for m in ms:
            tids_raw = m.get("clobTokenIds")
            try:
                tids = json.loads(tids_raw) if isinstance(tids_raw, str) else tids_raw
            except Exception:
                return None
            if not isinstance(tids, list) or not tids:
                return None
            bk = clob_http.get_json(f"{CLOB_BASE}/book", params={"token_id": str(tids[0])})
            if not isinstance(bk, dict):
                return None
            # Sort YES bids descending, YES asks ascending (CLOB returns bids asc, asks desc!)
            yes_bids = sorted(
                [(float(x["price"]), float(x["size"])) for x in (bk.get("bids") or []) if float(x.get("size", 0)) > 0],
                key=lambda x: -x[0],
            )
            yes_asks = sorted(
                [(float(x["price"]), float(x["size"])) for x in (bk.get("asks") or []) if float(x.get("size", 0)) > 0],
                key=lambda x: x[0],
            )
            # Exact mirrored NO asks = 1 - YES bids (verified empirically on Polymarket CLOB)
            no_asks = sorted(
                [(round(1.0 - p, 6), q) for p, q in yes_bids if 0.0 < (1.0 - p) < 1.0],
                key=lambda x: x[0],
            )
            fee_sched = m.get("feeSchedule") if isinstance(m.get("feeSchedule"), dict) else {}
            fees_en = bool(m.get("feesEnabled", False))
            fee_rate = float(fee_sched.get("rate") or 0.0) if fees_en else 0.0

            legs_out.append(
                {
                    "market_id": str(m.get("id") or ""),
                    "label": str(m.get("groupItemTitle") or m.get("question") or "")[:120],
                    "volume_usd": round(float(m.get("volumeNum") or m.get("volume") or 0.0), 2),
                    "fees_enabled": fees_en,
                    "fee_rate": fee_rate,
                    "yes_bids": yes_bids[:25],
                    "yes_asks": yes_asks[:25],
                    "no_asks": no_asks[:25],
                }
            )

        return {
            "platform": "polymarket",
            "event_id": f"poly:{ev_id}",
            "title": str(ev.get("title") or "")[:200],
            "category": cat,
            "snapshot_ts": snap_ts,
            "snapshot_utc": snap_utc.isoformat(),
            "end_ts": end_ts,
            "days_to_expiry": round(days_exp, 2),
            "mutually_exclusive": True,
            "neg_risk_augmented": neg_aug,
            "is_exhaustive": bool(is_exhaustive),
            "n_legs": len(legs_out),
            "event_volume_usd": round(float(ev.get("volume") or 0.0), 2),
            "legs": legs_out,
        }

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futs = [ex.submit(_fetch_poly_event, ev, ms) for ev, ms in poly_events]
        for fut in as_completed(futs):
            res = fut.result()
            if res is not None:
                snapshots.append(res)

    # --- B. Kalshi active mutually_exclusive multi-outcome events ---
    kalshi_events: List[Tuple[Dict[str, Any], List[Dict[str, Any]]]] = []
    seen_k_ev = set()
    cursor: Optional[str] = None
    for _ in range(8):
        params: Dict[str, Any] = {"status": "open", "limit": 200, "with_nested_markets": "true"}
        if cursor:
            params["cursor"] = cursor
        data = kalshi_http.get_json(f"{KALSHI_BASE}/events", params=params)
        if not isinstance(data, dict):
            break
        for ev in data.get("events") or []:
            ev_tkr = str(ev.get("event_ticker") or "")
            if not ev_tkr or ev_tkr in seen_k_ev or not ev.get("mutually_exclusive"):
                continue
            ms = [
                m
                for m in (ev.get("markets") or [])
                if m.get("status") in ("active", "open") and not m.get("mve_collection_ticker")
            ]
            if 3 <= len(ms) <= max_legs_per_event:
                seen_k_ev.add(ev_tkr)
                kalshi_events.append((ev, ms))
                if len(kalshi_events) >= kalshi_target_events:
                    break
        cursor = data.get("cursor")
        if not cursor or len(kalshi_events) >= kalshi_target_events:
            break

    print(f"[Live-L2] Fetching Kalshi L2 books for {len(kalshi_events)} multi-outcome events...", flush=True)

    def _fetch_kalshi_event(ev: Dict[str, Any], ms: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        ev_tkr = str(ev["event_ticker"])
        cat = normalize_category([], ev.get("category"))
        close_ts_list = [parse_iso_ts(m.get("close_time")) for m in ms]
        close_ts_valid = [t for t in close_ts_list if t is not None and t > snap_ts]
        end_ts = min(close_ts_valid) if close_ts_valid else None
        days_exp = max(1.0, (end_ts - snap_ts) / 86400.0) if end_ts else 30.0
        is_exh = _classify_kalshi_exhaustiveness(ev, ms)

        legs_out: List[Dict[str, Any]] = []
        tot_vol = 0.0
        for m in ms:
            tkr = str(m["ticker"])
            ob = kalshi_http.get_json(f"{KALSHI_BASE}/markets/{tkr}/orderbook")
            if not isinstance(ob, dict):
                return None
            fp = ob.get("orderbook_fp") or {}
            # Kalshi orderbook_fp has YES bids (`yes_dollars`) and NO bids (`no_dollars`)
            yes_bids = sorted(
                [(float(p), float(q)) for p, q in (fp.get("yes_dollars") or []) if float(q) > 0 and 0.0 < float(p) < 1.0],
                key=lambda x: -x[0],
            )
            no_bids = sorted(
                [(float(p), float(q)) for p, q in (fp.get("no_dollars") or []) if float(q) > 0 and 0.0 < float(p) < 1.0],
                key=lambda x: -x[0],
            )
            # YES ask = 1 - NO bid; NO ask = 1 - YES bid
            yes_asks = sorted(
                [(round(1.0 - p, 6), q) for p, q in no_bids if 0.0 < (1.0 - p) < 1.0],
                key=lambda x: x[0],
            )
            no_asks = sorted(
                [(round(1.0 - p, 6), q) for p, q in yes_bids if 0.0 < (1.0 - p) < 1.0],
                key=lambda x: x[0],
            )
            vol = float(m.get("volume_fp") or m.get("volume") or 0.0)
            tot_vol += vol
            legs_out.append(
                {
                    "market_id": tkr,
                    "label": str(m.get("yes_sub_title") or m.get("subtitle") or m.get("title") or tkr)[:120],
                    "volume_usd": round(vol, 2),
                    "fees_enabled": True,
                    "fee_rate": 0.07,
                    "yes_bids": yes_bids[:25],
                    "yes_asks": yes_asks[:25],
                    "no_asks": no_asks[:25],
                }
            )

        return {
            "platform": "kalshi",
            "event_id": f"kalshi:{ev_tkr}",
            "title": str(ev.get("title") or ev_tkr)[:200],
            "category": cat,
            "snapshot_ts": snap_ts,
            "snapshot_utc": snap_utc.isoformat(),
            "end_ts": end_ts,
            "days_to_expiry": round(days_exp, 2),
            "mutually_exclusive": True,
            "neg_risk_augmented": False,
            "is_exhaustive": bool(is_exh),
            "n_legs": len(legs_out),
            "event_volume_usd": round(tot_vol, 2),
            "legs": legs_out,
        }

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futs = [ex.submit(_fetch_kalshi_event, ev, ms) for ev, ms in kalshi_events]
        for fut in as_completed(futs):
            res = fut.result()
            if res is not None:
                snapshots.append(res)

    print(
        f"[Live-L2] Collected {len(snapshots)} live multi-outcome L2 events "
        f"(poly={sum(1 for s in snapshots if s['platform']=='polymarket')}, "
        f"kalshi={sum(1 for s in snapshots if s['platform']=='kalshi')}).",
        flush=True,
    )
    return snapshots


# ---------------------------------------------------------------------------
# 4. Chronological Physical Split (Earliest 70% DEV / Latest 30% SEALED)
# ---------------------------------------------------------------------------

def split_chronological_physical(
    all_records: List[Dict[str, Any]],
    dev_fraction: float = 0.70,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], Dict[str, Any]]:
    """Strictly sort ALL settled markets by `unlock_ts` and split earliest 70% DEV / latest 30% SEALED.

    Guarantees:
    1. Deduplicated by (platform, market_id).
    2. Zero event_cluster_id overlap across DEV and SEALED.
    3. Strict chronological order: max(DEV.unlock_ts) < min(SEALED.unlock_ts).
       Any market belonging to a cluster that straddles the cutoff is dropped from DEV
       and assigned cleanly to SEALED ONLY IF its unlock_ts >= cutoff_ts; straddling early
       markets from a SEALED cluster are excluded to preserve BOTH zero cluster overlap
       AND strict chronological separation.
    """
    dedup: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for rec in all_records:
        key = (rec["platform"], rec["market_id"])
        if key not in dedup:
            dedup[key] = rec

    ordered = sorted(
        dedup.values(),
        key=lambda r: (int(r["unlock_ts"]), int(r["anchor_ts"]), r["platform"], r["market_id"]),
    )
    n_tot = len(ordered)
    if n_tot < 10:
        raise RuntimeError(f"Insufficient settled markets collected: {n_tot}")

    split_idx = int(round(n_tot * dev_fraction))
    cutoff_ts = int(ordered[split_idx]["unlock_ts"])

    # Determine cluster max unlock_ts
    cluster_min_u: Dict[str, int] = {}
    cluster_max_u: Dict[str, int] = {}
    for r in ordered:
        cid = r["event_cluster_id"]
        u = int(r["unlock_ts"])
        cluster_min_u[cid] = min(cluster_min_u.get(cid, u), u)
        cluster_max_u[cid] = max(cluster_max_u.get(cid, u), u)

    dev_recs: List[Dict[str, Any]] = []
    sealed_recs: List[Dict[str, Any]] = []
    dropped_straddlers = 0

    for r in ordered:
        cid = r["event_cluster_id"]
        u = int(r["unlock_ts"])
        if cluster_max_u[cid] < cutoff_ts:
            dev_recs.append(r)
        elif cluster_min_u[cid] >= cutoff_ts:
            sealed_recs.append(r)
        else:
            # Cluster straddles the exact chronological boundary:
            # keep post-cutoff legs in SEALED, drop pre-cutoff legs so zero cluster overlap
            # AND strict max(DEV.unlock_ts) < min(SEALED.unlock_ts) both hold simultaneously!
            if u >= cutoff_ts:
                sealed_recs.append(r)
            else:
                dropped_straddlers += 1

    dev_clusters = {r["event_cluster_id"] for r in dev_recs}
    sealed_clusters = {r["event_cluster_id"] for r in sealed_recs}
    assert dev_clusters.isdisjoint(sealed_clusters), "Cluster overlap detected across DEV/SEALED!"
    assert max(r["unlock_ts"] for r in dev_recs) < min(r["unlock_ts"] for r in sealed_recs), (
        "Chronological boundary violated!"
    )

    meta = {
        "total_dedup_before_boundary": n_tot,
        "dropped_boundary_straddlers": dropped_straddlers,
        "cutoff_ts": cutoff_ts,
        "cutoff_utc": datetime.fromtimestamp(cutoff_ts, tz=timezone.utc).isoformat(),
        "dev_count": len(dev_recs),
        "sealed_count": len(sealed_recs),
        "dev_fraction_actual": round(len(dev_recs) / max(len(dev_recs) + len(sealed_recs), 1), 4),
        "dev_clusters": len(dev_clusters),
        "sealed_clusters": len(sealed_clusters),
        "cluster_overlap_count": 0,
        "dev_min_unlock_utc": datetime.fromtimestamp(min(r["unlock_ts"] for r in dev_recs), tz=timezone.utc).isoformat(),
        "dev_max_unlock_utc": datetime.fromtimestamp(max(r["unlock_ts"] for r in dev_recs), tz=timezone.utc).isoformat(),
        "sealed_min_unlock_utc": datetime.fromtimestamp(min(r["unlock_ts"] for r in sealed_recs), tz=timezone.utc).isoformat(),
        "sealed_max_unlock_utc": datetime.fromtimestamp(max(r["unlock_ts"] for r in sealed_recs), tz=timezone.utc).isoformat(),
        "dev_by_platform": {
            "polymarket": sum(1 for r in dev_recs if r["platform"] == "polymarket"),
            "kalshi": sum(1 for r in dev_recs if r["platform"] == "kalshi"),
        },
        "sealed_by_platform": {
            "polymarket": sum(1 for r in sealed_recs if r["platform"] == "polymarket"),
            "kalshi": sum(1 for r in sealed_recs if r["platform"] == "kalshi"),
        },
    }
    return dev_recs, sealed_recs, meta


def write_jsonl_and_tar(records: List[Dict[str, Any]], jsonl_path: Path, tar_path: Path, seal_readonly: bool = False) -> Dict[str, str]:
    """Write JSONL and compressed tar.gz archive; optionally chmod 0444 to seal OOS."""
    jsonl_path.parent.mkdir(parents=True, exist_ok=True)
    # Remove read-only lock if re-collecting intentionally before sealing
    for p in (jsonl_path, tar_path):
        if p.exists():
            os.chmod(p, stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH)

    with jsonl_path.open("w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=True, separators=(",", ":")) + "\n")

    with tarfile.open(tar_path, "w:gz") as tf:
        tf.add(jsonl_path, arcname=jsonl_path.name)

    hashes = {
        jsonl_path.name: sha256_file(jsonl_path),
        tar_path.name: sha256_file(tar_path),
    }

    if seal_readonly:
        for p in (jsonl_path, tar_path):
            os.chmod(p, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    return hashes


def main() -> int:
    if platform.system() == "Darwin":
        raise RuntimeError(
            "Track 3 real-data collection is forbidden on local macOS (Darwin); "
            "run on remote gcp host under /var/lib/alpha-lab/."
        )
    parser = argparse.ArgumentParser(description="Collect Track 3 Polymarket + Kalshi datasets on GCP.")
    parser.add_argument("--dev-dir", default="/var/lib/alpha-lab/track3_dev")
    parser.add_argument("--sealed-dir", default="/var/lib/alpha-lab/track3_sealed")
    parser.add_argument("--poly-target", type=int, default=1000)
    parser.add_argument("--kalshi-target", type=int, default=650)
    parser.add_argument("--live-poly-events", type=int, default=65)
    parser.add_argument("--live-kalshi-events", type=int, default=65)
    args = parser.parse_args()

    t0 = time.time()
    dev_dir = Path(args.dev_dir)
    sealed_dir = Path(args.sealed_dir)
    dev_dir.mkdir(parents=True, exist_ok=True)
    sealed_dir.mkdir(parents=True, exist_ok=True)

    poly_settled = collect_polymarket_settled(target_markets=args.poly_target)
    kalshi_settled = collect_kalshi_settled(target_markets=args.kalshi_target)
    all_settled = poly_settled + kalshi_settled

    dev_recs, sealed_recs, split_meta = split_chronological_physical(all_settled, dev_fraction=0.70)

    dev_hashes = write_jsonl_and_tar(
        dev_recs,
        dev_dir / "settled_markets_dev.jsonl",
        dev_dir / "settled_markets_dev.tar.gz",
        seal_readonly=False,
    )
    sealed_hashes = write_jsonl_and_tar(
        sealed_recs,
        sealed_dir / "settled_markets_sealed.jsonl",
        sealed_dir / "settled_markets_sealed.tar.gz",
        seal_readonly=True,
    )

    live_snaps = collect_live_multi_outcome_snapshots(
        poly_target_events=args.live_poly_events,
        kalshi_target_events=args.live_kalshi_events,
    )
    live_hashes = write_jsonl_and_tar(
        live_snaps,
        dev_dir / "live_multi_outcome_snapshot.jsonl",
        dev_dir / "live_multi_outcome_snapshot.tar.gz",
        seal_readonly=False,
    )

    manifest = {
        "collector": "fetch_prediction_markets.py",
        "collected_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_sec": round(time.time() - t0, 2),
        "split_summary": split_meta,
        "sealed_touch_count": 0,
        "sealed_status": "SEALED_READONLY_0444_NEVER_EVALUATED",
        "live_multi_outcome_summary": {
            "total_events": len(live_snaps),
            "polymarket_events": sum(1 for s in live_snaps if s["platform"] == "polymarket"),
            "kalshi_events": sum(1 for s in live_snaps if s["platform"] == "kalshi"),
            "exhaustive_events": sum(1 for s in live_snaps if s["is_exhaustive"]),
            "total_legs": sum(int(s["n_legs"]) for s in live_snaps),
        },
        "sha256": {
            "dev": dev_hashes,
            "sealed": sealed_hashes,
            "live_snapshot": live_hashes,
        },
    }
    manifest_path = dev_dir / "collection_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
    print(json.dumps(manifest, indent=2, ensure_ascii=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
