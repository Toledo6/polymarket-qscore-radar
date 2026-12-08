"""Auto-rotation MM loop (the speed lever for low-comp new-pool windows).

Comp 0.4-1 pools pay 29-41%/day net at $50/pool but live only 3-7 days; the
human /qquote confirm latency can eat the window. This loop removes it:

each cycle (default = cron cadence):
1. record snapshot comp/eligibility into `pool_comp_history` and rank gate pools
   at the ACTUAL per-pool budget using rolling-median comp + min-eligible-frames
   filter + min-dwell hysteresis (prevents 5-min single-snapshot comp churn)
2. reconcile live legs against the exchange open-order set: terminated legs ->
   drop; partial or off-target legs -> cancel, then re-quote (astra #2/#4)
3. place two-sided postOnly quotes on new targets, unattributed
   (builder_code=None, own-MM wallet isolated, astra #8), gated by the per-pool
   budget, the total capital cap and the collateral balance (astra #3)
4. persist the live leg map (auto_mm_live) and dwell state (auto_mm_dwell)

Started by main.py post_init when AUTO_MM_ENABLED=true; runs until shutdown.
"""

from __future__ import annotations

import asyncio
import json
import logging
import statistics
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Set, Tuple

import quote_engine as qe
from execution import (
    audit_pair,
    cancel_orders,
    classify_order_response,
    collateral_balance,
    list_open_orders,
    plan_two_sided_quote,
    place_two_sided,
)

log = logging.getLogger(__name__)

LIVE_STATE_KEY = "auto_mm_live"
DWELL_STATE_KEY = "auto_mm_dwell"

# Churn-control defaults (can be overridden via BotConfig attributes if present)
DEFAULT_MIN_DWELL_CYCLES = 6      # 6 x 300s = 30 min minimum dwell unless risk/cliff exit
DEFAULT_COMP_WINDOW = 6           # rolling median window (snapshots)
DEFAULT_MIN_ELIGIBLE_FRAMES = 2   # new challenger must be eligible in >=2 recent frames
DEFAULT_HYSTERESIS_RATIO = 1.25   # post-dwell challenger must beat incumbent by >25%
DEFAULT_HISTORY_RETENTION = 24    # max distinct snapshot timestamps retained in SQLite

_COMP_HISTORY_SCHEMA = """
CREATE TABLE IF NOT EXISTS pool_comp_history (
    condition_id TEXT NOT NULL,
    ts TEXT NOT NULL,
    comp REAL,
    eligible INTEGER NOT NULL,
    PRIMARY KEY (condition_id, ts)
);
CREATE INDEX IF NOT EXISTS idx_pool_comp_history_cid_ts
    ON pool_comp_history(condition_id, ts DESC);
"""


def ensure_comp_history_table(db: Any) -> None:
    """Create pool_comp_history in state.db when absent."""
    if db is None:
        return
    db.executescript(_COMP_HISTORY_SCHEMA)
    db.commit()


def record_comp_history(
    db: Any,
    rows: List[Dict[str, Any]],
    *,
    max_timestamps: int = DEFAULT_HISTORY_RETENTION,
) -> int:
    """Persist latest snapshot's (condition_id, ts, comp, eligible) into SQLite."""
    if db is None or not rows:
        return 0
    ts = qe.latest_ts(rows)
    if not ts:
        return 0
    ensure_comp_history_table(db)
    batch = []
    for r in rows:
        if str(r.get("ts", "")) != ts:
            continue
        cid = str(r.get("condition_id") or "")
        if not cid:
            continue
        comp_raw = r.get("comp")
        comp_val: Optional[float] = None
        if isinstance(comp_raw, (int, float)):
            comp_val = float(comp_raw)
        elif comp_raw is not None:
            try:
                comp_val = float(comp_raw)
            except (TypeError, ValueError):
                comp_val = None
        elig = 1 if (r.get("flags") or {}).get("eligible") else 0
        batch.append((cid, ts, comp_val, elig))
    if not batch:
        return 0
    db.executemany(
        "INSERT OR REPLACE INTO pool_comp_history(condition_id, ts, comp, eligible) "
        "VALUES(?,?,?,?)",
        batch,
    )
    if max_timestamps > 0:
        db.execute(
            "DELETE FROM pool_comp_history WHERE ts NOT IN ("
            "  SELECT DISTINCT ts FROM pool_comp_history ORDER BY ts DESC LIMIT ?"
            ")",
            (max_timestamps,),
        )
    db.commit()
    return len(batch)


def load_comp_stats(
    db: Any,
    condition_ids: Iterable[str],
    *,
    window: int = DEFAULT_COMP_WINDOW,
) -> Tuple[Dict[str, Tuple[Optional[float], int]], int]:
    """Return ({cid: (rolling_median_comp, eligible_frames_in_window)}, total_distinct_ts)."""
    if db is None:
        return {}, 0
    ensure_comp_history_table(db)
    ts_rows = db.execute(
        "SELECT DISTINCT ts FROM pool_comp_history ORDER BY ts DESC LIMIT ?",
        (max(int(window), 1),),
    ).fetchall()
    recent_tss = [str(r[0]) for r in ts_rows]
    if not recent_tss:
        return {}, 0

    cids = [str(c) for c in set(condition_ids) if c]
    if not cids:
        return {}, len(recent_tss)

    stats: Dict[str, Tuple[Optional[float], int]] = {}
    ts_placeholders = ",".join("?" for _ in recent_tss)
    # Chunk condition_ids to stay safely below SQLite parameter limits.
    chunk_size = 400
    for i in range(0, len(cids), chunk_size):
        chunk = cids[i : i + chunk_size]
        cid_placeholders = ",".join("?" for _ in chunk)
        sql = (
            "SELECT condition_id, comp, eligible FROM pool_comp_history "
            f"WHERE ts IN ({ts_placeholders}) AND condition_id IN ({cid_placeholders})"
        )
        grouped: Dict[str, List[Tuple[Optional[float], int]]] = {}
        for cid, comp_val, elig in db.execute(sql, recent_tss + chunk).fetchall():
            grouped.setdefault(str(cid), []).append((comp_val, int(elig)))
        for cid, entries in grouped.items():
            elig_entries = [c for c, e in entries if e == 1]
            elig_comps = [float(c) for c in elig_entries if c is not None]
            med = float(statistics.median(elig_comps)) if elig_comps else None
            stats[cid] = (med, len(elig_entries))
    return stats, len(recent_tss)


def _estimate_at_budget(
    row: Dict[str, Any],
    budget: float,
    retreat: float,
    comp_override: Optional[float] = None,
) -> Dict[str, Any]:
    comp = row.get("comp") if comp_override is None else comp_override
    return qe.estimate_quote(
        float(row.get("daily_rate") or 0),
        int(row.get("min_size") or 0),
        float(row.get("max_spread_cents") or 0),
        retreat,
        comp,
        budget,
        eta=qe.ETA_ONLINE,
    )


def select_targets(
    rows: List[Dict[str, Any]],
    top_k: int,
    gate_usd: float,
    budget: float,
    retreat: float,
    *,
    live_cids: Optional[Set[str]] = None,
    dwell_cycles: Optional[Mapping[str, int]] = None,
    min_dwell_cycles: int = DEFAULT_MIN_DWELL_CYCLES,
    comp_stats: Optional[Mapping[str, Tuple[Optional[float], int]]] = None,
    total_history_frames: int = 0,
    min_eligible_frames: int = DEFAULT_MIN_ELIGIBLE_FRAMES,
    hysteresis_ratio: float = DEFAULT_HYSTERESIS_RATIO,
) -> List[Tuple[Dict[str, Any], float]]:
    """Select top-K pools at ACTUAL budget with rolling-median comp and min-dwell hysteresis.

    - Ranks ALL eligible+affordable latest-snapshot pools by actual-budget payout
      (fixes the $200 snapshot-ranking bias from qe.rank_pools).
    - Uses rolling-median `comp` from `comp_stats` when available, and requires new
      challengers to be eligible in >= min(min_eligible_frames, total_history_frames)
      recent snapshots (filters freshly-narrowed spread low-comp mirages).
    - Keeps healthy live incumbents (`eligible`, `affordable`, payout >= CLIFF_USD)
      for at least `min_dwell_cycles` cycles; after min dwell, rotates only if a
      challenger beats the incumbent by > `hysteresis_ratio`.
    """
    if not rows or top_k <= 0:
        return []
    ts = qe.latest_ts(rows)
    latest = [r for r in rows if r.get("ts") == ts]
    if not latest:
        return []

    live_set = set(live_cids or ())
    dwell_map = dict(dwell_cycles or {})
    stats_map = comp_stats or {}
    # Cold-start guard: on frame 1 of a fresh DB don't require 2 frames.
    req_frames = (
        min(max(int(min_eligible_frames), 1), int(total_history_frames))
        if total_history_frames > 0
        else 1
    )

    latest_by_cid: Dict[str, Dict[str, Any]] = {}
    eval_by_cid: Dict[str, Dict[str, Any]] = {}
    challengers: List[Tuple[float, Dict[str, Any]]] = []

    for r in latest:
        cid = str(r.get("condition_id") or "")
        if not cid:
            continue
        latest_by_cid[cid] = r
        if not (r.get("flags") or {}).get("eligible"):
            continue

        med_comp, elig_frames = stats_map.get(cid, (None, 1))
        q_eff = _estimate_at_budget(r, budget, retreat, comp_override=med_comp)
        q_inst = _estimate_at_budget(r, budget, retreat, comp_override=None)
        p_eff = float(q_eff.get("payout_daily_usd") or 0.0)
        p_inst = float(q_inst.get("payout_daily_usd") or 0.0)
        affordable = bool(q_eff.get("affordable")) and bool(q_inst.get("affordable"))
        # Escape hatch check: cliff (< $1.00) or unaffordable -> cannot stay incumbent
        healthy = affordable and (p_eff >= qe.CLIFF_USD) and (p_inst >= qe.CLIFF_USD)
        eval_by_cid[cid] = {
            "row": r,
            "p_eff": p_eff,
            "p_inst": p_inst,
            "affordable": affordable,
            "healthy": healthy,
            "elig_frames": elig_frames,
        }
        if (
            affordable
            and p_eff >= gate_usd
            and (cid in live_set or elig_frames >= req_frames)
        ):
            challengers.append((p_eff, r))

    challengers.sort(key=lambda x: (-x[0], str(x[1].get("condition_id", ""))))

    # 1. Partition live incumbents into locked (< min_dwell) vs mature (>= min_dwell)
    locked: List[Tuple[Dict[str, Any], float]] = []
    mature: List[Tuple[str, Dict[str, Any], float]] = []
    for cid in sorted(live_set):
        ev = eval_by_cid.get(cid)
        if ev is None or not ev["healthy"]:
            # Escape hatch: missing from snapshot, ineligible, unaffordable, or cliff
            continue
        cycles = int(dwell_map.get(cid, 1))
        if cycles < min_dwell_cycles:
            locked.append((ev["row"], ev["p_eff"]))
        else:
            mature.append((cid, ev["row"], ev["p_eff"]))

    # Keep highest-paying locked incumbents if > top_k
    locked.sort(key=lambda x: -x[1])
    selected: List[Tuple[Dict[str, Any], float]] = locked[:top_k]
    selected_cids: Set[str] = {str(r["condition_id"]) for r, _ in selected}

    # 2. For mature incumbents, keep unless an unselected challenger beats by hysteresis_ratio
    mature.sort(key=lambda x: -x[2])
    unused_challengers = [
        (p, r) for p, r in challengers if str(r["condition_id"]) not in selected_cids
    ]
    ratio = max(float(hysteresis_ratio), 1.0)
    for cid, row, p_inc in mature:
        if len(selected) >= top_k:
            break
        # Find strongest non-live challenger not yet chosen
        best_non_live = next(
            ((p, r) for p, r in unused_challengers if str(r["condition_id"]) not in live_set),
            None,
        )
        if best_non_live is not None and best_non_live[0] > p_inc * ratio:
            p_ch, r_ch = best_non_live
            ch_cid = str(r_ch["condition_id"])
            selected.append((r_ch, p_ch))
            selected_cids.add(ch_cid)
            unused_challengers = [
                (p, r) for p, r in unused_challengers if str(r["condition_id"]) != ch_cid
            ]
        else:
            selected.append((row, p_inc))
            selected_cids.add(cid)
            unused_challengers = [
                (p, r) for p, r in unused_challengers if str(r["condition_id"]) != cid
            ]

    # 3. Fill any remaining slots with top actual-budget challengers
    for p_ch, r_ch in challengers:
        if len(selected) >= top_k:
            break
        ch_cid = str(r_ch["condition_id"])
        if ch_cid in selected_cids:
            continue
        selected.append((r_ch, p_ch))
        selected_cids.add(ch_cid)

    return selected


class AutoMM:
    def __init__(self, cfg, store, vault, stack_getter):
        self.cfg = cfg
        self.store = store
        self.vault = vault
        self.stack_getter = stack_getter
        self._mem_history: List[Tuple[str, Dict[str, Tuple[Optional[float], int]]]] = []
        db = getattr(self.vault, "db", None)
        if db is not None:
            ensure_comp_history_table(db)

    def _live(self) -> Dict[str, Any]:
        raw = self.vault.get_state(LIVE_STATE_KEY)
        try:
            return json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            return {}

    def _dwell(self) -> Dict[str, Dict[str, Any]]:
        raw = self.vault.get_state(DWELL_STATE_KEY)
        try:
            data = json.loads(raw) if raw else {}
            return data if isinstance(data, dict) else {}
        except json.JSONDecodeError:
            return {}

    def _update_comp_history(
        self, rows: List[Dict[str, Any]], window: int
    ) -> Tuple[Dict[str, Tuple[Optional[float], int]], int]:
        db = getattr(self.vault, "db", None)
        cids = [str(r.get("condition_id") or "") for r in rows if r.get("condition_id")]
        if db is not None:
            record_comp_history(db, rows, max_timestamps=max(window * 4, DEFAULT_HISTORY_RETENTION))
            return load_comp_stats(db, cids, window=window)

        # In-memory fallback for tests using a mock vault without .db
        ts = qe.latest_ts(rows)
        if ts:
            snap: Dict[str, Tuple[Optional[float], int]] = {}
            for r in rows:
                if str(r.get("ts", "")) != ts:
                    continue
                cid = str(r.get("condition_id") or "")
                if not cid:
                    continue
                c_raw = r.get("comp")
                c_val = float(c_raw) if isinstance(c_raw, (int, float)) else None
                elig = 1 if (r.get("flags") or {}).get("eligible") else 0
                snap[cid] = (c_val, elig)
            self._mem_history = [(t, s) for t, s in self._mem_history if t != ts]
            self._mem_history.append((ts, snap))
            self._mem_history = self._mem_history[-max(window, 1) :]
        recent = self._mem_history[-max(window, 1) :]
        stats: Dict[str, Tuple[Optional[float], int]] = {}
        for cid in set(cids):
            elig_comps: List[float] = []
            elig_cnt = 0
            for _, snap in recent:
                if cid in snap:
                    c_val, elig = snap[cid]
                    if elig == 1:
                        elig_cnt += 1
                        if c_val is not None:
                            elig_comps.append(c_val)
            med = float(statistics.median(elig_comps)) if elig_comps else None
            stats[cid] = (med, elig_cnt)
        return stats, len(recent)

    async def _open_order_ids(self, stack) -> Optional[Set[str]]:
        try:
            orders = await list_open_orders(stack)
            return {str(o.id) for o in orders}
        except Exception as e:
            log.warning("auto-mm open-orders fetch failed (reconcile deferred): %s", e)
            return None

    async def cycle(self) -> Dict[str, List[str]]:
        cfg = self.cfg
        stack = await self.stack_getter()
        rows = self.store.latest_rows()
        live = self._live()
        dwell = self._dwell()

        min_dwell = int(getattr(cfg, "auto_min_dwell_cycles", DEFAULT_MIN_DWELL_CYCLES))
        comp_window = int(getattr(cfg, "auto_comp_window", DEFAULT_COMP_WINDOW))
        min_elig_frames = int(getattr(cfg, "auto_min_eligible_frames", DEFAULT_MIN_ELIGIBLE_FRAMES))
        hyst_ratio = float(getattr(cfg, "auto_hysteresis_ratio", DEFAULT_HYSTERESIS_RATIO))

        comp_stats, total_frames = self._update_comp_history(rows, window=comp_window)
        dwell_counts = {
            cid: int((dwell.get(cid) or {}).get("cycles", 1))
            for cid in live
            if any(l.get("order_id") for l in (live[cid].get("legs") or []))
        }
        active_live_cids = set(dwell_counts.keys())

        targets = select_targets(
            rows,
            cfg.auto_top_k,
            qe.SELECT_GATE_USD,
            cfg.auto_budget_per_pool,
            cfg.retreat,
            live_cids=active_live_cids,
            dwell_cycles=dwell_counts,
            min_dwell_cycles=min_dwell,
            comp_stats=comp_stats,
            total_history_frames=total_frames,
            min_eligible_frames=min_elig_frames,
            hysteresis_ratio=hyst_ratio,
        )
        target_ids = {str(r["condition_id"]) for r, _ in targets}
        actions: Dict[str, List[str]] = {"canceled": [], "placed": [], "dropped": [], "held": []}
        open_ids = await self._open_order_ids(stack)
        now_ts = datetime.now(timezone.utc).isoformat()

        # reconcile: keep fully-live on-target legs; cancel terminated/partial/off-target
        committed = 0.0
        for cid in list(live):
            rec = live[cid]
            legs = rec.get("legs") or []
            known = [str(l["order_id"]) for l in legs if l.get("order_id")]
            if cid in target_ids and known and open_ids is not None and set(known) <= open_ids:
                committed += float(rec.get("total_cost") or 0.0)
                prev_d = dwell.get(cid) or {"entered_ts": rec.get("ts") or now_ts, "cycles": 1}
                dwell[cid] = {
                    "entered_ts": prev_d.get("entered_ts") or now_ts,
                    "cycles": int(prev_d.get("cycles", 1)) + 1,
                    "last_cycle_ts": now_ts,
                }
                actions["held"].append(cid)
                continue
            if cid in target_ids and known and open_ids is None:
                committed += float(rec.get("total_cost") or 0.0)  # unknown: stay conservative
                prev_d = dwell.get(cid) or {"entered_ts": rec.get("ts") or now_ts, "cycles": 1}
                dwell[cid] = {
                    "entered_ts": prev_d.get("entered_ts") or now_ts,
                    "cycles": int(prev_d.get("cycles", 1)) + 1,
                    "last_cycle_ts": now_ts,
                }
                actions["held"].append(cid)
                continue
            if known:
                still = [o for o in known if open_ids is None or o in open_ids]
                try:
                    await cancel_orders(stack, still)
                except Exception as e:
                    log.warning("auto-mm cancel failed for %s: %s", cid, e)
                    continue
                actions["canceled"].append(cid)
                live.pop(cid, None)
                dwell.pop(cid, None)
            else:
                live.pop(cid, None)  # unfunded reject / no legs: re-place below
                dwell.pop(cid, None)

        # Prune stale dwell keys no longer in live
        for cid in list(dwell):
            if cid not in live:
                dwell.pop(cid, None)

        bal: Optional[float] = None
        try:
            b = await collateral_balance(stack)
            bal = float(b.balance) / 1e6
        except Exception as e:
            log.warning("auto-mm balance fetch failed: %s", e)
        cap = cfg.auto_total_cap_pusd or (cfg.auto_top_k * cfg.auto_budget_per_pool)

        for row, _payout in targets:
            cid = str(row["condition_id"])
            if cid in live:
                continue
            try:
                book = await stack.public_client.get_order_book(
                    token_id=row.get("yes_token")
                )
                plan = plan_two_sided_quote(
                    row, book, retreat=cfg.retreat, budget=cfg.auto_budget_per_pool
                )
            except Exception as e:
                log.warning("auto-mm quote failed for %s: %s", cid, e)
                continue
            if plan is None:
                continue
            cost = float(plan.total_cost)
            if committed + cost > cap:
                log.info(
                    "auto-mm cap gate: %s needs %.2f, committed %.2f, cap %.2f",
                    cid, cost, committed, cap,
                )
                continue
            if bal is not None and bal < cost:
                log.info("auto-mm balance gate: %s needs %.2f, balance %.2f", cid, cost, bal)
                continue
            try:
                results = await place_two_sided(stack, plan, builder_code=None)
            except Exception as e:
                log.warning("auto-mm place failed for %s: %s", cid, e)
                continue
            ts = datetime.now(timezone.utc).isoformat()
            audit_pair(self.vault, ts, plan, results)
            legs = []
            for side, price, resp in results:
                kind, detail = classify_order_response(resp)
                legs.append({
                    "side": side,
                    "price": str(price),
                    "token_id": plan.yes_token if side == "YES" else plan.no_token,
                    "order_id": detail if kind == "ACCEPTED" else None,
                    "status": kind,
                })
            live[cid] = {
                "legs": legs,
                "total_cost": cost,
                "ts": ts,
                "question": str(row.get("question", ""))[:60],
            }
            if any(l.get("order_id") for l in legs):
                dwell[cid] = {"entered_ts": ts, "cycles": 1, "last_cycle_ts": ts}
            committed += cost
            actions["placed"].append(cid)

        self.vault.set_state(LIVE_STATE_KEY, json.dumps(live))
        self.vault.set_state(DWELL_STATE_KEY, json.dumps(dwell))
        log.info(
            "auto-mm cycle: targets=%d held=%s canceled=%s placed=%s committed=%.2f dwell=%s",
            len(targets),
            actions["held"],
            actions["canceled"],
            actions["placed"],
            committed,
            {k[:10]: v.get("cycles") for k, v in dwell.items()},
        )
        return actions

    async def run(self) -> None:
        while True:
            try:
                await self.cycle()
            except Exception:
                log.exception("auto-mm cycle failed")
            await asyncio.sleep(self.cfg.auto_rotate_interval_s)
