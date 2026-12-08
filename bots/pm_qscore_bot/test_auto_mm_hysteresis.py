"""Unit tests for auto_mm churn hysteresis, rolling-median comp, and $30 budget ranking."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

# Allow running either from qscore_bot/ directly or from staging directory
# (ensure HERE takes precedence over LIVE_BOT_DIR when staged).
HERE = Path(__file__).resolve().parent
LIVE_BOT_DIR = Path("/var/lib/alpha-lab/track3_dev/qscore_bot")
for p in (str(LIVE_BOT_DIR), str(HERE)):
    if p in sys.path:
        sys.path.remove(p)
    sys.path.insert(0, p)

import auto_mm  # noqa: E402
import quote_engine as qe  # noqa: E402


def _make_row(
    cid: str,
    *,
    ts: str = "2026-12-08T10:00:00+00:00",
    daily_rate: float = 60.0,
    min_size: int = 20,
    max_spread_cents: float = 5.0,
    comp: float = 0.6,
    mid: float = 0.50,
    eligible: bool = True,
    snap_budget: float = 200.0,
    question: str = "",
) -> dict:
    q200 = qe.estimate_quote(
        daily_rate, min_size, max_spread_cents, 0.33, comp, snap_budget, eta=qe.ETA_ONLINE
    )
    return {
        "ts": ts,
        "condition_id": cid,
        "question": question or f"Pool {cid}",
        "daily_rate": daily_rate,
        "min_size": min_size,
        "max_spread_cents": max_spread_cents,
        "comp": comp,
        "yes_token": f"yes_{cid}",
        "no_token": f"no_{cid}",
        "flags": {"eligible": eligible, "slow_info": True},
        "book": {"mid": mid},
        "quote": q200,
    }


class _SQLiteTestVault:
    """Minimal real-SQLite vault matching wallet_vault.Vault interface (no secrets needed)."""

    def __init__(self, path: Path):
        self.db = sqlite3.connect(str(path))
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS orders_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                tg_user_id INTEGER,
                order_id TEXT,
                token_id TEXT,
                side TEXT,
                price TEXT,
                size TEXT,
                status TEXT,
                code TEXT,
                message TEXT
            );
            """
        )
        self.db.commit()

    def get_state(self, k: str):
        row = self.db.execute("SELECT v FROM state WHERE k=?", (k,)).fetchone()
        return row[0] if row else None

    def set_state(self, k: str, v: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO state(k, v) VALUES(?,?)", (k, v))
        self.db.commit()

    def audit_order(self, ts: str, **kwargs) -> None:
        self.db.execute(
            "INSERT INTO orders_audit(ts, tg_user_id, order_id, token_id, side, price, size, status, code, message) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                ts,
                kwargs.get("tg_user_id"),
                kwargs.get("order_id"),
                kwargs.get("token_id"),
                kwargs.get("side"),
                kwargs.get("price"),
                kwargs.get("size"),
                kwargs.get("status"),
                kwargs.get("code"),
                kwargs.get("message"),
            ),
        )
        self.db.commit()

    def close(self) -> None:
        self.db.close()


class TestAutoMMHysteresis(unittest.TestCase):
    def test_true_budget_ranking_beats_200_snapshot_bias(self):
        """Reproduces live 10:35 case: pool A wins at $200, pool B wins at $30."""
        pool_a = _make_row("0x02da", daily_rate=56.0, max_spread_cents=6.5, comp=0.594169)
        pool_b = _make_row("0x01bc", daily_rate=50.0, max_spread_cents=4.5, comp=0.41496)
        # Confirm $200 snapshot ranks A ahead of B, while $30 ranks B ahead of A
        self.assertGreater(qe.payout(pool_a), qe.payout(pool_b))

        picked = auto_mm.select_targets([pool_a, pool_b], 1, qe.SELECT_GATE_USD, 30.0, 0.33)
        self.assertEqual(len(picked), 1)
        self.assertEqual(picked[0][0]["condition_id"], "0x01bc")

    def test_min_dwell_blocks_early_churn_and_hysteresis_applies_post_dwell(self):
        """Incumbent stays for <6 cycles even if challenger is 3x better; post-dwell needs >1.25x."""
        inc = _make_row("0xinc", daily_rate=50.0, comp=1.0)
        huge_ch = _make_row("0xhuge", daily_rate=150.0, comp=0.5)
        small_ch = _make_row("0xsmall", daily_rate=55.0, comp=1.0)  # only +10%

        # Dwell=3 (<6): incumbent stays despite huge challenger
        picked_locked = auto_mm.select_targets(
            [inc, huge_ch],
            1,
            qe.SELECT_GATE_USD,
            30.0,
            0.33,
            live_cids={"0xinc"},
            dwell_cycles={"0xinc": 3},
            min_dwell_cycles=6,
        )
        self.assertEqual(picked_locked[0][0]["condition_id"], "0xinc")

        # Dwell=6 (>=6) with only +10% challenger (<1.25x): incumbent still stays
        picked_hyst = auto_mm.select_targets(
            [inc, small_ch],
            1,
            qe.SELECT_GATE_USD,
            30.0,
            0.33,
            live_cids={"0xinc"},
            dwell_cycles={"0xinc": 6},
            min_dwell_cycles=6,
            hysteresis_ratio=1.25,
        )
        self.assertEqual(picked_hyst[0][0]["condition_id"], "0xinc")

        # Dwell=6 (>=6) with 3x challenger (>1.25x): rotates cleanly
        picked_rot = auto_mm.select_targets(
            [inc, huge_ch],
            1,
            qe.SELECT_GATE_USD,
            30.0,
            0.33,
            live_cids={"0xinc"},
            dwell_cycles={"0xinc": 6},
            min_dwell_cycles=6,
            hysteresis_ratio=1.25,
        )
        self.assertEqual(picked_rot[0][0]["condition_id"], "0xhuge")

    def test_escape_hatches_bypass_min_dwell(self):
        """Ineligible, cliff (<$1), unaffordable, or missing incumbent exits at dwell=1."""
        challenger = _make_row("0xch", daily_rate=60.0, comp=0.8)

        # 1. Ineligible (news / spread / catalyst)
        inc_inelig = _make_row("0xinc", daily_rate=80.0, comp=0.5, eligible=False)
        res = auto_mm.select_targets(
            [inc_inelig, challenger], 1, qe.SELECT_GATE_USD, 30.0, 0.33,
            live_cids={"0xinc"}, dwell_cycles={"0xinc": 1}, min_dwell_cycles=6,
        )
        self.assertEqual(res[0][0]["condition_id"], "0xch")

        # 2. Cliff (< $1.00 daily payout)
        inc_cliff = _make_row("0xinc", daily_rate=10.0, comp=30.0, eligible=True)
        res = auto_mm.select_targets(
            [inc_cliff, challenger], 1, qe.SELECT_GATE_USD, 30.0, 0.33,
            live_cids={"0xinc"}, dwell_cycles={"0xinc": 1}, min_dwell_cycles=6,
        )
        self.assertEqual(res[0][0]["condition_id"], "0xch")

        # 3. Unaffordable at $30 (min_size=50 needs ~$48)
        inc_unaff = _make_row("0xinc", daily_rate=90.0, min_size=50, comp=0.5, eligible=True)
        res = auto_mm.select_targets(
            [inc_unaff, challenger], 1, qe.SELECT_GATE_USD, 30.0, 0.33,
            live_cids={"0xinc"}, dwell_cycles={"0xinc": 1}, min_dwell_cycles=6,
        )
        self.assertEqual(res[0][0]["condition_id"], "0xch")

        # 4. Missing from latest snapshot (dropped from top-400 scan)
        res = auto_mm.select_targets(
            [challenger], 1, qe.SELECT_GATE_USD, 30.0, 0.33,
            live_cids={"0xinc"}, dwell_cycles={"0xinc": 1}, min_dwell_cycles=6,
        )
        self.assertEqual(res[0][0]["condition_id"], "0xch")

    def test_rolling_median_comp_and_min_eligible_frames_filter_mirages(self):
        """Filters 1-frame freshly-narrowed spread mirage and 1-frame comp dip."""
        with tempfile.TemporaryDirectory() as td:
            db = sqlite3.connect(str(Path(td) / "state.db"))
            try:
                # 4 prior snapshots:
                # - steady: eligible=True, comp=1.0
                # - glitch: eligible=True, comp=6.0 (usually crowded)
                # - mirage: eligible=False, comp=0.0 (wide spread)
                for idx in range(4):
                    ts = f"2026-12-08T10:0{idx}:00+00:00"
                    rows = [
                        _make_row("0xsteady", ts=ts, daily_rate=60.0, comp=1.0, eligible=True),
                        _make_row("0xglitch", ts=ts, daily_rate=60.0, comp=6.0, eligible=True),
                        _make_row("0xmirage", ts=ts, daily_rate=90.0, comp=0.0, eligible=False),
                    ]
                    auto_mm.record_comp_history(db, rows)

                # Frame 5: mirage wakes up (1st eligible frame, comp=0.3), glitch dips to comp=0.4
                ts5 = "2026-12-08T10:04:00+00:00"
                rows5 = [
                    _make_row("0xsteady", ts=ts5, daily_rate=60.0, comp=1.0, eligible=True),
                    _make_row("0xglitch", ts=ts5, daily_rate=60.0, comp=0.4, eligible=True),
                    _make_row("0xmirage", ts=ts5, daily_rate=90.0, comp=0.3, eligible=True),
                ]
                auto_mm.record_comp_history(db, rows5)
                stats, total_frames = auto_mm.load_comp_stats(
                    db, ["0xsteady", "0xglitch", "0xmirage"], window=6
                )
                self.assertEqual(total_frames, 5)
                self.assertEqual(stats["0xmirage"][1], 1)  # only 1 eligible frame -> blocked
                self.assertAlmostEqual(stats["0xglitch"][0], 6.0)  # median([6,6,6,6,0.4]) == 6.0

                picked5 = auto_mm.select_targets(
                    rows5, 1, qe.SELECT_GATE_USD, 30.0, 0.33,
                    comp_stats=stats, total_history_frames=total_frames, min_eligible_frames=2,
                )
                self.assertEqual(picked5[0][0]["condition_id"], "0xsteady")

                # Frame 6: mirage stays eligible with comp=0.3 (now 2 eligible frames) -> qualifies!
                ts6 = "2026-12-08T10:05:00+00:00"
                rows6 = [
                    _make_row("0xsteady", ts=ts6, daily_rate=60.0, comp=1.0, eligible=True),
                    _make_row("0xglitch", ts=ts6, daily_rate=60.0, comp=6.0, eligible=True),
                    _make_row("0xmirage", ts=ts6, daily_rate=90.0, comp=0.3, eligible=True),
                ]
                auto_mm.record_comp_history(db, rows6)
                stats6, total_frames6 = auto_mm.load_comp_stats(
                    db, ["0xsteady", "0xglitch", "0xmirage"], window=6
                )
                self.assertEqual(stats6["0xmirage"][1], 2)
                picked6 = auto_mm.select_targets(
                    rows6, 1, qe.SELECT_GATE_USD, 30.0, 0.33,
                    comp_stats=stats6, total_history_frames=total_frames6, min_eligible_frames=2,
                )
                self.assertEqual(picked6[0][0]["condition_id"], "0xmirage")
            finally:
                db.close()

    def test_end_to_end_auto_mm_cycle_suppresses_synthetic_churn(self):
        """12-cycle alternating spike sequence: dwell + median slashes switches from 11/11 to <=1/11."""
        with tempfile.TemporaryDirectory() as td:
            vault = _SQLiteTestVault(Path(td) / "state.db")
            try:
                # Sequence where A and B alternate 1-frame low-comp spikes every single cycle
                frames = []
                for i in range(12):
                    ts = f"2026-12-08T10:{i:02d}:00+00:00"
                    if i % 2 == 0:
                        rows = [
                            _make_row("0xpoolA", ts=ts, daily_rate=60.0, comp=0.5),
                            _make_row("0xpoolB", ts=ts, daily_rate=60.0, comp=1.2),
                        ]
                    else:
                        rows = [
                            _make_row("0xpoolA", ts=ts, daily_rate=60.0, comp=1.2),
                            _make_row("0xpoolB", ts=ts, daily_rate=60.0, comp=0.5),
                        ]
                    frames.append(rows)

                # Baseline (no dwell, no comp_stats): switches 11/11 times (100%)
                base_picks = [
                    auto_mm.select_targets(f, 1, qe.SELECT_GATE_USD, 30.0, 0.33)[0][0]["condition_id"]
                    for f in frames
                ]
                base_switches = sum(1 for a, b in zip(base_picks, base_picks[1:]) if a != b)
                self.assertEqual(base_switches, 11)

                # New AutoMM.cycle() with SQLite pool_comp_history + min_dwell=6
                open_orders_state = set()
                order_seq = [0]

                class _FakeStore:
                    def __init__(self):
                        self.cur = []
                    def latest_rows(self):
                        return self.cur

                store = _FakeStore()
                cfg = SimpleNamespace(
                    auto_top_k=1,
                    auto_budget_per_pool=30.0,
                    auto_total_cap_pusd=30.0,
                    retreat=0.33,
                    auto_rotate_interval_s=300.0,
                    auto_min_dwell_cycles=6,
                    auto_comp_window=6,
                    auto_min_eligible_frames=2,
                    auto_hysteresis_ratio=1.25,
                )

                book = SimpleNamespace(
                    bids=[SimpleNamespace(price=Decimal("0.49"), size=Decimal("100"))],
                    asks=[SimpleNamespace(price=Decimal("0.51"), size=Decimal("100"))],
                    tick_size="0.01",
                )
                fake_stack = SimpleNamespace(
                    public_client=SimpleNamespace(get_order_book=AsyncMock(return_value=book))
                )

                async def fake_list_open(_stack):
                    return [SimpleNamespace(id=oid) for oid in open_orders_state]

                async def fake_cancel(_stack, ids):
                    for oid in ids:
                        open_orders_state.discard(oid)

                async def fake_place(_stack, plan, builder_code=None):
                    res = []
                    for side, price in (("YES", plan.our_bid), ("NO", plan.no_price)):
                        order_seq[0] += 1
                        oid = f"oid_{order_seq[0]}"
                        open_orders_state.add(oid)
                        res.append((side, price, SimpleNamespace(ok=True, order_id=oid)))
                    return res

                async def fake_balance(_stack):
                    return SimpleNamespace(balance=31_160_000)

                async def _run():
                    mm = auto_mm.AutoMM(cfg, store, vault, AsyncMock(return_value=fake_stack))
                    with (
                        patch.object(auto_mm, "list_open_orders", side_effect=fake_list_open),
                        patch.object(auto_mm, "cancel_orders", side_effect=fake_cancel),
                        patch.object(auto_mm, "place_two_sided", side_effect=fake_place),
                        patch.object(auto_mm, "collateral_balance", side_effect=fake_balance),
                    ):
                        picks = []
                        total_cancels = 0
                        for rows in frames:
                            store.cur = rows
                            act = await mm.cycle()
                            total_cancels += len(act["canceled"])
                            live = json.loads(vault.get_state(auto_mm.LIVE_STATE_KEY))
                            picks.append(next(iter(live.keys())))
                        return picks, total_cancels

                picks, total_cancels = asyncio.run(_run())
                new_switches = sum(1 for a, b in zip(picks, picks[1:]) if a != b)
                self.assertEqual(new_switches, 0)
                self.assertEqual(total_cancels, 0)
                dwell_state = json.loads(vault.get_state(auto_mm.DWELL_STATE_KEY))
                self.assertEqual(dwell_state["0xpoolA"]["cycles"], 12)
                # Confirm pool_comp_history table was populated in SQLite
                cnt = vault.db.execute("SELECT COUNT(*) FROM pool_comp_history").fetchone()[0]
                self.assertEqual(cnt, 24)
            finally:
                vault.close()


if __name__ == "__main__":
    unittest.main()
