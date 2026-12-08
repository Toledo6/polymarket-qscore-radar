"""Pure synthetic tests for data_collectors/fetch_pm_qscore_sim.py.

ZERO network, ZERO real data. Hand-computed expected values for:
1. group_by_pool (group + ts sort).
2. simulate_pool: bid/ask fill detection via best-quote cross, mark-out P&L
   sign (toxic = negative), reward accrual = est_gross_daily * elapsed days,
   net = rewards + markout_pnl.
3. _sharpe (None when <2 samples or zero variance; known annualized value).
4. run_simulation: top-N selection, portfolio aggregation, Sharpe gate.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from data_collectors.fetch_pm_qscore_sim import (  # noqa: E402
    _sharpe,
    group_by_pool,
    run_simulation,
    simulate_pool,
)

T0 = "2026-12-08T00:00:00Z"
T1 = "2026-12-08T00:05:00Z"   # +5 min -> dt = 5/1440 day
T2 = "2026-12-08T00:10:00Z"
DT_DAY = 5.0 / 1440.0


def _snap(cid, ts, mid, best_bid, best_ask, *, v=4.5, ms=50, gross=1.0,
          eligible=True, affordable=True, question=None):
    return {
        "ts": ts,
        "condition_id": cid,
        "question": question if question is not None else f"Q {cid}",
        "max_spread_cents": v,
        "min_size": ms,
        "book": {"mid": mid, "best_bid": best_bid, "best_ask": best_ask},
        "flags": {"eligible": eligible, "news": False, "catalyst_48h": False, "slow_info": False},
        "quote": {"est_gross_daily_usd": gross, "est_share_pct": 0.5,
                  "cost_usd": 97.0, "affordable": affordable, "band_empty": False},
    }


class TestGroupByPool:
    def test_groups_and_sorts_by_ts(self):
        rows = [
            _snap("a", T1, 0.5, 0.49, 0.51),
            _snap("b", T0, 0.5, 0.49, 0.51),
            _snap("a", T0, 0.5, 0.49, 0.51),
        ]
        g = group_by_pool(rows)
        assert set(g) == {"a", "b"}
        assert [r["ts"] for r in g["a"]] == [T0, T1]  # sorted ascending


class TestSimulatePool:
    def test_bid_fill_toxic_markout(self):
        # T0 mid 0.50 -> bid 0.4865, ask 0.5135 (retreat 0.30, v 4.5)
        # T1 best_ask 0.475 <= 0.4865 -> bid fill; mark to mid 0.48 -> (0.48-0.4865)*50 = -0.325
        rows = [
            _snap("a", T0, 0.50, 0.49, 0.51, gross=1.0),
            _snap("a", T1, 0.48, 0.47, 0.475, gross=2.0),
            _snap("a", T2, 0.49, 0.485, 0.495, gross=1.5),  # no cross vs T1 levels
        ]
        r = simulate_pool(rows, retreat=0.30)
        assert r["periods"] == 2
        assert r["fills_bid"] == 1
        assert r["fills_ask"] == 0
        assert r["markout_pnl"] == pytest.approx(-0.325, abs=1e-3)
        # rewards = 1.0*DT + 2.0*DT ; net = rewards + markout
        assert r["rewards"] == pytest.approx(3.0 * DT_DAY, abs=1e-4)
        assert r["net"] == pytest.approx(3.0 * DT_DAY - 0.325, abs=1e-3)

    def test_no_fill_rewards_only(self):
        rows = [
            _snap("a", T0, 0.50, 0.45, 0.55, gross=1.0),
            _snap("a", T1, 0.50, 0.45, 0.55, gross=1.0),
        ]
        r = simulate_pool(rows, retreat=0.30)
        assert r["fills_bid"] == 0 and r["fills_ask"] == 0
        assert r["markout_pnl"] == 0.0
        assert r["rewards"] == pytest.approx(1.0 * DT_DAY, abs=1e-4)
        assert r["net"] == pytest.approx(1.0 * DT_DAY, abs=1e-4)

    def test_ask_fill_toxic_markout(self):
        # T1 best_bid 0.52 >= ask 0.5135 -> ask fill; mark to mid 0.52 -> (0.5135-0.52)*50 = -0.325
        rows = [
            _snap("a", T0, 0.50, 0.49, 0.51, gross=1.0),
            _snap("a", T1, 0.52, 0.52, 0.525, gross=1.0),
        ]
        r = simulate_pool(rows, retreat=0.30)
        assert r["fills_ask"] == 1
        assert r["fills_bid"] == 0
        assert r["markout_pnl"] == pytest.approx(-0.325, abs=1e-3)

    def test_single_snapshot_no_periods(self):
        r = simulate_pool([_snap("a", T0, 0.5, 0.49, 0.51)], retreat=0.30)
        assert r["periods"] == 0 and r["net"] == 0.0


class TestSharpe:
    def test_none_below_two_samples(self):
        assert _sharpe([1.0]) is None
        assert _sharpe([]) is None

    def test_none_zero_variance(self):
        assert _sharpe([1.0, 1.0, 1.0]) is None

    def test_known_value(self):
        # mean 2.0, sample stdev 0.8165, annualized = 2.0/0.8165*sqrt(365) ~ 46.8
        assert _sharpe([2.0, 1.0, 3.0, 2.0]) == pytest.approx(46.8, rel=0.01)


class TestRunSimulation:
    def test_selects_top_pools_and_aggregates(self):
        # Pool A: toxic bid fill (net negative). Pool B: clean, rewards only.
        a = [
            _snap("a", T0, 0.50, 0.49, 0.51, gross=1.0, question="A"),
            _snap("a", T1, 0.48, 0.47, 0.475, gross=2.0),
            _snap("a", T2, 0.49, 0.485, 0.495, gross=1.5),
        ]
        b = [
            _snap("b", T0, 0.50, 0.45, 0.55, gross=1.0, question="B"),
            _snap("b", T1, 0.50, 0.45, 0.55, gross=1.0),
            _snap("b", T2, 0.50, 0.45, 0.55, gross=1.0),
        ]
        rows = a + b
        res = run_simulation(rows, retreat=0.30, top_pools=4)
        assert res["selected_pools"] == 2
        by_id = {p["condition_id"]: p for p in res["pools"]}
        assert by_id["a"]["fills_bid"] == 1
        assert by_id["b"]["fills_bid"] == 0
        # portfolio_net == sum of pool nets
        assert res["portfolio_net"] == pytest.approx(
            sum(p["net"] for p in res["pools"]), abs=1e-3)
        # single day -> sharpe None -> gate not passed
        assert res["sharpe"] is None
        assert res["gate_pass"] is False

    def test_top_pools_limits_selection(self):
        rows = [
            _snap("hi", T0, 0.5, 0.49, 0.51, gross=5.0),
            _snap("hi", T1, 0.5, 0.49, 0.51, gross=5.0),
            _snap("lo", T0, 0.5, 0.49, 0.51, gross=0.5),
            _snap("lo", T1, 0.5, 0.49, 0.51, gross=0.5),
        ]
        res = run_simulation(rows, retreat=0.30, top_pools=1)
        assert res["selected_pools"] == 1
        assert res["pools"][0]["condition_id"] == "hi"  # higher gross selected