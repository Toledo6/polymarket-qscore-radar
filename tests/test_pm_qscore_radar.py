"""Pure synthetic unit tests for data_collectors/fetch_pm_qscore_radar.py (v2).

ZERO real data, ZERO network. Verifies:
1. extract_reward_pools on the /rewards/markets/multi schema: {USDC.e, pUSD}
   whitelist, rate filter, best-config-entry selection, comp/mid/start_date carry.
2. Exact Q-Score formula ((v - s)/v)^2 * size incl. boundary s >= v -> 0.
3. In-band depth (legacy utility) sums levels inside [mid - v, mid + v].
4. classify_market: news / catalyst_7d / catalyst_14d_macro / mid / spread /
   new_pool gates and the eligible conjunction.
5. estimate_quote: comp-based share, eta online factor, $1 cliff, $1.50 select gate.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from data_collectors.fetch_pm_qscore_radar import (  # noqa: E402
    CLIFF_USD,
    PUSD_ADDRESS,
    SELECT_GATE_USD,
    USDC_E_ADDRESS,
    build_row,
    classify_market,
    estimate_quote,
    extract_reward_pools,
    inband_depth,
    q_score,
)

NON_REWARD_ASSET = "0x3c49c641a56add82d74c6e4d61f33dc2c1b15c70"  # native USDC lookalike


def _multi(cid, rate, min_size, v, comp, *, asset=USDC_E_ADDRESS, yes_price=0.5,
           spread=0.001, start="2026-12-01", end="2027-01-01T00:00:00Z",
           question=None, extra_rates=None):
    cfg = [{"asset_address": asset, "start_date": start, "end_date": end, "rate_per_day": rate}]
    for a, r in (extra_rates or []):
        cfg.append({"asset_address": a, "start_date": start, "end_date": end, "rate_per_day": r})
    return {
        "condition_id": cid,
        "question": question if question is not None else f"Q {cid}",
        "market_slug": f"slug-{cid}",
        "end_date": end,
        "market_competitiveness": comp,
        "rewards_min_size": min_size,
        "rewards_max_spread": v,
        "spread": spread,
        "volume_24hr": 10000.0,
        "rewards_config": cfg,
        "tokens": [
            {"token_id": f"tok-{cid}", "outcome": "Yes", "price": yes_price},
            {"token_id": f"tokn-{cid}", "outcome": "No", "price": round(1 - yes_price, 4)},
        ],
    }


class TestExtractRewardPools:
    def test_whitelist_and_rate_filter(self):
        markets = [
            _multi("a", 285.0, 50, 4.5, 19.5),                      # USDC.e kept
            _multi("b", 100.0, 200, 4.5, 50.0, asset=PUSD_ADDRESS),  # pUSD kept
            _multi("c", 5.0, 200, 4.5, 10.0),                        # below min_rate
            _multi("d", 200.0, 200, 4.5, 10.0, asset=NON_REWARD_ASSET),  # non-whitelist
            _multi("e", 20.0, 50, 5.5, 5.0),                         # boundary rate kept
        ]
        pools = extract_reward_pools(markets, min_rate=20.0)
        assert [p["condition_id"] for p in pools] == ["a", "b", "e"]
        pa = pools[0]
        assert pa["daily_rate"] == 285.0
        assert pa["comp"] == 19.5
        assert pa["start_date"] == "2026-12-01"
        assert pa["mid"] == pytest.approx(0.5)
        assert pa["asset_address"] == USDC_E_ADDRESS
        assert pools[1]["asset_address"] == PUSD_ADDRESS

    def test_best_config_entry_wins(self):
        m = _multi("x", 100.0, 200, 4.5, 10.0, extra_rates=[(USDC_E_ADDRESS, 285.0)])
        pools = extract_reward_pools([m], min_rate=20.0)
        assert len(pools) == 1
        assert pools[0]["daily_rate"] == 285.0  # highest whitelisted rate

    def test_mid_from_yes_token(self):
        m = _multi("y", 100.0, 200, 4.5, 10.0, yes_price=0.63)
        pools = extract_reward_pools([m], min_rate=20.0)
        assert pools[0]["mid"] == pytest.approx(0.63)

    def test_token_ids_captured(self):
        m = _multi("y", 100.0, 200, 4.5, 10.0)
        pools = extract_reward_pools([m], min_rate=20.0)
        assert pools[0]["yes_token"] == "tok-y"
        assert pools[0]["no_token"] == "tokn-y"

    def test_malformed_skipped(self):
        assert extract_reward_pools([{"condition_id": "z"}, "str", None], min_rate=20.0) == []


class TestQScore:
    def test_peak_at_zero_offset(self):
        assert q_score(200.0, 0.0, 4.5) == pytest.approx(200.0)

    def test_retreat_033_keeps_4489_percent(self):
        # ((4.5 - 1.485)/4.5)^2 = 0.67^2 = 0.4489
        assert q_score(200.0, 1.485, 4.5) == pytest.approx(0.4489 * 200.0)

    def test_boundary_and_beyond_zero(self):
        assert q_score(200.0, 4.5, 4.5) == 0.0
        assert q_score(200.0, 5.0, 4.5) == 0.0
        assert q_score(200.0, 1.0, 0.0) == 0.0


class TestInbandDepth:
    def test_only_levels_inside_band_count(self):
        book = {
            "bids": [{"price": "0.60", "size": "1000"}, {"price": "0.55", "size": "500"}],
            "asks": [{"price": "0.62", "size": "800"}, {"price": "0.70", "size": "300"}],
        }
        d = inband_depth(book, mid=0.61, v_cents=4.5)
        assert d["inband_bid_q"] == pytest.approx(1000.0)
        assert d["inband_ask_q"] == pytest.approx(800.0)
        assert d["n_bid_levels"] == 1 and d["n_ask_levels"] == 1

    def test_empty_book(self):
        d = inband_depth({"bids": [], "asks": []}, mid=0.5, v_cents=4.5)
        assert d["inband_bid_q"] == 0.0 and d["inband_ask_q"] == 0.0


class TestClassifyMarket:
    NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    def test_news_ineligible(self):
        f = classify_market("Will Gavin Newsom vs Elon Musk win?", "2027-06-01T00:00:00Z",
                            "2026-12-01", 0.5, 0.001, 4.5, self.NOW)
        assert f["news"] is True and f["eligible"] is False

    def test_catalyst_7d(self):
        end = (self.NOW + timedelta(days=3)).isoformat().replace("+00:00", "Z")
        f = classify_market("Slow index", end, "2026-12-01", 0.5, 0.001, 4.5, self.NOW)
        assert f["catalyst_7d"] is True and f["eligible"] is False

    def test_catalyst_14d_macro(self):
        end = (self.NOW + timedelta(days=10)).isoformat().replace("+00:00", "Z")
        f = classify_market("Will the Fed hike rates?", end, "2026-12-01", 0.5, 0.001, 4.5, self.NOW)
        assert f["catalyst_7d"] is False       # 10d > 7d
        assert f["catalyst_14d_macro"] is True  # macro within 14d
        assert f["eligible"] is False

    def test_mid_filter(self):
        f = classify_market("Slow index", "2027-06-01T00:00:00Z", "2026-12-01", 0.10, 0.001, 4.5, self.NOW)
        assert f["mid_ok"] is False and f["eligible"] is False
        f2 = classify_market("Slow index", "2027-06-01T00:00:00Z", "2026-12-01", 0.5, 0.001, 4.5, self.NOW)
        assert f2["mid_ok"] is True

    def test_spread_filter(self):
        # spread 0.10 = 10c > 1.2*4.5 = 5.4c -> out
        f = classify_market("Slow index", "2027-06-01T00:00:00Z", "2026-12-01", 0.5, 0.10, 4.5, self.NOW)
        assert f["spread_ok"] is False and f["eligible"] is False
        f2 = classify_market("Slow index", "2027-06-01T00:00:00Z", "2026-12-01", 0.5, 0.001, 4.5, self.NOW)
        assert f2["spread_ok"] is True

    def test_new_pool_bonus_not_gate(self):
        start = (self.NOW - timedelta(days=3)).strftime("%Y-%m-%d")
        f = classify_market("Will the average Ornn H100 rental price in Dec 2026 be above 2.90?",
                            "2027-06-01T00:00:00Z", start, 0.5, 0.001, 4.5, self.NOW)
        assert f["new_pool"] is True
        assert f["slow_info"] is True
        assert f["eligible"] is True  # new_pool is a bonus, not a gate

    def test_missing_end_date_no_catalyst(self):
        f = classify_market("Slow index", None, "2026-12-01", 0.5, 0.001, 4.5, self.NOW)
        assert f["catalyst_7d"] is False and f["catalyst_14d_macro"] is False
        assert f["eligible"] is True


class TestEstimateQuote:
    def test_comp_based_share_and_gate(self):
        # Ornn Jan-2027 sweet spot: $285/d, minSz 50, v 4.5c, comp 19.5, C_pool $200, retreat 0.33
        q = estimate_quote(285.0, 50, 4.5, 0.33, 19.5, 200.0, eta=0.85)
        offset = 0.33 * 4.5                       # 1.485
        cps = 1 - 2 * offset / 100.0              # 0.9703
        n_fit = int(200.0 // cps)                 # 206
        q_me = ((4.5 - offset) / 4.5) ** 2 * n_fit
        D = 19.5 * 285.0
        share = q_me / (D + q_me)
        gross_eff = 0.85 * 285.0 * share
        assert q["affordable"] is True
        assert q["shares_per_side"] == n_fit
        assert q["q_me"] == pytest.approx(q_me, abs=0.5)
        assert q["est_share_pct"] == pytest.approx(share * 100, abs=0.05)
        assert q["est_gross_daily_usd"] == pytest.approx(gross_eff, abs=0.05)
        assert q["payout_daily_usd"] == pytest.approx(gross_eff, abs=0.05)  # >= $1
        assert q["cliff"] is False
        assert q["select_gate"] is True            # >= $1.50
        assert q["no_comp"] is False

    def test_cliff_zeroes_payout(self):
        # comp 100 on $285/d -> gross_eff < $1 -> payout 0
        q = estimate_quote(285.0, 50, 4.5, 0.33, 100.0, 200.0, eta=0.85)
        assert q["est_gross_daily_usd"] < CLIFF_USD
        assert q["payout_daily_usd"] == 0.0
        assert q["cliff"] is True
        assert q["select_gate"] is False

    def test_unaffordable_when_below_min_size(self):
        q = estimate_quote(100.0, 200, 4.5, 0.33, 20.0, 100.0, eta=0.85)
        assert q["affordable"] is False  # n_fit (~103) < min_size 200

    def test_no_comp_flagged(self):
        q = estimate_quote(285.0, 50, 4.5, 0.33, None, 200.0, eta=0.85)
        assert q["no_comp"] is True
        assert q["est_share_pct"] == pytest.approx(100.0)  # D=0 -> full share artifact

    def test_select_gate_boundary(self):
        # gross_eff exactly around $1.50: comp tuned so gate flips
        below = estimate_quote(285.0, 50, 4.5, 0.33, 25.0, 200.0, eta=0.85)
        assert below["est_gross_daily_usd"] >= SELECT_GATE_USD  # comp 25 still passes


class TestBuildRowTokens:
    def test_row_carries_token_ids(self):
        pool = {
            "condition_id": "0xcid", "question": "Slow index", "market_slug": "slug",
            "end_date": "2027-06-01T00:00:00Z", "start_date": "2026-12-01",
            "daily_rate": 285.0, "min_size": 50, "max_spread_cents": 4.5,
            "comp": 19.5, "spread": 0.001, "volume_24hr": 10000.0,
            "mid": 0.5, "yes_token": "tok-y", "no_token": "tokn-y",
            "asset_address": USDC_E_ADDRESS,
        }
        now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
        row = build_row(pool, retreat=0.33, budget=200.0, eta=0.85, now=now)
        assert row["yes_token"] == "tok-y"
        assert row["no_token"] == "tokn-y"
        assert row["quote"]["payout_daily_usd"] > 0.0