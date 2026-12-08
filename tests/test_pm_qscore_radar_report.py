"""Pure synthetic tests for data_collectors/fetch_pm_qscore_radar_report.py.

ZERO network, ZERO real data. Verifies:
1. load_rows parses JSONL and skips blanks.
2. rank_pools filters to eligible+affordable, uses ONLY the latest snapshot,
   ranks by est_gross_daily_usd desc, and keeps band_empty rows.
3. render_dashboard embeds ranked markets, the band-empty badge, and meta counts.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from data_collectors.fetch_pm_qscore_radar_report import (  # noqa: E402
    latest_ts,
    load_rows,
    rank_pools,
    render_dashboard,
)

TS_OLD = "2026-12-08T06:00:00+00:00"
TS_NEW = "2026-12-08T06:25:00+00:00"


def _row(cid, ts, *, rate=100.0, gross=1.0, share=0.5, cost=97.0,
         eligible=True, news=False, cat=False, slow=False,
         affordable=True, band_empty=False, mid=0.5, v=4.5, min_size=50,
         question=None, slug=None):
    return {
        "ts": ts,
        "condition_id": cid,
        "question": question if question is not None else f"Q {cid}",
        "market_slug": slug if slug is not None else f"slug-{cid}",
        "daily_rate": rate,
        "min_size": min_size,
        "max_spread_cents": v,
        "flags": {"eligible": eligible, "news": news, "catalyst_48h": cat, "slow_info": slow},
        "book": {"mid": mid},
        "quote": {
            "est_gross_daily_usd": gross,
            "est_share_pct": share,
            "cost_usd": cost,
            "affordable": affordable,
            "band_empty": band_empty,
        },
    }


class TestLoadRows:
    def test_parses_and_skips_blanks(self, tmp_path):
        p = tmp_path / "s.jsonl"
        p.write_text(
            '{"ts":"a","condition_id":"x"}\n\n{"ts":"b","condition_id":"y"}\n',
            encoding="utf-8",
        )
        rows = load_rows(p)
        assert [r["condition_id"] for r in rows] == ["x", "y"]


class TestRankPools:
    def test_latest_snapshot_only(self):
        rows = [
            _row("old1", TS_OLD, gross=99.0),   # huge but stale -> excluded
            _row("new1", TS_NEW, gross=1.0),
        ]
        ranked = rank_pools(rows)
        assert [r["condition_id"] for r in ranked] == ["new1"]

    def test_filters_ineligible_and_unaffordable(self):
        rows = [
            _row("ok", TS_NEW, gross=5.0),
            _row("news", TS_NEW, gross=9.0, eligible=False, news=True),
            _row("cat", TS_NEW, gross=8.0, eligible=False, cat=True),
            _row("broke", TS_NEW, gross=7.0, affordable=False),
        ]
        assert [r["condition_id"] for r in rank_pools(rows)] == ["ok"]

    def test_ranks_desc_by_gross(self):
        rows = [
            _row("lo", TS_NEW, gross=1.0),
            _row("hi", TS_NEW, gross=6.61),
            _row("mid", TS_NEW, gross=2.25),
        ]
        assert [r["condition_id"] for r in rank_pools(rows)] == ["hi", "mid", "lo"]

    def test_band_empty_kept_not_dropped(self):
        rows = [_row("be", TS_NEW, gross=135.0, band_empty=True, share=100.0)]
        ranked = rank_pools(rows)
        assert len(ranked) == 1
        assert ranked[0]["quote"]["band_empty"] is True

    def test_empty_input(self):
        assert rank_pools([]) == []


class TestLatestTs:
    def test_max_ts(self):
        rows = [_row("a", TS_OLD), _row("b", TS_NEW)]
        assert latest_ts(rows) == TS_NEW

    def test_empty(self):
        assert latest_ts([]) == ""


class TestRenderDashboard:
    def test_embeds_ranked_and_badges(self):
        rows = [
            _row("hi", TS_NEW, gross=6.61, question="Israeli gov Dec 11"),
            _row("be", TS_NEW, gross=135.0, band_empty=True, question="MrBeast vid"),
            _row("news", TS_NEW, gross=9.0, eligible=False, news=True, question="Allegiant"),
        ]
        doc = render_dashboard(rows, top=25)
        assert "Israeli gov Dec 11" in doc          # eligible ranked
        assert "MrBeast vid" in doc                  # band-empty kept
        assert "BAND-EMPTY" in doc                   # badge present
        assert "Allegiant" not in doc                # ineligible excluded
        assert TS_NEW in doc                         # meta timestamp
        assert "<table>" in doc and "</html>" in doc