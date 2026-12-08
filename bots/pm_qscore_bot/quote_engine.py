"""Reuse boundary to the v2 radar (Task C design).

Injects the radar dir on sys.path and re-exports the pure functions the bot
reuses directly: rank_pools / latest_ts / _flag_tag / _is_band_empty / _payout /
estimate_quote / q_score / inband_depth, plus the sim core. load_rows and
RateLimitedSession are NOT reused (replaced by snapshot_store tail-read and the
bot's own polling).

Radar dir resolution: $RADAR_DIR, else GCP layout (../qscore_radar), else repo
layout (../../data_collectors).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path


def _radar_dir() -> Path:
    env = os.environ.get("RADAR_DIR", "").strip()
    if env:
        return Path(env)
    here = Path(__file__).resolve().parent
    for cand in (here.parent / "qscore_radar", here.parents[1] / "data_collectors"):
        if (cand / "fetch_pm_qscore_radar_report.py").exists():
            return cand
    raise RuntimeError(f"radar dir not found near {here} (set $RADAR_DIR)")


RADAR_DIR = _radar_dir()
if str(RADAR_DIR) not in sys.path:
    sys.path.insert(0, str(RADAR_DIR))

import fetch_pm_qscore_radar as radar  # noqa: E402
import fetch_pm_qscore_radar_report as report  # noqa: E402
import fetch_pm_qscore_sim as sim  # noqa: E402

# constants
ETA_ONLINE = radar.ETA_ONLINE
CLIFF_USD = radar.CLIFF_USD
SELECT_GATE_USD = radar.SELECT_GATE_USD

# reuse: radar estimators
estimate_quote = radar.estimate_quote
q_score = radar.q_score
inband_depth = radar.inband_depth

# reuse: report ranking utilities
rank_pools = report.rank_pools
latest_ts = report.latest_ts
flag_tag = report._flag_tag
is_band_empty = report._is_band_empty
payout = report._payout

# reuse: sim core (streaming selection lives in sim_stream.py)
run_simulation = sim.run_simulation
simulate_pool = sim.simulate_pool
group_by_pool = sim.group_by_pool