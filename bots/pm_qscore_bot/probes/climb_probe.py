#!/usr/bin/env python3
"""Builders-leaderboard climb observer.

Polls two sources for OUR builder code and prints a climb snapshot:
  1. data-api /v2/builders/leaderboard  -> authoritative rank / volume / active_users
  2. clob /builder/trades?builder_code= -> attributed-trade count + first-page
     sizeUsdc sum + distinct owners (leading indicator, updates before the lb)

Post-Verified this is the climb telemetry: attributed volume accrues as external
users place orders carrying our builderCode (bot 1-click + starter kit attach it
by default; own-MM wallet stays unattributed, astra #8). Entry top-100 is ~$400
volume; the 20-50-external-user band sits around top-10..top-50.

Stdlib-only. Env: POLYMARKET_BUILDER_CODE (or --builder-code).

Usage:
  python3 probes/climb_probe.py [--builder-code 0x...]
"""
from __future__ import annotations

import argparse
import json
import os
import urllib.request
from collections import defaultdict

DEFAULT_BUILDER_CODE = (
    "0x42e4cace8a308a215f190f99028f99c57524f84d35e3e9b7447bb030aa4b55dc"
)
LB_URL = "https://data-api.polymarket.com/v2/builders/leaderboard?limit=100"
TRADES_URL = "https://clob.polymarket.com/builder/trades?builder_code={code}&limit=300"


def _get(url: str):
    req = urllib.request.Request(url, headers={"User-Agent": "climb-probe/1.0"})
    with urllib.request.urlopen(req, timeout=25) as fh:
        return json.load(fh)


def leaderboard_entry(code: str):
    rows = _get(LB_URL).get("data") or []
    for r in rows:
        if r.get("builder_code") == code:
            return r
    return None


def trades_summary(code: str):
    d = _get(TRADES_URL.format(code=code))
    trades = d.get("data") or []
    vol = sum(float(t.get("sizeUsdc") or 0) for t in trades)
    owners = {t.get("owner") for t in trades if t.get("owner")}
    return {
        "count": d.get("count", 0),
        "page_size": len(trades),
        "page_volume_usdc": round(vol, 2),
        "page_distinct_owners": len(owners),
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="builders leaderboard climb observer")
    ap.add_argument("--builder-code", default=os.environ.get("POLYMARKET_BUILDER_CODE", "").strip())
    args = ap.parse_args(argv)
    code = args.builder_code or DEFAULT_BUILDER_CODE

    lb = leaderboard_entry(code)
    ts = trades_summary(code)

    print(f"builder_code: {code}")
    if lb:
        print(f"leaderboard: rank #{lb['rank']} | volume ${lb['volume']:,.0f} | "
              f"active_users {lb['active_users']} | verified {lb['verified']}")
    else:
        print("leaderboard: NOT IN TOP-100 (volume 0 / not yet listed)")
    print(f"attributed trades: count {ts['count']} | first-page {ts['page_size']} "
          f"-> ${ts['page_volume_usdc']:,.2f} over {ts['page_distinct_owners']} owners")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())