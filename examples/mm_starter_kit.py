#!/usr/bin/env python3
"""Minimal attributed two-sided Q-Score quote + attribution read-back.

Ranks the latest snapshot by cliff-applied payout, builds a two-sided postOnly
quote for the top pool, places it with your `builder_code` attached, then reads
attribution back via `list_builder_trades`.

Reuses the bot's own execution layer (`execution.plan_two_sided_quote`,
`place_two_sided`, `ensure_stack`, `builder_trades`) so this file is the
shortest honest path from "snapshot" to "attributed order on the book".

Env:
  POLYMARKET_BUILDER_CODE        bytes32 builder code; without it orders are unattributed
  POLYMARKET_MASTER_PRIVATE_KEY  master MM key (generated + vaulted if absent)
  CLOB_GATEWAY_URL               optional CLOB egress gateway
  MASTER_ENCRYPTION_KEY          vault key (dev default baked in; override in prod)
  MM_STATE_DB                    state db path (default ./mm_starter_kit.db)

Usage:
  python3 examples/mm_starter_kit.py --budget 30 [--retreat 0.33] [--dry-run]
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT / "data_collectors", ROOT / "bots" / "pm_qscore_bot"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import fetch_pm_qscore_radar_report as report  # noqa: E402
import execution as ex  # noqa: E402
from wallet_vault import Vault  # noqa: E402

_DEFAULT_ENC_KEY = base64.urlsafe_b64encode(b"qscore-starter-enc-key-012345678").decode()


def load_rows(path: Path) -> list:
    rows = []
    with path.open() as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


async def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="attributed Q-Score MM quote")
    ap.add_argument("--path", default=str(ROOT / "pm_qscore_snapshots.jsonl"),
                    help="snapshot JSONL (default: repo sample)")
    ap.add_argument("--budget", type=float, default=30.0, help="per-pool capital")
    ap.add_argument("--retreat", type=float, default=0.33, help="retreat factor s = retreat*v")
    ap.add_argument("--dry-run", action="store_true", help="rank + quote only, no orders")
    args = ap.parse_args(argv)

    ranked = report.rank_pools(load_rows(Path(args.path)))
    if not ranked:
        print("no eligible+affordable pools in snapshot", file=sys.stderr)
        return 1

    # rank_pools sorts by payout, but the top pool may not fit the budget at the
    # exchange min_size (astra #3 true-budget sort). Walk down until quotable.
    row = plan = None
    for cand in ranked:
        p = ex.plan_two_sided_quote(cand, None, retreat=args.retreat, budget=args.budget)
        if p is not None:
            row, plan = cand, p
            break
    if plan is None:
        print(f"no pool quotable at budget ${args.budget} "
              f"(min_size / v / rate / tokens)", file=sys.stderr)
        return 1

    q = row.get("quote") or {}
    print(f"pool: {row['question']}")
    print(f"  payout/day ${q.get('payout_daily_usd')} | share {q.get('est_share_pct')}% "
          f"| cost ${q.get('cost_usd')} | comp {row.get('comp')}")
    print(f"  quote: BUY YES @ {plan.our_bid} + BUY NO @ {plan.no_price} "
          f"postOnly, {plan.size} shares/side (mid {plan.mid} {plan.book_source})")

    if args.dry_run:
        return 0

    builder_code = os.environ.get("POLYMARKET_BUILDER_CODE", "").strip()
    if not builder_code:
        print("POLYMARKET_BUILDER_CODE unset -> orders will be unattributed",
              file=sys.stderr)

    cfg = SimpleNamespace(
        clob_gateway_url=os.environ.get("CLOB_GATEWAY_URL", "").strip(),
        builder_code=builder_code,
        master_private_key=os.environ.get("POLYMARKET_MASTER_PRIVATE_KEY", "").strip(),
    )
    vault = Vault(Path(os.environ.get("MM_STATE_DB", str(ROOT / "mm_starter_kit.db"))),
                  os.environ.get("MASTER_ENCRYPTION_KEY", "").strip() or _DEFAULT_ENC_KEY)
    stack = await ex.ensure_stack(cfg, vault)
    try:
        results = await ex.place_two_sided(stack, plan)  # builder_code=_UNSET -> attributed
        for side, price, resp in results:
            kind, detail = ex.classify_order_response(resp)
            print(f"  {side} @ {price}: {kind} {detail}")
        trades = await ex.builder_trades(stack, stack.builder_code)
        print(f"  attributed builder trades: {len(trades)}")
    finally:
        await stack.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
