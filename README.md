# Polymarket Q-Score Radar

Open opportunity radar + market-making starter kit for Polymarket's Q-Score
liquidity rewards.

It answers one question the raw rewards API does not: **which reward pools are
actually worth quoting right now** - i.e. are we in-band competitive (`comp`),
and after the quadratic spread decay and the per-market `rewards_min_size`
cutoff, does our estimated daily payout still clear the official
**$1 / market / UTC-day** cliff?

## Why this exists

Polymarket pays Q-Score liquidity rewards with three traps that make the
headline `rate_per_day` misleading:

1. **Quadratic spread decay.** Your weight on one side is
   `((v - s)/v)^2 * size`, where `v = rewards_max_spread` and `s` is your
   offset from mid. Retreat to `0.70v` keeps only 9% of the weight; retreat to
   `0.30v` keeps 49%.
2. **Competition (`comp`).** Your payout is a *share* of the pool:
   `share = Q_me / (D + Q_me)` with `D = comp * rate_per_day`. A high-rate pool
   that is already saturated (`comp` 3-9x) pays almost nothing.
3. **The $1 cliff.** `payout = gross_eff * I(gross_eff >= $1)`, evaluated per
   market per UTC day with no rollover. Spreading thin capital across pools
   earning `$0.60/d` each pays **$0**.

The radar computes all three from live CLOB + gamma data and ranks pools by
cliff-applied payout.

## The model

```
cost_per_share = 1 - 2*s/100          # two-sided postOnly pair cost
N              = budget // cost_per_share
Q_me           = ((v - s)/v)^2 * N
D              = comp * rate_per_day
share          = Q_me / (D + Q_me)
gross          = rate_per_day * share
gross_eff      = eta * gross          # eta = 0.85 online-rate factor
payout         = gross_eff * I(gross_eff >= $1)   # official cliff
select_gate    = gross_eff >= $1.50               # 1.5x cliff safety margin
```

Constants live in `data_collectors/fetch_pm_qscore_radar.py`
(`ETA_ONLINE`, `CLIFF_USD`, `SELECT_GATE_USD`, `SPREAD_V_FACTOR`, `MID_LO/HI`).

## Live

- Web dashboard: <https://radar.26091966.xyz/> (self-refreshing, regenerated every 30 min)
- Telegram bot: [@Qscore423_bot](https://t.me/Qscore423_bot)
  (`/top`, `/pool`, `/quote`, `/sim`, inline mode)

## Quickstart

Everything below is stdlib-only Python 3.13; no venv needed for the radar.

Collect a snapshot:

```
python3 data_collectors/fetch_pm_qscore_radar.py --limit 400 --out pm_qscore_snapshots.jsonl
```

Render the dashboard from a snapshot. A sample snapshot ships in this repo, so
this works offline:

```
python3 data_collectors/fetch_pm_qscore_radar_report.py \
    --path pm_qscore_snapshots.jsonl --out dashboard.html
```

Run the Telegram bot (needs `python-telegram-bot`):

```
cd bots/pm_qscore_bot
python3 -m venv .venv && .venv/bin/pip install 'python-telegram-bot>=21'
cp pm-qscore-bot.env.example .env    # fill TG_BOT_TOKEN + wallet secrets
.venv/bin/python main.py
```

Tests:

```
python3 -m pytest tests/ -q
```

## MM starter kit

`examples/mm_starter_kit.py` places a two-sided postOnly quote with your
`builder_code` attached, then reads attribution back via `list_builder_trades`.
Gasless onboarding: Deposit Wallet + Session Key (180-day scoped signer that
cannot withdraw) plus a Builder API key for the relayer.

## Builder attribution

Every CLOB V2 order carries a `bytes32` builder code. Pass `builder_code=` on
`place_limit_order` and the volume is attributed to your builder profile
(leaderboard, weekly USDC rewards, discretionary grants). Verify with
`GET /builder/trades?builder_code=...`.

## Layout

```
data_collectors/
  fetch_prediction_markets.py      CLOB/gamma session + endpoints (stdlib)
  fetch_pm_qscore_radar.py         pool extraction + Q-Score math + collector
  fetch_pm_qscore_radar_report.py  ranking + HTML dashboard
  fetch_pm_qscore_sim.py           mark-out simulation + NEX-split Sharpe
bots/pm_qscore_bot/                Telegram bot: info layer + gasless execution layer
tests/                             radar / report / sim tests
examples/mm_starter_kit.py         minimal attributed MM quote
```

## Fees and forking

0 bps maker, 0 bps taker by default. At 0 bps, fork-and-strip is pointless, so
the builder code rides along with the free gasless relayer proxy instead of
being charged for. An optional 5-10 bps taker fee can be enabled on the
convenience one-click execution path only.

## License

MIT. See [LICENSE](LICENSE).
