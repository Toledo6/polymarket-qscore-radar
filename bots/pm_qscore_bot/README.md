# pm_qscore_bot (Phase 1: info layer)

Telegram bot for the Polymarket Q-Score radar attack (Builders Program).
Reads the cron snapshots on old-gcp and serves pool intelligence; the
builder-attributed execution layer (Phase 2) lands on aws-hk.

## Commands

- `/start` - help
- `/top [n]` - top eligible+affordable pools ranked by cliff-applied payout
- `/pool <slug|#rank>` - pool detail + quote breakdown (Q_me, share, gross, payout, cliff/gate)
- `/quote <slug|#rank> [budget] [retreat]` - live re-estimate with the v2 comp model
- `/sim` - paper simulation (Mark-out join) over accumulated snapshots, NEX-split Sharpe
- Inline mode: `@bot <query>` filters pools
- `/wallet /qquote /buy /orders /cancel` - Phase 2 stubs (BOT_EXECUTION_ENABLED)

## Reuse boundary (Task C)

`quote_engine.py` path-injects the radar dir and re-exports `rank_pools`,
`latest_ts`, `_flag_tag`, `_is_band_empty`, `_payout`, `estimate_quote`,
`q_score`, `inband_depth`, and the sim core. `load_rows` / `RateLimitedSession`
are NOT reused: `snapshot_store.py` tail-reads the last 256KB with an
mtime/size cache, `sim_stream.py` streams the full file in bounded memory.

## Deploy (GCP old-gcp)

```bash
# venv (Python 3.13)
python3 -m venv /var/lib/alpha-lab/track3_dev/qscore_bot/.venv
/var/lib/alpha-lab/track3_dev/qscore_bot/.venv/bin/pip install 'python-telegram-bot>=21'

# code
scp bots/pm_qscore_bot/{config,quote_engine,snapshot_store,sim_stream,formatting,handlers,main}.py \
  old-gcp:/var/lib/alpha-lab/track3_dev/qscore_bot/

# env + unit
scp bots/pm_qscore_bot/pm-qscore-bot.env.example old-gcp:/etc/alpha-lab/pm-qscore-bot.env
scp bots/pm_qscore_bot/pm-qscore-bot.service old-gcp:/etc/systemd/system/
ssh old-gcp 'chmod 600 /etc/alpha-lab/pm-qscore-bot.env && sudo systemctl daemon-reload \
  && sudo systemctl enable --now pm-qscore-bot.service'
```

TG_BOT_TOKEN comes from @BotFather. Acceptance: `/top` < 300ms, 48h RSS < 150MB,
0 uncaught exceptions in journalctl.

## Phase 2 execution layer (aws-hk gateway)

old-gcp (TW) is Close-Only for CLOB writes. Execution egress goes through
aws-hk (HK, blocked=false):

- `execution_gateway.py` (stdlib-only forwarder) runs on aws-hk
  (`/home/admin/qscore-gw/`, `qscore-exec-gateway.service`, 127.0.0.1:8788,
  first path segment routes: `/clob|/relayer|/gamma|/builder`).
- `qscore-clob-tunnel.service` on old-gcp: `ssh -N -L 127.0.0.1:8787:127.0.0.1:8788
  admin@95.41.6.66` (no Lightsail firewall change needed).
- `execution.py` builds the client chain: master key -> EOA-mode client ->
  Builder API key (fetch/create, vaulted) -> deposit-wallet client (relayer
  deploys gaslessly) -> `authorize_session_key(scopes=[CLOB])` (~180d) ->
  session client places postOnly orders. `CLOB_GATEWAY_URL` rewrites
  `clob_url` on a frozen-`Environment` copy; relayer/gamma/rpc stay direct
  (verified unblocked from TW).
- `wallet_vault.py`: SQLite WAL + AES-256-GCM (HKDF per secret) for
  master/builder/session keys, wallet state, order audit, builder-trades log.

Env additions: `CLOB_GATEWAY_URL`, `MASTER_ENCRYPTION_KEY` (32B urlsafe-b64),
`POLYMARKET_MASTER_PRIVATE_KEY` (optional; generated if absent),
`POLYMARKET_BUILDER_CODE`, `BOT_STATE_DB_PATH`, `TG_ADMIN_CHAT_ID`,
`MAX_SINGLE_ORDER_PUSD`, `QUOTE_BUDGET`, `STALE_AFTER_MIN`.

Execution commands: `/wallet` (status), `/qquote <tok> [size]` (two-sided
postOnly quote + 30s confirm card), `/buy <tok> <pUSD>` (FAK), `/orders`
(scoring status), `/cancel [all|#id]`, `/alerts` (staleness + builder-trades
reconciliation). Radar v2.1 carries `yes_token`/`no_token` in snapshot rows
for live token resolution.

Live-verified on old-gcp 2026-12-08: ensure_stack idempotent (deposit wallet
deployed via relayer, session key until 2027-06-06, `closed_only=False`
through gateway, collateral balance query OK).