import asyncio, json, os, sys
from pathlib import Path
ENV = Path("/etc/alpha-lab/pm-qscore-bot.env")
for line in ENV.read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, _, v = line.partition("=")
        os.environ.setdefault(k.strip(), v.strip())
sys.path.insert(0, "/var/lib/alpha-lab/track3_dev/qscore_bot")
from polymarket import AsyncSecureClient
from polymarket._internal.actions.relayer.calls import TransactionCall, erc20_approval_call
from polymarket._internal.actions.relayer.gasless import build_deposit_wallet_payload, build_signed_deposit_wallet_batch
from polymarket._internal.actions.relayer.submit import submit_gasless
from execution import hacked_environment
from wallet_vault import Vault
import config as bot_config
from polymarket.environments import PRODUCTION

PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
SPENDERS = [
    "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296",  # neg-risk adapter (order error spender)
]

async def main():
    cfg = bot_config.load_config()
    vault = Vault(cfg.state_db_path, cfg.master_encryption_key)
    mpk = vault.get_secret("master_private_key") or cfg.master_private_key
    env = hacked_environment(cfg.clob_gateway_url) if cfg.clob_gateway_url else PRODUCTION
    from polymarket.auth import BuilderApiKey
    bk = BuilderApiKey(key=vault.get_secret("builder_key"), secret=vault.get_secret("builder_secret"),
                       passphrase=vault.get_secret("builder_passphrase"))
    dep = await AsyncSecureClient.create(private_key=mpk, api_key=bk, environment=env)
    try:
        ctx = dep._ctx
        MAX = 2**256 - 1
        calls = [erc20_approval_call(token_address=PUSD, spender=s, amount=MAX) for s in SPENDERS]
        b = await build_signed_deposit_wallet_batch(ctx, calls=calls)
        payload = build_deposit_wallet_payload(
            signer_address=ctx.signer.address,
            deposit_wallet_factory=ctx.environment_config.wallet_derivation.deposit_wallet_factory,
            wallet=ctx.wallet, calls=calls, nonce=b.nonce, deadline=b.deadline, signature=b.signature, metadata="")
        res = await submit_gasless(ctx.relayer, payload=payload)
        print("approve:", json.dumps(res, default=str)[:160])
        await asyncio.sleep(8)
        for s in SPENDERS:
            st = await dep.get_trading_approvals_state()
            print("missing after:", [f"{m.token_address}->{m.spender}" for m in (st.missing or [])])
            break
        return 0
    finally:
        await dep.close()

asyncio.run(main())
