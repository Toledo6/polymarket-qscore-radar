import asyncio, json, os, sys
from pathlib import Path
ENV = Path("/etc/alpha-lab/pm-qscore-bot.env")
for line in ENV.read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, _, v = line.partition("=")
        os.environ.setdefault(k.strip(), v.strip())
sys.path.insert(0, "/var/lib/alpha-lab/track3_dev/qscore_bot")
from eth_utils.crypto import keccak
from polymarket import AsyncSecureClient
from polymarket._internal.actions.relayer.calls import TransactionCall
from polymarket._internal.actions.relayer.gasless import build_deposit_wallet_payload, build_signed_deposit_wallet_batch
from polymarket._internal.actions.relayer.submit import submit_gasless
from execution import hacked_environment
from wallet_vault import Vault
import config as bot_config
from eth_abi import encode as abi_encode

PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"
VAULT = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
def sel(sig): return keccak(sig.encode())[:4].hex()
def w(a): return a[2:].rjust(64, "0")
def wamt(n): return hex(n)[2:].rjust(64, "0")

async def main():
    cfg = bot_config.load_config()
    vault = Vault(cfg.state_db_path, cfg.master_encryption_key)
    mpk = vault.get_secret("master_private_key") or cfg.master_private_key
    env = hacked_environment(cfg.clob_gateway_url) if cfg.clob_gateway_url else None
    from polymarket.auth import BuilderApiKey
    from polymarket.environments import PRODUCTION
    if env is None: env = PRODUCTION
    bk = BuilderApiKey(key=vault.get_secret("builder_key"), secret=vault.get_secret("builder_secret"), passphrase=vault.get_secret("builder_passphrase"))
    dep = await AsyncSecureClient.create(private_key=mpk, api_key=bk, environment=env)
    try:
        dw = str(dep.wallet); ctx = dep._ctx; amt = 49880394
        calls = [
            TransactionCall(to=USDC, value=0, data="0x" + sel("approve(address,uint256)") + w(VAULT) + wamt(amt)),
            TransactionCall(to=VAULT, value=0, data="0x" + sel("wrap(address,uint256,address)") + w(USDC) + wamt(amt) + w(dw)),
        ]
        b_outer = await build_signed_deposit_wallet_batch(ctx, calls=calls)
        enc_types = ["(address,uint256,uint256,(address,uint256,bytes)[])", "bytes"]
        sigs = {
            "inner_N+1": await build_signed_deposit_wallet_batch(ctx, calls=calls, nonce=str(int(b_outer.nonce)+1)),
            "outer_N": b_outer,
        }
        for name, b in sigs.items():
            for enc_nonce in (int(b.nonce), int(b.nonce)+1):
                encoded = abi_encode(enc_types, [(dw, enc_nonce, int(b.deadline), [(c.to, c.value, bytes.fromhex(c.data[2:])) for c in calls]), bytes.fromhex(b.signature[2:])])
                data = "0x" + sel("execute((address,uint256,uint256,(address,uint256,bytes)[]),bytes)") + encoded.hex()
                payload = build_deposit_wallet_payload(
                    signer_address=ctx.signer.address,
                    deposit_wallet_factory=ctx.environment_config.wallet_derivation.deposit_wallet_factory,
                    wallet=ctx.wallet, calls=[TransactionCall(to=dw, value=0, data=data)],
                    nonce=b_outer.nonce, deadline=b_outer.deadline, signature=b_outer.signature, metadata="")
                try:
                    res = await submit_gasless(ctx.relayer, payload=payload)
                    print(f"{name} enc_nonce={enc_nonce}: ACCEPTED", json.dumps(res, default=str)[:120])
                    break
                except Exception as e:
                    print(f"{name} enc_nonce={enc_nonce}: {str(e)[:110]}")
        return 0
    finally:
        await dep.close()

asyncio.run(main())
