import asyncio, json, os, sys, urllib.request
from pathlib import Path
ENV = Path("/etc/alpha-lab/pm-qscore-bot.env")
for line in ENV.read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, _, v = line.partition("=")
        os.environ.setdefault(k.strip(), v.strip())
sys.path.insert(0, "/var/lib/alpha-lab/track3_dev/qscore_bot")
from eth_utils.crypto import keccak
from eth_abi import encode as abi_encode
from polymarket import AsyncSecureClient
from polymarket._internal.actions.relayer.calls import TransactionCall
from polymarket._internal.actions.relayer.gasless import build_deposit_wallet_payload, build_signed_deposit_wallet_batch
from polymarket._internal.actions.relayer.submit import submit_gasless
from execution import hacked_environment
from wallet_vault import Vault
import config as bot_config
RPC = "https://polygon-bor-rpc.publicnode.com"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"
USDCE = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
ROUTER = "0xE592427A0AEce92De3Edee1F18E0157C05861564"  # Uniswap v3 SwapRouter
def sel(sig): return keccak(sig.encode())[:4].hex()
def w(a): return a[2:].rjust(64, "0")
def wamt(n): return hex(n)[2:].rjust(64, "0")
def call(m, p):
    req = urllib.request.Request(RPC, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": m, "params": p}).encode(), headers={"Content-Type": "application/json"})
    j = json.loads(urllib.request.urlopen(req, timeout=25).read())
    return j.get("result", j.get("error"))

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
        import time
        deadline = int(time.time()) + 3600
        path = USDC[2:] + "000064" + USDCE[2:]
        # exactInput(ExactInputParams): (bytes path, address recipient, uint256 deadline, uint256 amountIn, uint256 amountOutMinimum)
        params = abi_encode(["(bytes,address,uint256,uint256,uint256)"], [[bytes.fromhex(path), dw, deadline, amt, 0]])
        swap_data = "0x" + sel("exactInput((bytes,address,uint256,uint256,uint256))") + params.hex()

        async def submit(calls, name):
            b = await build_signed_deposit_wallet_batch(ctx, calls=calls)
            payload = build_deposit_wallet_payload(
                signer_address=ctx.signer.address,
                deposit_wallet_factory=ctx.environment_config.wallet_derivation.deposit_wallet_factory,
                wallet=ctx.wallet, calls=calls, nonce=b.nonce, deadline=b.deadline, signature=b.signature, metadata="")
            try:
                res = await submit_gasless(ctx.relayer, payload=payload)
                print(f"{name}: ACCEPTED", json.dumps(res, default=str)[:120])
                return True
            except Exception as e:
                print(f"{name}: {str(e)[:120]}")
                return False

        ok = await submit([TransactionCall(to=USDC, value=0, data="0x" + sel("approve(address,uint256)") + w(ROUTER) + wamt(amt))], "approve router")
        if ok:
            await asyncio.sleep(8)
            await submit([TransactionCall(to=ROUTER, value=0, data=swap_data)], "swap")
        return 0
    finally:
        await dep.close()

asyncio.run(main())
