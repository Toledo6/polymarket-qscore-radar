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
from polymarket._internal.actions.relayer.gasless import build_signed_deposit_wallet_batch
from execution import hacked_environment
from wallet_vault import Vault
import config as bot_config

PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"
VAULT = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
RPC = "https://polygon-bor-rpc.publicnode.com"
RPC_ALT = "https://polygon.llamarpc.com"
def sel(sig): return keccak(sig.encode())[:4].hex()
def w(a): return a[2:].rjust(64, "0")
def wamt(n): return hex(n)[2:].rjust(64, "0")
def call(m, p):
    for rpc in (RPC, RPC_ALT):
        try:
            req = urllib.request.Request(rpc, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": m, "params": p}).encode(), headers={"Content-Type": "application/json"})
            j = json.loads(urllib.request.urlopen(req, timeout=25).read())
            if "result" in j:
                return j["result"]
            print("   rpc err:", rpc, json.dumps(j)[:200])
        except Exception as e:
            print("   rpc exc:", rpc, str(e)[:80])
    return None

async def main():
    cfg = bot_config.load_config()
    vault = Vault(cfg.state_db_path, cfg.master_encryption_key)
    mpk = vault.get_secret("master_private_key") or cfg.master_private_key
    from eth_account import Account
    master = Account.from_key(mpk).address
    env = hacked_environment(cfg.clob_gateway_url) if cfg.clob_gateway_url else None
    from polymarket.auth import BuilderApiKey
    from polymarket.environments import PRODUCTION
    if env is None: env = PRODUCTION
    bk = BuilderApiKey(key=vault.get_secret("builder_key"), secret=vault.get_secret("builder_secret"), passphrase=vault.get_secret("builder_passphrase"))
    dep = await AsyncSecureClient.create(private_key=mpk, api_key=bk, environment=env)
    try:
        dw = str(dep.wallet); ctx = dep._ctx; amt = 49880394
        inner_sets = {
            "approve only": [
                TransactionCall(to=USDC, value=0, data="0x" + sel("approve(address,uint256)") + w(VAULT) + wamt(amt)),
            ],
            "approve+vault.wrap": [
                TransactionCall(to=USDC, value=0, data="0x" + sel("approve(address,uint256)") + w(VAULT) + wamt(amt)),
                TransactionCall(to=VAULT, value=0, data="0x" + sel("wrap(address,uint256,address)") + w(USDC) + wamt(amt) + w(dw)),
            ],
            "vault.wrap only": [
                TransactionCall(to=VAULT, value=0, data="0x" + sel("wrap(address,uint256,address)") + w(USDC) + wamt(amt) + w(dw)),
            ],
            "approve+pusd.wrap3": [
                TransactionCall(to=USDC, value=0, data="0x" + sel("approve(address,uint256)") + w(PUSD) + wamt(amt)),
                TransactionCall(to=PUSD, value=0, data="0x" + sel("wrap(address,address,uint256)") + w(USDC) + w(dw) + wamt(amt)),
            ],
            "approve+pusd.mint": [
                TransactionCall(to=USDC, value=0, data="0x" + sel("approve(address,uint256)") + w(PUSD) + wamt(amt)),
                TransactionCall(to=PUSD, value=0, data="0x" + sel("mint(address,uint256)") + w(dw) + wamt(amt)),
            ],
        }
        for name, calls in inner_sets.items():
            b = await build_signed_deposit_wallet_batch(ctx, calls=calls)
            encoded = abi_encode(
                ["(address,uint256,uint256,(address,uint256,bytes)[])", "bytes"],
                [(dw, int(b.nonce), int(b.deadline), [(c.to, c.value, bytes.fromhex(c.data[2:])) for c in calls]),
                 bytes.fromhex(b.signature[2:])])
            data = "0x" + sel("execute((address,uint256,uint256,(address,uint256,bytes)[]),bytes)") + encoded.hex()
            r = call("eth_call", [{"from": master, "to": dw, "data": data}, "latest"])
            print(f"{name}: eth_call ->", json.dumps(r)[:160] if r is not None else "None")
        return 0
    finally:
        await dep.close()

asyncio.run(main())
