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
from execution import hacked_environment
from wallet_vault import Vault
import config as bot_config
RPC = "https://polygon-bor-rpc.publicnode.com"
PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"
VAULT = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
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
    from eth_account import Account
    master = Account.from_key(mpk).address
    env = hacked_environment(cfg.clob_gateway_url) if cfg.clob_gateway_url else None
    from polymarket.auth import BuilderApiKey
    from polymarket.environments import PRODUCTION
    if env is None: env = PRODUCTION
    bk = BuilderApiKey(key=vault.get_secret("builder_key"), secret=vault.get_secret("builder_secret"), passphrase=vault.get_secret("builder_passphrase"))
    dep = await AsyncSecureClient.create(private_key=mpk, api_key=bk, environment=env)
    try:
        dw = str(dep.wallet)
        amt = 49880394
        calls = [
            (USDC, 0, "0x" + sel("approve(address,uint256)") + w(VAULT) + wamt(amt)),
            (VAULT, 0, "0x" + sel("wrap(address,uint256,address)") + w(USDC) + wamt(amt) + w(dw)),
        ]
        enc = abi_encode(["(address,uint256,bytes)[]"], [[(t, v, bytes.fromhex(d[2:])) for t, v, d in calls]])
        r = call("eth_call", [{"from": master, "to": dw, "data": "0x" + enc.hex()}, "latest"])
        print("fallback array no-sel:", json.dumps(r)[:140])
        r2 = call("eth_call", [{"from": master, "to": dw, "data": "0x" + sel("fallback()") + enc.hex()}, "latest"])
        print("fallback sel prefix:", json.dumps(r2)[:140])
        # single-call array (no approve) to see inner error isolation
        enc1 = abi_encode(["(address,uint256,bytes)[]"], [[(USDC, 0, bytes.fromhex(calls[0][2][2:]))]])
        r3 = call("eth_call", [{"from": master, "to": dw, "data": "0x" + enc1.hex()}, "latest"])
        print("approve only:", json.dumps(r3)[:140])
        return 0
    finally:
        await dep.close()

asyncio.run(main())
