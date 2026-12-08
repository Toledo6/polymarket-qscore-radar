import asyncio, json, os, sys, urllib.request, time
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
from execution import hacked_environment
from wallet_vault import Vault
import config as bot_config
RPC = "https://polygon-bor-rpc.publicnode.com"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"
USDCE = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
ROUTER = "0xE592427A0AEce92De3Edee1F18E0157C05861564"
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
        dw = str(dep.wallet); amt = 49880394
        deadline = int(time.time()) + 3600
        for fee in ("000064", "0001f4"):
            path = USDC[2:] + fee + USDCE[2:]
            params = abi_encode(["(bytes,address,uint256,uint256,uint256)"], [[bytes.fromhex(path), dw, amt, 0, deadline]])
            data = "0x" + sel("swapExactTokensForTokens((bytes,address,uint256,uint256,uint256))") + params.hex()
            r = call("eth_call", [{"from": dw, "to": ROUTER, "data": data}, "latest"])
            print(f"swap sim fee {fee}: from=wallet ->", json.dumps(r)[:130])
        # also check router balanceOf USDC after approve + wallet balance
        print("wallet USDC bal:", int(call("eth_call", [{"to": USDC, "data": "0x" + sel("balanceOf(address)") + w(dw)}, "latest"]), 16) / 1e6)
        print("allowance wallet->router:", int(call("eth_call", [{"to": USDC, "data": "0x" + sel("allowance(address,address)") + w(dw) + w(ROUTER)}, "latest"]), 16) / 1e6)
        return 0
    finally:
        await dep.close()
asyncio.run(main())
