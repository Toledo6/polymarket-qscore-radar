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
RPC = "https://polygon-bor-rpc.publicnode.com"
def sel(sig): return keccak(sig.encode())[:4].hex()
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
        dw = str(dep.wallet); ctx = dep._ctx
        calls = [TransactionCall(to="0x2791bca1f2de4661ed88a30c99a7a9449aa84174", value=0, data="0x" + sel("balanceOf(address)") + dw[2:].rjust(64, "0"))]
        b = await build_signed_deposit_wallet_batch(ctx, calls=calls)
        print("wallet nonce fetch ->", b.nonce, "deadline", b.deadline)
        good_sig = bytes.fromhex(b.signature[2:])
        zero_sig = bytes(65)
        import time
        now = int(time.time())
        cases = [
            ("good sig nonce=0", dw, 0, now + 3600, good_sig),
            ("good sig nonce=1", dw, 1, now + 3600, good_sig),
            ("zero sig nonce=1", dw, 1, now + 3600, zero_sig),
            ("good sig expired", dw, 1, now - 10, good_sig),
            ("good sig nonce=1 far deadline", dw, 1, now + 86400, good_sig),
        ]
        for name, wallet, nonce, deadline, sig in cases:
            encoded = abi_encode(["(address,uint256,uint256,(address,uint256,bytes)[])", "bytes"],
                [(wallet, nonce, deadline, []), sig])
            data = "0x" + sel("execute((address,uint256,uint256,(address,uint256,bytes)[]),bytes)") + encoded.hex()
            r = call("eth_call", [{"from": master, "to": dw, "data": data}, "latest"])
            print(f"{name}:", json.dumps(r)[:110])
        # empty calls
        encoded = abi_encode(["(address,uint256,uint256,(address,uint256,bytes)[])", "bytes"],
            [(dw, int(b.nonce), int(b.deadline), []), bytes.fromhex(b.signature[2:])])
        data = "0x" + sel("execute((address,uint256,uint256,(address,uint256,bytes)[]),bytes)") + encoded.hex()
        print("empty calls:", json.dumps(call("eth_call", [{"from": master, "to": dw, "data": data}, "latest"]))[:120])
        return 0
    finally:
        await dep.close()

asyncio.run(main())
