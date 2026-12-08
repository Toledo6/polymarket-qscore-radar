"""Wrap deposited USDC/USDC.e -> pUSD on the bot deposit wallet (gasless relayer).

Run on GCP: .venv/bin/python wrap_pusd.py
Detects the credited token (native USDC vs USDC.e), approves pUSD, calls
CollateralToken.wrap(asset, deposit_wallet, amount), submits via relayer batch,
polls pUSD + CLOB collateral balance.
"""
import asyncio
import json
import os
import sys
from pathlib import Path

ENV = Path("/etc/alpha-lab/pm-qscore-bot.env")
for line in ENV.read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, _, v = line.partition("=")
        os.environ.setdefault(k.strip(), v.strip())

sys.path.insert(0, "/var/lib/alpha-lab/track3_dev/qscore_bot")

from eth_utils.crypto import keccak  # noqa: E402
from polymarket import AsyncSecureClient  # noqa: E402
from polymarket._internal.actions.relayer.calls import (  # noqa: E402
    TransactionCall,
    erc20_approval_call,
)
from polymarket._internal.actions.relayer.gasless import (  # noqa: E402
    build_deposit_wallet_payload,
    build_signed_deposit_wallet_batch,
)
from polymarket._internal.actions.relayer.submit import submit_gasless  # noqa: E402

from execution import hacked_environment  # noqa: E402
from wallet_vault import Vault  # noqa: E402

import config as bot_config  # noqa: E402

PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"  # native USDC Polygon
USDCE = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
WRAP_SEL = keccak("wrap(address,address,uint256)".encode("ascii"))[:4].hex()


def _sel_call(addr: str, sig: str, args_hex: str) -> str:
    return "0x" + keccak(sig.encode("ascii"))[:4].hex() + args_hex


def _arg(addr: str) -> str:
    return addr[2:].rjust(64, "0")


def _arg_amt(n: int) -> str:
    return hex(n)[2:].rjust(64, "0")


async def main() -> int:
    cfg = bot_config.load_config()
    vault = Vault(cfg.state_db_path, cfg.master_encryption_key)
    mpk = vault.get_secret("master_private_key") or cfg.master_private_key
    bk_json = vault.get_secret("builder_key")
    env = hacked_environment(cfg.clob_gateway_url) if cfg.clob_gateway_url else None
    from polymarket.environments import PRODUCTION
    from polymarket.auth import BuilderApiKey
    if env is None:
        env = PRODUCTION
    bk = None
    if bk_json:
        bk = BuilderApiKey(
            key=vault.get_secret("builder_key"),
            secret=vault.get_secret("builder_secret"),
            passphrase=vault.get_secret("builder_passphrase"),
        )
    dep = await AsyncSecureClient.create(private_key=mpk, api_key=bk, environment=env)
    try:
        dw = str(dep.wallet)
        # detect credited token
        import urllib.request

        def rpc(method, params):
            req = urllib.request.Request(
                "https://polygon-bor-rpc.publicnode.com",
                data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                headers={"Content-Type": "application/json"})
            return json.loads(urllib.request.urlopen(req, timeout=20).read())

        asset, amt = None, 0
        for tok in (USDC, USDCE):
            r = rpc("eth_call", [{"to": tok, "data": "0x70a08231" + _arg(dw)}, "latest"])["result"]
            bal = int(r, 16) if r and r != "0x" else 0
            print(f"token {tok}: balance {bal}")
            if bal > 0:
                asset, amt = tok, bal
        if asset is None:
            print("NO FUNDS YET")
            return 1
        print(f"wrapping {amt / 1e6} {asset} -> pUSD")
        zero64 = "0" * 64
        VAULT = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
        ONRAMP = "0x93070a847efEf7F70739046A929D47a521F5B8ee"
        candidates = [
            # CollateralOnramp.wrap(_asset, _to, _amount): pulls asset from caller (wallet),
            # mints pUSD to _to; the dedicated USDC->pUSD entrypoint
            ("onramp.wrap", ONRAMP,
             _sel_call(ONRAMP, "wrap(address,address,uint256)",
                       _arg(asset) + _arg(dw) + _arg_amt(amt))),
            # vault wrap(address,uint256,address): vault pulls asset from caller, mints pUSD to _to
            ("vaultwrap", VAULT,
             _sel_call(VAULT, "wrap(address,uint256,address)",
                       _arg(asset) + _arg_amt(amt) + _arg(dw))),
            ("pusdwrap5", PUSD, _sel_call(PUSD, "wrap(address,address,uint256,address,bytes)",
                                          _arg(asset) + _arg(dw) + _arg_amt(amt) + _arg("0x0")
                                          + ("0" * 62 + "a0") + zero64)),
            ("pusdwrap3", PUSD, _sel_call(PUSD, "wrap(address,address,uint256)",
                                          _arg(asset) + _arg(dw) + _arg_amt(amt))),
            ("pusdmint", PUSD, _sel_call(PUSD, "mint(address,uint256)", _arg(dw) + _arg_amt(amt))),
        ]
        ctx = dep._ctx
        res = None
        for name, to, data in candidates:
            approve = erc20_approval_call(token_address=asset, spender=to, amount=amt)
            calls = [approve, TransactionCall(to=to, data=data)]
            batch = await build_signed_deposit_wallet_batch(ctx, calls=calls)
            payload = build_deposit_wallet_payload(
                signer_address=ctx.signer.address,
                deposit_wallet_factory=ctx.environment_config.wallet_derivation.deposit_wallet_factory,
                wallet=ctx.wallet,
                calls=calls,
                nonce=batch.nonce,
                deadline=batch.deadline,
                signature=batch.signature,
                metadata="",
            )
            try:
                res = await submit_gasless(ctx.relayer, payload=payload)
                print(f"submit {name}: OK", json.dumps(res, default=str)[:300])
                break
            except Exception as e:
                print(f"submit {name}: {type(e).__name__}: {str(e)[:160]}")
        if res is None:
            print("ALL CANDIDATES BLOCKED")
            return 1
        await asyncio.sleep(20)
        r = rpc("eth_call", [{"to": PUSD, "data": "0x70a08231" + _arg(dw)}, "latest"])["result"]
        print("pUSD balance:", int(r, 16) / 1e6 if r and r != "0x" else 0)
        bal = await dep.get_balance_allowance(asset_type="COLLATERAL")
        print("CLOB collateral:", float(bal.balance) / 1e6)
        return 0
    finally:
        await dep.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))