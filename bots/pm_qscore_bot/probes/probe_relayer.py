"""Probe relayer WALLET-batch allowlist: which targets/methods are known.

Oracle: RequestRejectedError "unknown method on collateral token" = method not in
registry; "calls to X are not allowed" = target not allowed; anything else (revert,
executed) = known. Probes wallet-proxy execute entrypoints wrapping vault.wrap.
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
from polymarket._internal.actions.relayer.gasless import (  # noqa: E402
    build_deposit_wallet_payload,
    build_signed_deposit_wallet_batch,
)
from polymarket._internal.actions.relayer.submit import submit_gasless  # noqa: E402

from execution import hacked_environment  # noqa: E402
from wallet_vault import Vault  # noqa: E402

import config as bot_config  # noqa: E402

PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDC = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"
VAULT = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
ADAPTER = "0xAdA100Db00Ca00073811820692005400218FcE1f"


def sel(sig: str) -> str:
    return keccak(sig.encode())[:4].hex()


def w(addr: str) -> str:
    return addr[2:].rjust(64, "0")


def wamt(n: int) -> str:
    return hex(n)[2:].rjust(64, "0")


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
        inner_vault_wrap = sel("wrap(address,uint256,address)") + w(USDC) + wamt(amt) + w(dw)

        def bytes_payload(addr: str, inner: str) -> str:
            # (address, bytes): head = addr + offset(0x40); tail = len + inner
            n_bytes = len(inner) // 2
            return (w(addr) + ("0" * 62 + "40") + wamt(n_bytes) + inner.ljust(
                (len(inner) // 32 + 1) * 64, "0"))

        def bytes_payload_v(addr: str, value: int, inner: str) -> str:
            # (address, uint256, bytes): head = addr + value + offset(0x60)
            n_bytes = len(inner) // 2
            return (w(addr) + wamt(value) + ("0" * 62 + "60") + wamt(n_bytes)
                    + inner.ljust((len(inner) // 32 + 1) * 64, "0"))

        # Safe multiSend-style self-call: proxy((uint8,address,uint256,bytes)[])
        # with one CALL execution of vault.wrap(USDC, amt, wallet)
        nbytes = len(inner_vault_wrap) // 2
        tuple_inner = inner_vault_wrap.ljust((nbytes // 32 + 1) * 64, "0")
        multisend = (
            ("0" * 62 + "20")            # array offset
            + wamt(1)                    # array length
            + wamt(0) + w(VAULT) + wamt(0) + ("0" * 62 + "80")  # tuple head + bytes offset
            + wamt(nbytes) + tuple_inner  # bytes len + data
        )
        probes = [
            ("wallet proxy multisend vault wrap", dw, sel("proxy((uint8,address,uint256,bytes)[])") + multisend),
        ]
        approve = TransactionCall(
            to=USDC, data="0x" + sel("approve(address,uint256)") + w(VAULT) + wamt(amt))
        for name, to, data in probes:
            calls = [approve, TransactionCall(to=to, data="0x" + data)]
            batch = await build_signed_deposit_wallet_batch(ctx, calls=calls)
            payload = build_deposit_wallet_payload(
                signer_address=ctx.signer.address,
                deposit_wallet_factory=ctx.environment_config.wallet_derivation.deposit_wallet_factory,
                wallet=ctx.wallet, calls=calls, nonce=batch.nonce,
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