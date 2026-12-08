"""CLOB execution stack (Phase 2), polymarket-client >= 0.20.1.

Chain (all links verified live on old-gcp 2026-12-08 via the aws-hk gateway):
  master key -> EOA-mode client -> fetch/create Builder API key
  -> deposit-wallet client (builder key; relayer deploys a new wallet gaslessly)
  -> authorize_session_key(scopes=[CLOB], ~180d) -> session client places orders
CLOB writes egress through the gateway (old-gcp 127.0.0.1:8787 -> ssh tunnel ->
aws-hk 8788 -> clob.polymarket.com, HK blocked=false); relayer/gamma/rpc stay
direct (verified unblocked from TW).

Two-sided Q-Score quote = Buy YES @ (mid - retreat*v) + Buy NO @ (1 - (mid +
retreat*v)), both postOnly, single pUSD collateral; cost per pair = 1 - 2*offset,
consistent with radar estimate_quote (cost_per_share = 1 - 2*retreat*v/100).
"""

from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from types import SimpleNamespace
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Any, Dict, List, Optional, Tuple

from eth_account import Account
from polymarket import AsyncPublicClient, AsyncSecureClient
from polymarket.auth import BuilderApiKey
from polymarket.environments import PRODUCTION, Environment

import quote_engine as qe

log = logging.getLogger(__name__)

NEG_RISK_ADAPTER = "0xd91e80cf2e7be2e162c6513ced06f1dD0dA35296".lower()


def hacked_environment(clob_url: str) -> Environment:
    """PRODUCTION with clob_url replaced (Environment is frozen/slots, init=False)."""
    cfg = dataclasses.replace(PRODUCTION._config, clob_url=clob_url)
    env = object.__new__(Environment)
    object.__setattr__(env, "name", PRODUCTION.name)
    object.__setattr__(env, "_config", cfg)
    return env


@dataclass
class ExecutionStack:
    env: Environment
    public_client: AsyncPublicClient
    session_client: AsyncSecureClient
    deposit_wallet: str
    master_address: str
    builder_code: str
    session_valid_until: Optional[str]
    using_gateway: bool
    notes: List[str] = field(default_factory=list)

    async def close(self) -> None:
        for c in (self.session_client, self.public_client):
            try:
                await c.close()
            except Exception:
                pass


async def _builder_api_key(
    vault, cfg, env: Environment, mpk: str, master_addr: str
) -> BuilderApiKey:
    k, s, p = (
        vault.get_secret("builder_key"),
        vault.get_secret("builder_secret"),
        vault.get_secret("builder_passphrase"),
    )
    if k and s and p:
        return BuilderApiKey(key=k, secret=s, passphrase=p)
    eoa = await AsyncSecureClient.create(
        private_key=mpk, wallet=master_addr, environment=env
    )
    try:
        existing = await eoa.fetch_builder_api_keys()
        if existing:
            log.info("builder key already registered on account (%d); creating a new one (secrets are shown once)", len(existing))
        bk = await eoa.create_builder_api_key()
    finally:
        await eoa.close()
    vault.put_secret("builder_key", bk.key)
    vault.put_secret("builder_secret", bk.secret)
    vault.put_secret("builder_passphrase", bk.passphrase)
    return bk


async def ensure_stack(cfg, vault) -> ExecutionStack:
    """Idempotent: reuse vaulted master/builder/session keys, else derive + authorize."""
    notes: List[str] = []
    gateway = (cfg.clob_gateway_url or "").strip()
    env = hacked_environment(gateway) if gateway else PRODUCTION
    if gateway:
        notes.append(f"clob via gateway {gateway}")

    mpk = vault.get_secret("master_private_key") or cfg.master_private_key
    if not mpk:
        acct = Account.create()
        mpk = acct.key.hex()
        vault.put_secret("master_private_key", mpk)
        notes.append("generated new master MM key (no POLYMARKET_MASTER_PRIVATE_KEY)")
    master_addr = Account.from_key(mpk).address
    vault.set_state("master_address", master_addr)

    bk = await _builder_api_key(vault, cfg, env, mpk, master_addr)

    # Deposit-wallet client (deploys a new wallet via relayer when absent).
    dep = await AsyncSecureClient.create(private_key=mpk, api_key=bk, environment=env)
    try:
        dw = str(dep.wallet)
        vault.set_state("deposit_wallet", dw)
        try:
            appr = await dep.get_trading_approvals_state()
            if getattr(appr, "missing", None):
                await dep.setup_trading_approvals()
                notes.append("trading approvals submitted for deposit wallet")
        except Exception as e:
            notes.append(f"trading approvals check failed: {e}")
        spk = vault.get_secret("session_private_key")
        until = vault.get_state("session_valid_until")
        fresh = False
        if spk is None:
            fresh = True
        elif until:
            try:
                exp = datetime.fromisoformat(until)
                if exp.tzinfo is None:
                    exp = exp.replace(tzinfo=timezone.utc)
                fresh = exp <= datetime.now(timezone.utc)
            except ValueError:
                fresh = True
        if fresh:
            sess = Account.create()
            res = await dep.authorize_session_key(
                address=Account.from_key(sess.key.hex()).address, scopes=["CLOB"]
            )
            spk = sess.key.hex()
            vault.put_secret("session_private_key", spk)
            vault.set_state("session_valid_until", res.session_key.valid_until.isoformat())
            until = res.session_key.valid_until.isoformat()
            notes.append("authorized new CLOB session key")
        else:
            notes.append("reusing vaulted session key")
    finally:
        await dep.close()

    # relayer gasless orders require signer = wallet's canonical owner (master),
    # not the session key (relayer derives canonical wallet from signer)
    session_client = await AsyncSecureClient.create(
        private_key=mpk, wallet=dw, environment=env, api_key=bk
    )
    public_client = AsyncPublicClient(environment=env)
    return ExecutionStack(
        env=env,
        public_client=public_client,
        session_client=session_client,
        deposit_wallet=dw,
        master_address=master_addr,
        builder_code=(cfg.builder_code or "").strip(),
        session_valid_until=until,
        using_gateway=bool(gateway),
        notes=notes,
    )


async def closed_only(stack: ExecutionStack) -> bool:
    try:
        return await stack.session_client.get_closed_only_mode()
    except Exception as e:
        log.warning("closed_only check failed: %s", e)
        return True


# --------------------------------------------------------------------------
# Two-sided quote planning (Decimal tick alignment)
# --------------------------------------------------------------------------


@dataclass
class QuotePlan:
    condition_id: str
    question: str
    yes_token: str
    no_token: str
    mid: Decimal
    our_bid: Decimal
    our_ask: Decimal
    no_price: Decimal  # 1 - our_ask (tick-aligned)
    size: int
    tick: Decimal
    v_cents: float
    min_size: int
    cost_per_pair: Decimal  # our_bid + no_price
    total_cost: Decimal  # cost_per_pair * size
    est_payout_daily: float
    book_source: str  # "live" | "snapshot-mid"
    would_cross: bool = False


def _token_ids(row: Dict[str, Any], market: Any = None) -> Tuple[Optional[str], Optional[str]]:
    yes = row.get("yes_token")
    no = row.get("no_token")
    if (not yes or not no) and market is not None:
        try:
            yes = yes or market.outcomes.yes.token_id
            no = no or market.outcomes.no.token_id
        except AttributeError:
            pass
    return yes, no


def plan_two_sided_quote(
    row: Dict[str, Any],
    book: Any,
    *,
    retreat: float,
    budget: float,
    size_override: Optional[int] = None,
    market: Any = None,
) -> Optional[QuotePlan]:
    """Live/snapshot quote plan for one pool row.

    book: OrderBook-like with .bids/.asks (OrderBookLevel.price Decimal) and .tick_size.
    Falls back to the snapshot mid when the live book is one-sided/empty.
    """
    v_cents = float(row.get("max_spread_cents") or 0)
    min_size = int(row.get("min_size") or 0)
    rate = float(row.get("daily_rate") or 0)
    if v_cents <= 0 or min_size <= 0 or rate <= 0:
        return None
    yes_token, no_token = _token_ids(row, market)
    if not yes_token or not no_token:
        return None

    bids = [l.price for l in (getattr(book, "bids", None) or [])]
    asks = [l.price for l in (getattr(book, "asks", None) or [])]
    tick = Decimal(str(getattr(book, "tick_size", None) or "0.001"))
    if bids and asks:
        mid = (max(bids) + min(asks)) / 2
        source = "live"
        would_cross = False
    else:
        snap_mid = (row.get("book") or {}).get("mid")
        if snap_mid is None:
            return None
        mid = Decimal(str(snap_mid))
        source = "snapshot-mid"
        would_cross = False
    # offset from the RAW mid: flooring mid first then flooring bid again stacks two
    # downward ticks and cuts Q-Score ~56% on half-cent books (neon top-5 #3)
    v = Decimal(str(v_cents))
    offset = Decimal(str(retreat)) * v / Decimal(100)
    our_bid = (mid - offset).quantize(tick, rounding=ROUND_FLOOR)
    our_ask = (mid + offset).quantize(tick, rounding=ROUND_CEILING)
    no_price = (Decimal(1) - our_ask).quantize(tick, rounding=ROUND_CEILING)
    if our_bid <= 0 or our_ask >= 1 or no_price <= 0:
        return None
    if bids and asks and (our_bid >= min(asks) or our_ask <= max(bids)):
        would_cross = True

    q = qe.estimate_quote(rate, min_size, v_cents, retreat, row.get("comp"), budget, eta=qe.ETA_ONLINE)
    if size_override is not None:
        size = max(int(size_override), min_size)
    else:
        # budget cannot fit the exchange minimum at this pool -> not quotable (astra #3);
        # never inflate size past what the budget actually buys.
        if not q.get("affordable"):
            return None
        size = int(q["shares_per_side"])
    cost_per_pair = our_bid + no_price
    return QuotePlan(
        condition_id=str(row.get("condition_id", "")),
        question=str(row.get("question", "")),
        yes_token=str(yes_token),
        no_token=str(no_token),
        mid=mid,
        our_bid=our_bid,
        our_ask=our_ask,
        no_price=no_price,
        size=size,
        tick=tick,
        v_cents=v_cents,
        min_size=min_size,
        cost_per_pair=cost_per_pair,
        total_cost=cost_per_pair * size,
        est_payout_daily=float(q.get("payout_daily_usd") or 0.0),
        book_source=source,
        would_cross=would_cross,
    )


def format_plan(plan: QuotePlan) -> str:
    return (
        f"pool: {plan.question[:64]}\n"
        f"mid {plan.mid} ({plan.book_source}) | v={plan.v_cents}c | tick {plan.tick}\n"
        f"quote: Buy YES @ {plan.our_bid} + Buy NO @ {plan.no_price} (postOnly, {plan.size} shares/side)\n"
        f"cost: {plan.cost_per_pair}/pair x {plan.size} = ${plan.total_cost:.2f} pUSD | "
        f"est payout ${plan.est_payout_daily:.2f}/d"
        + (" | WARNING: bid would cross (post-only reject risk)" if plan.would_cross else "")
    )


# --------------------------------------------------------------------------
# Order placement + error matrix (architecture §4.3)
# --------------------------------------------------------------------------


_UNSET = object()

_NOOP_CANCEL = SimpleNamespace(canceled=[], not_canceled={})


async def place_two_sided(
    stack: ExecutionStack, plan: QuotePlan, *, builder_code: Any = _UNSET
) -> List[Tuple[str, Decimal, Any]]:
    """Buy YES @ our_bid + Buy NO @ no_price, both postOnly. Returns [(side, price, resp)].

    builder_code=_UNSET -> attribute to the stack builder code; None -> unattributed
    (own-MM wallet stays isolated from external user trades, astra #8). A per-leg
    failure is captured as a resp with ok=False so a partial pair still audits
    and reconciles (astra #4).
    """
    code = (stack.builder_code or None) if builder_code is _UNSET else (builder_code or None)
    client = stack.session_client
    out: List[Tuple[str, Decimal, Any]] = []
    for side, token, price in (
        ("YES", plan.yes_token, plan.our_bid),
        ("NO", plan.no_token, plan.no_price),
    ):
        try:
            resp = await client.place_limit_order(
                token_id=token,
                price=str(price),
                size=str(plan.size),
                side="BUY",
                post_only=True,
                builder_code=code,
            )
        except Exception as e:
            log.warning("place %s leg failed for %s: %s", side, plan.condition_id, e)
            resp = SimpleNamespace(ok=False, code="EXCEPTION", message=str(e), order_id=None)
        out.append((side, price, resp))
    return out


def classify_order_response(resp: Any) -> Tuple[str, str]:
    """-> (kind, detail); kind in the §4.3 matrix."""
    if getattr(resp, "ok", None) is True:
        return ("ACCEPTED", str(getattr(resp, "order_id", "") or ""))
    code = str(getattr(resp, "code", "") or "")
    msg = str(getattr(resp, "message", "") or "")
    text = f"{code} {msg}".lower()
    if "post-only" in text or "post only" in text or "crosses book" in text:
        return ("POST_ONLY_CROSS", msg or code)
    if "tick" in text:
        return ("TICK", msg or code)
    if "size lower than the minimum" in text or ("minimum" in text and "size" in text):
        return ("MIN_SIZE", msg or code)
    if "balance" in text or "allowance" in text:
        return ("BALANCE_ALLOWANCE", msg or code)
    if "fully filled" in text or "no orders found" in text:
        return ("FOK_FAK", msg or code)
    if "builder" in text and ("disabled" in text or "not found" in text or "invalid" in text):
        return ("BUILDER_DISABLED", msg or code)
    return ("REJECTED", msg or code or "unknown")


def audit_pair(vault, ts: str, plan: QuotePlan, results: List[Tuple[str, Decimal, Any]], *, tg_user_id: Optional[int] = None) -> None:
    for side, price, resp in results:
        kind, detail = classify_order_response(resp)
        accepted = kind == "ACCEPTED"
        vault.audit_order(
            ts,
            tg_user_id=tg_user_id,
            order_id=detail if accepted else None,
            token_id=plan.yes_token if side == "YES" else plan.no_token,
            side=side,
            price=str(price),
            size=str(plan.size),
            status=kind,
            code=None if accepted else kind,
            message=None if accepted else detail,
        )


# --------------------------------------------------------------------------
# Scoring / orders / cancel / reconciliation
# --------------------------------------------------------------------------


async def scoring_status(stack: ExecutionStack, order_ids: List[str]) -> List[bool]:
    out: List[bool] = []
    for oid in order_ids:
        try:
            out.append(bool(await stack.session_client.get_order_scoring(order_id=oid)))
        except Exception as e:
            log.warning("scoring check failed for %s: %s", oid, e)
            out.append(False)
    return out


async def list_open_orders(stack: ExecutionStack, market: Optional[str] = None) -> List[Any]:
    # list_open_orders returns AsyncPaginator[OpenOrder]; iterating it yields Page
    # objects, not orders -> walk items via iter_items() (astra #7).
    paginator = stack.session_client.list_open_orders(market=market)
    return [o async for o in paginator.iter_items()]


async def cancel_orders(
    stack: ExecutionStack, order_ids: Optional[List[str]] = None
) -> Any:
    client = stack.session_client
    if order_ids is None:
        return await client.cancel_all()
    if not order_ids:
        # empty id list = no side effect; cancel_all stays an explicit action (astra #2)
        return _NOOP_CANCEL
    return await client.cancel_orders(order_ids=order_ids)


async def builder_trades(
    stack: ExecutionStack, builder_code: str, *, after: Optional[str] = None
) -> List[Any]:
    paginator = stack.session_client.list_builder_trades(builder_code=builder_code, after=after)
    return [t async for t in paginator.iter_items()]


async def collateral_balance(stack: ExecutionStack) -> Any:
    return await stack.session_client.get_balance_allowance(asset_type="COLLATERAL")


# --------------------------------------------------------------------------
# Snapshot freshness (architecture §4.3: >15min -> STALE badge + admin alert)
# --------------------------------------------------------------------------


def snapshot_age_minutes(rows: List[Dict[str, Any]], now: Optional[datetime] = None) -> Optional[float]:
    ts = qe.latest_ts(rows)
    if not ts:
        return None
    try:
        t = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except ValueError:
        return None
    now = now or datetime.now(timezone.utc)
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return (now - t).total_seconds() / 60.0