"""
tokocrypto_order_executor.py — Stage 2 order execution layer for Tokocrypto.

Wraps TokocryptoClient with:
  - Supervised confirm gate (Phase 2: every order requires explicit 'y')
  - Dry-run mode (no real POST calls, prints [DRY RUN] prefix)
  - Supabase persistence via upsert_tokocrypto / update_tokocrypto_by_order_id
  - Telegram notifications via _send_toko_telegram (prefixes [Toko_Crypto_Spot])

ALL real-money orders are guarded by:
  1. validate_and_size — notional / min_qty / step checks before any API call
  2. _confirm — explicit 'y' gate when supervised=True
  3. dry_run=True — skips every _signed_post call entirely

NEVER import from binance.* — all exchange calls go through TokocryptoClient.
"""

from __future__ import annotations

import logging
import math
import os
import secrets
import socket
import threading
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_HALF_UP
from typing import Any

logger = logging.getLogger(__name__)

from core.clients.tokocrypto_client import (
    ExchangeBalance,
    TokocryptoClient,
    TokocryptoError,
    TokocryptoMalformedResponseError,
    TokocryptoSubmissionUnknownError,
)
from services.supabase_client import (
    claim_tokocrypto_oco_submission,
    finalize_tokocrypto_oco_claim,
    update_tokocrypto_by_order_id,
    upsert_tokocrypto,
    verify_tokocrypto_oco_claim,
)
from core.paper_trade_executor import _send_toko_telegram

_LIFECYCLE_LOCKS: dict[str, threading.RLock] = {}
_BASE_ASSET_LOCKS: dict[str, threading.RLock] = {}
_LIFECYCLE_LOCKS_GUARD = threading.Lock()
_UNKNOWN_ENTRY_SUBMISSIONS: set[str] = set()
_UNKNOWN_OCO_SUBMISSIONS: set[str] = set()
_ACTIVE_ENTRY_SUBMISSIONS: set[str] = set()


def _extract_base_asset(symbol: str, sym_info: Any = None) -> str:
    """Resolve base asset string safely without naive `_IDR`-only string replacement."""
    if sym_info is not None:
        raw_base = getattr(sym_info, "base_asset", None)
        if isinstance(raw_base, str) and raw_base.strip():
            return raw_base.strip().upper()
    s = str(symbol or "").strip().upper()
    if "_" in s:
        return s.split("_", 1)[0]
    for suffix in ("IDR", "USDT", "BIDR", "BUSD", "BTC", "ETH"):
        if s.endswith(suffix) and len(s) > len(suffix):
            return s[: -len(suffix)]
    return s


def base_asset_lock(symbol_or_asset: str) -> threading.RLock:
    """
    Return a shared per-base-asset RLock (in-process serialization across pairs
    sharing one spot wallet balance, e.g., VIRTUAL_IDR and VIRTUAL_USDT).
    Always acquire base_asset_lock BEFORE lifecycle_lock to prevent lock inversion.
    """
    key = _extract_base_asset(symbol_or_asset)
    with _LIFECYCLE_LOCKS_GUARD:
        return _BASE_ASSET_LOCKS.setdefault(key, threading.RLock())


def lifecycle_lock(symbol: str) -> threading.RLock:
    """Return a shared per-symbol lock; this coordinates threads in this process only."""
    key = str(symbol).upper()
    with _LIFECYCLE_LOCKS_GUARD:
        return _LIFECYCLE_LOCKS.setdefault(key, threading.RLock())


def entry_submission_unknown(symbol: str) -> bool:
    with _LIFECYCLE_LOCKS_GUARD:
        key = str(symbol).upper()
        return key in _UNKNOWN_ENTRY_SUBMISSIONS or key in _ACTIVE_ENTRY_SUBMISSIONS


def mark_entry_submission_unknown(symbol: str) -> None:
    with _LIFECYCLE_LOCKS_GUARD:
        _UNKNOWN_ENTRY_SUBMISSIONS.add(str(symbol).upper())


def mark_entry_submission_active(symbol: str) -> None:
    with _LIFECYCLE_LOCKS_GUARD:
        _ACTIVE_ENTRY_SUBMISSIONS.add(str(symbol).upper())


def release_entry_submission(symbol: str) -> None:
    with _LIFECYCLE_LOCKS_GUARD:
        key = str(symbol).strip().upper()
        _ACTIVE_ENTRY_SUBMISSIONS.discard(key)
        _UNKNOWN_ENTRY_SUBMISSIONS.discard(key)
        _ACTIVE_BUDGET_RESERVATIONS.pop(key, None)
        _DB_SYNCED_BUDGET_RESERVATIONS.discard(key)


def claim_oco_submission(entry_order_id: str) -> bool:
    with _LIFECYCLE_LOCKS_GUARD:
        if entry_order_id in _UNKNOWN_OCO_SUBMISSIONS:
            return False
        _UNKNOWN_OCO_SUBMISSIONS.add(entry_order_id)
        return True


def release_oco_submission(entry_order_id: str) -> None:
    with _LIFECYCLE_LOCKS_GUARD:
        _UNKNOWN_OCO_SUBMISSIONS.discard(entry_order_id)


_ACTIVE_RECOVERY_SUBMISSIONS: set[str] = set()


def claim_recovery_submission(entry_order_id: str) -> bool:
    with _LIFECYCLE_LOCKS_GUARD:
        key = str(entry_order_id).strip()
        if not key or key in _ACTIVE_RECOVERY_SUBMISSIONS:
            return False
        _ACTIVE_RECOVERY_SUBMISSIONS.add(key)
        return True


def release_recovery_submission(entry_order_id: str) -> None:
    with _LIFECYCLE_LOCKS_GUARD:
        _ACTIVE_RECOVERY_SUBMISSIONS.discard(str(entry_order_id).strip())


_ACTIVE_BUDGET_RESERVATIONS: dict[str, float] = {}
_DB_SYNCED_BUDGET_RESERVATIONS: set[str] = set()
_DB_RESERVATION_SYNC_SEQ: int = 0
_DB_SYNCED_RESERVATION_SEQ: dict[str, int] = {}


def claim_budget_reservation(symbol: str, amount_idr: float, *, from_db_sync: bool = False) -> None:
    global _DB_RESERVATION_SYNC_SEQ
    with _LIFECYCLE_LOCKS_GUARD:
        if not _DB_SYNCED_BUDGET_RESERVATIONS:
            _DB_SYNCED_RESERVATION_SEQ.clear()
        key = str(symbol).strip().upper()
        amt = float(amount_idr)
        if from_db_sync:
            # Never downgrade an active explicit in-process reservation (e.g. fee-inclusive
            # pre-POST claim in execute_entry) and never convert it into a DB-prunable entry!
            if key in _ACTIVE_BUDGET_RESERVATIONS and key not in _DB_SYNCED_BUDGET_RESERVATIONS:
                _ACTIVE_BUDGET_RESERVATIONS[key] = max(_ACTIVE_BUDGET_RESERVATIONS[key], amt)
            else:
                _DB_RESERVATION_SYNC_SEQ += 1
                _ACTIVE_BUDGET_RESERVATIONS[key] = amt
                _DB_SYNCED_BUDGET_RESERVATIONS.add(key)
                _DB_SYNCED_RESERVATION_SEQ[key] = _DB_RESERVATION_SYNC_SEQ
        else:
            _ACTIVE_BUDGET_RESERVATIONS[key] = amt
            _DB_SYNCED_BUDGET_RESERVATIONS.discard(key)
            _DB_SYNCED_RESERVATION_SEQ.pop(key, None)


def release_budget_reservation(symbol: str) -> None:
    with _LIFECYCLE_LOCKS_GUARD:
        key = str(symbol).strip().upper()
        _ACTIVE_BUDGET_RESERVATIONS.pop(key, None)
        _DB_SYNCED_BUDGET_RESERVATIONS.discard(key)
        _DB_SYNCED_RESERVATION_SEQ.pop(key, None)


def get_reserved_budget(exclude_symbol: str | None = None) -> float:
    with _LIFECYCLE_LOCKS_GUARD:
        ex = str(exclude_symbol).strip().upper() if exclude_symbol else None
        return sum(v for k, v in _ACTIVE_BUDGET_RESERVATIONS.items() if k != ex)


def sync_budget_reservations_from_db(
    trades: list[dict] | None = None, *, is_full_snapshot: bool | None = None
) -> None:
    """
    Re-hydrate active budget reservations from Supabase for any trades
    in pending or ambiguous states (RECONCILIATION_REQUIRED, ENTRY_SUBMISSION_UNKNOWN,
    ENTRY_SUBMISSION_PENDING, ENTRY_CANCEL_PENDING). Also prunes stale DB-synced
    reservations when a full DB snapshot shows a symbol is no longer pending/reconciling,
    fenced by `_DB_RESERVATION_SYNC_SEQ` so an older slow snapshot can never prune a
    newer DB-synced reservation hydrated after snapshot capture began.
    """
    global _DB_RESERVATION_SYNC_SEQ
    full_snap = (trades is None) if is_full_snapshot is None else bool(is_full_snapshot)
    with _LIFECYCLE_LOCKS_GUARD:
        if not _DB_SYNCED_BUDGET_RESERVATIONS:
            _DB_SYNCED_RESERVATION_SEQ.clear()
        seq_at_start = _DB_RESERVATION_SYNC_SEQ

    if trades is None:
        try:
            from services.supabase_client import fetch_all_tokocrypto_strict

            trades = fetch_all_tokocrypto_strict() or []
        except Exception as exc:
            logger.warning("Could not fetch trades to sync budget reservations: %s", exc)
            return

    db_reserved: dict[str, float] = {}
    for t in trades:
        if t.get("exit_status") == "OPEN":
            st = str(t.get("entry_status", "")).upper()
            raw_sym = t.get("symbol")
            sym_key = str(raw_sym).strip().upper() if raw_sym else ""
            if sym_key and st in (
                "RECONCILIATION_REQUIRED",
                "ENTRY_SUBMISSION_UNKNOWN",
                "ENTRY_SUBMISSION_PENDING",
                "ENTRY_CANCEL_PENDING",
            ):
                res_amt = float(t.get("entry_notional_idr") or t.get("slot_size_idr") or 0.0)
                if res_amt <= 0.0:
                    t_p = float(t.get("entry_price") or 0.0)
                    t_q = float(t.get("entry_qty") or 0.0)
                    res_amt = t_p * t_q
                # Every verified executed quote IDR (`entry_executed_quote_idr > 0`) has already left
                # live free IDR wallet balance (whether partial fill or 100% fill) and is counted in
                # `committed_idr`; reserve ONLY the remaining unexecuted notional to avoid double-counting.
                exec_quote_dec = _parse_nonneg_decimal(t.get("entry_executed_quote_idr"))
                if (
                    res_amt > 0.0
                    and exec_quote_dec is not None
                    and exec_quote_dec > Decimal("0")
                ):
                    res_amt = max(0.0, res_amt - float(exec_quote_dec))
                if res_amt > 0.0:
                    db_reserved[sym_key] = max(db_reserved.get(sym_key, 0.0), res_amt)

    with _LIFECYCLE_LOCKS_GUARD:
        if not _DB_SYNCED_BUDGET_RESERVATIONS:
            _DB_SYNCED_RESERVATION_SEQ.clear()
        for sym_key, amt in db_reserved.items():
            if sym_key in _ACTIVE_BUDGET_RESERVATIONS and sym_key not in _DB_SYNCED_BUDGET_RESERVATIONS:
                _ACTIVE_BUDGET_RESERVATIONS[sym_key] = max(_ACTIVE_BUDGET_RESERVATIONS[sym_key], amt)
            else:
                _DB_RESERVATION_SYNC_SEQ += 1
                _ACTIVE_BUDGET_RESERVATIONS[sym_key] = amt
                _DB_SYNCED_BUDGET_RESERVATIONS.add(sym_key)
                _DB_SYNCED_RESERVATION_SEQ[sym_key] = _DB_RESERVATION_SYNC_SEQ

        if full_snap:
            stale_keys = [
                k
                for k in list(_DB_SYNCED_BUDGET_RESERVATIONS)
                if k not in db_reserved
                and k not in _UNKNOWN_ENTRY_SUBMISSIONS
                and _DB_SYNCED_RESERVATION_SEQ.get(k, 0) <= seq_at_start
            ]
            for k in stale_keys:
                _ACTIVE_BUDGET_RESERVATIONS.pop(k, None)
                _DB_SYNCED_BUDGET_RESERVATIONS.discard(k)
                _DB_SYNCED_RESERVATION_SEQ.pop(k, None)


# ---------------------------------------------------------------------------
# Order status integer mapping (Tokocrypto uses int codes, not string literals)
# ---------------------------------------------------------------------------
_STATUS = {
    -2: "SYSTEM_PROCESSING",
    0: "NEW",
    1: "PARTIALLY_FILLED",
    2: "FILLED",
    3: "CANCELED",
    4: "PENDING_CANCEL",
    5: "REJECTED",
    6: "EXPIRED",
}


# ---------------------------------------------------------------------------
# Supervised gate — module-level so tests can patch it directly
# ---------------------------------------------------------------------------


def _confirm(prompt: str) -> bool:
    """
    Phase 2 supervised gate.  Returns True only on explicit 'y' / 'yes' answer.

    In non-interactive contexts (CI, tests with stdin closed) input() raises
    EOFError — caught here and returns False (safe default: abort).
    """
    try:
        ans = input(f"\n  {prompt} [y/N]: ").strip().lower()
    except EOFError:
        # Non-interactive context → safe default: abort
        return False
    return ans in ("y", "yes")


# ---------------------------------------------------------------------------
# Decimal precision helpers & Pre-flight OCO eligibility
# ---------------------------------------------------------------------------


def decimal_round_step(value: Decimal, step: Decimal) -> Decimal:
    """Floor value down to nearest multiple of step."""
    if step <= Decimal("0"):
        return value
    steps = (value / step).to_integral_value(rounding=ROUND_FLOOR)
    return steps * step


def decimal_round_tick(value: Decimal, tick: Decimal) -> Decimal:
    """Round price to nearest multiple of tick using ROUND_HALF_UP."""
    if tick <= Decimal("0"):
        return value
    ticks = (value / tick).to_integral_value(rounding=ROUND_HALF_UP)
    return ticks * tick


def _parse_nonneg_decimal(raw: Any) -> Decimal | None:
    """Parse a non-negative finite Decimal from scalar/string; missing/invalid -> None."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, Decimal):
        return raw if raw.is_finite() and raw >= Decimal("0") else None
    s = str(raw).strip()
    if not s:
        return None
    try:
        val = Decimal(s)
    except (InvalidOperation, ValueError):
        return None
    if not val.is_finite() or val < Decimal("0"):
        return None
    return val


def _normalize_detail_input(raw_or_norm: dict) -> dict:
    if not isinstance(raw_or_norm, dict):
        raise TokocryptoMalformedResponseError("order_detail must be a dict")
    if "executed_qty_str" in raw_or_norm and "cfx_fee_str" in raw_or_norm:
        return raw_or_norm
    return TokocryptoClient.normalize_order_detail(raw_or_norm)


def _normalize_fill_input(raw_or_norm: dict) -> dict:
    if not isinstance(raw_or_norm, dict):
        raise TokocryptoMalformedResponseError("trade fill must be a dict")
    if "qty_str" in raw_or_norm and "commission_str" in raw_or_norm and "trade_id" in raw_or_norm:
        return raw_or_norm
    return TokocryptoClient.normalize_trade_fill(raw_or_norm)


def reconcile_buy_net_base_quantity(
    *,
    symbol: str,
    entry_order_id: str | int,
    base_asset: str,
    order_detail: dict | None,
    order_trades: list[dict] | None,
    step_size: Decimal | float | str | None = None,
    assume_commission_excludes_cfx: bool = False,
) -> dict:
    """
    Fail-closed Decimal reconciliation of net received base-asset quantity for a BUY order.

    Invariants:
      1. Missing/None fee fields (commission, commissionAsset, cfxFee, taxFee, taxFeeAsset
         when fee > 0) are NEVER treated as zero — return UNVERIFIED_COMMISSION.
      2. Fills from GET /open/v1/orders/trades are strictly filtered by orderId/symbol/isBuyer,
         deduplicated by tradeId (rejecting conflicting duplicates), and summed in Decimal.
      3. Sum of matched fill qty MUST equal order_detail executedQty (> 0).
      4. Because populated orders/trades responses from live Tokocrypto fills remain unverified
         for commission vs cfxFee overlap, if BOTH base-asset trading commission > 0 and
         base-asset cfxFee > 0 appear and assume_commission_excludes_cfx is False, fail closed
         with UNPROVEN_FEE_OVERLAP instead of guessing.
    """
    norm_sym = str(symbol or "").strip().upper()
    norm_oid = str(entry_order_id or "").strip()
    norm_base = str(base_asset or "").strip().upper()

    def _fail(status: str, reason: str, **extra: Any) -> dict:
        out = {
            "status": status,
            "verified": False,
            "symbol": norm_sym,
            "order_id": norm_oid,
            "base_asset": norm_base,
            "executed_qty": extra.get("executed_qty"),
            "trading_commission_base": extra.get("trading_commission_base"),
            "cfx_fee_base": extra.get("cfx_fee_base"),
            "tax_fee_base": extra.get("tax_fee_base"),
            "net_qty": None,
            "usable_qty": None,
            "fill_count": extra.get("fill_count", 0),
            "non_base_fees": extra.get("non_base_fees", {}),
            "reason": reason,
        }
        return out

    if not norm_oid or not norm_base or not isinstance(order_detail, dict):
        return _fail("UNVERIFIED_COMMISSION", "MISSING_ORDER_DETAIL_OR_IDENTIFIERS")

    try:
        detail = _normalize_detail_input(order_detail)
    except TokocryptoMalformedResponseError:
        return _fail("UNVERIFIED_COMMISSION", "MALFORMED_ORDER_DETAIL")

    executed_qty = _parse_nonneg_decimal(detail.get("executed_qty_str"))
    if executed_qty is None or executed_qty <= Decimal("0"):
        return _fail("UNVERIFIED_COMMISSION", "MISSING_OR_NON_POSITIVE_EXECUTED_QTY")

    cfx_fee = _parse_nonneg_decimal(detail.get("cfx_fee_str"))
    tax_fee = _parse_nonneg_decimal(detail.get("tax_fee_str"))
    if cfx_fee is None or tax_fee is None:
        return _fail(
            "UNVERIFIED_COMMISSION",
            "MISSING_ORDER_DETAIL_LEVY_OR_TAX_FIELDS",
            executed_qty=executed_qty,
        )

    tax_fee_asset = str(detail.get("tax_fee_asset") or "").strip().upper()
    non_base_fees: dict[str, Decimal] = {}
    cfx_fee_base = Decimal("0")
    tax_fee_base = Decimal("0")
    if cfx_fee > Decimal("0") or tax_fee > Decimal("0"):
        if not tax_fee_asset:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "MISSING_TAX_FEE_ASSET_ON_POSITIVE_LEVY",
                executed_qty=executed_qty,
            )
        if tax_fee_asset == norm_base:
            cfx_fee_base = cfx_fee
            tax_fee_base = tax_fee
        else:
            non_base_fees[tax_fee_asset] = (
                non_base_fees.get(tax_fee_asset, Decimal("0")) + cfx_fee + tax_fee
            )

    if not isinstance(order_trades, list) or len(order_trades) == 0:
        return _fail(
            "UNVERIFIED_COMMISSION",
            "MISSING_OR_EMPTY_ORDER_TRADES",
            executed_qty=executed_qty,
            cfx_fee_base=cfx_fee_base,
            tax_fee_base=tax_fee_base,
            non_base_fees=non_base_fees,
        )

    seen_fills: dict[str, tuple[str, str, Decimal, Decimal, str | None]] = {}
    fill_qty_sum = Decimal("0")
    trading_comm_base = Decimal("0")
    matched_count = 0

    for raw_fill in order_trades:
        try:
            fill = _normalize_fill_input(raw_fill)
        except TokocryptoMalformedResponseError:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "MALFORMED_TRADE_FILL",
                executed_qty=executed_qty,
            )

        fill_oid = str(fill.get("order_id") or "").strip()
        if not fill_oid:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "MISSING_FILL_ORDER_ID",
                executed_qty=executed_qty,
            )
        if fill_oid != norm_oid:
            continue

        fill_sym = str(fill.get("symbol") or "").strip().upper()
        if fill_sym and norm_sym and fill_sym != norm_sym:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "FILL_SYMBOL_MISMATCH",
                executed_qty=executed_qty,
            )

        if fill.get("is_buyer") is not True:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "FILL_IS_BUYER_NOT_TRUE",
                executed_qty=executed_qty,
            )

        trade_id = str(fill.get("trade_id") or "").strip()
        if not trade_id:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "MISSING_FILL_TRADE_ID",
                executed_qty=executed_qty,
            )

        qty_val = _parse_nonneg_decimal(fill.get("qty_str"))
        if qty_val is None or qty_val <= Decimal("0"):
            return _fail(
                "UNVERIFIED_COMMISSION",
                "MISSING_OR_INVALID_FILL_QTY",
                executed_qty=executed_qty,
            )

        comm_val = _parse_nonneg_decimal(fill.get("commission_str"))
        if comm_val is None:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "MISSING_FILL_COMMISSION",
                executed_qty=executed_qty,
            )

        comm_asset_raw = fill.get("commission_asset")
        comm_asset = (
            str(comm_asset_raw).strip().upper()
            if isinstance(comm_asset_raw, str) and comm_asset_raw.strip()
            else None
        )
        if comm_val > Decimal("0") and not comm_asset:
            return _fail(
                "UNVERIFIED_COMMISSION",
                "MISSING_FILL_COMMISSION_ASSET",
                executed_qty=executed_qty,
            )

        price_fp = _parse_nonneg_decimal(fill.get("price_str"))
        quote_fp = _parse_nonneg_decimal(fill.get("quote_qty_str"))
        fingerprint = (fill_oid, fill_sym, qty_val, comm_val, comm_asset, price_fp, quote_fp)
        if trade_id in seen_fills:
            if seen_fills[trade_id] != fingerprint:
                return _fail(
                    "UNVERIFIED_COMMISSION",
                    "CONFLICTING_DUPLICATE_TRADE_ID",
                    executed_qty=executed_qty,
                )
            continue

        seen_fills[trade_id] = fingerprint
        matched_count += 1
        fill_qty_sum += qty_val
        if comm_val > Decimal("0") and comm_asset is not None:
            if comm_asset == norm_base:
                trading_comm_base += comm_val
            else:
                non_base_fees[comm_asset] = (
                    non_base_fees.get(comm_asset, Decimal("0")) + comm_val
                )

    if matched_count == 0:
        return _fail(
            "UNVERIFIED_COMMISSION",
            "NO_MATCHING_ORDER_TRADES",
            executed_qty=executed_qty,
            cfx_fee_base=cfx_fee_base,
            tax_fee_base=tax_fee_base,
            non_base_fees=non_base_fees,
        )

    if fill_qty_sum != executed_qty:
        return _fail(
            "UNVERIFIED_COMMISSION",
            f"FILL_SUM_MISMATCH_EXECUTED_QTY ({fill_qty_sum} != {executed_qty})",
            executed_qty=executed_qty,
            trading_commission_base=trading_comm_base,
            cfx_fee_base=cfx_fee_base,
            tax_fee_base=tax_fee_base,
            fill_count=matched_count,
            non_base_fees=non_base_fees,
        )

    if (
        cfx_fee_base > Decimal("0")
        and trading_comm_base > Decimal("0")
        and not assume_commission_excludes_cfx
    ):
        return _fail(
            "UNPROVEN_FEE_OVERLAP",
            "BOTH_BASE_COMMISSION_AND_CFX_FEE_PRESENT_WITHOUT_OVERLAP_PROOF",
            executed_qty=executed_qty,
            trading_commission_base=trading_comm_base,
            cfx_fee_base=cfx_fee_base,
            tax_fee_base=tax_fee_base,
            fill_count=matched_count,
            non_base_fees=non_base_fees,
        )

    total_base_fees = trading_comm_base + cfx_fee_base + tax_fee_base
    net_qty = executed_qty - total_base_fees
    if net_qty <= Decimal("0"):
        return _fail(
            "UNVERIFIED_COMMISSION",
            f"NON_POSITIVE_NET_QTY ({net_qty})",
            executed_qty=executed_qty,
            trading_commission_base=trading_comm_base,
            cfx_fee_base=cfx_fee_base,
            tax_fee_base=tax_fee_base,
            fill_count=matched_count,
            non_base_fees=non_base_fees,
        )

    step_dec = _parse_nonneg_decimal(step_size) if step_size is not None else None
    usable_qty = (
        decimal_round_step(net_qty, step_dec)
        if step_dec is not None and step_dec > Decimal("0")
        else net_qty
    )
    status = "PROVEN_BASE" if total_base_fees > Decimal("0") else "PROVEN_NON_BASE"
    return {
        "status": status,
        "verified": True,
        "symbol": norm_sym,
        "order_id": norm_oid,
        "base_asset": norm_base,
        "executed_qty": executed_qty,
        "trading_commission_base": trading_comm_base,
        "cfx_fee_base": cfx_fee_base,
        "tax_fee_base": tax_fee_base,
        "net_qty": net_qty,
        "usable_qty": usable_qty,
        "fill_count": matched_count,
        "non_base_fees": non_base_fees,
        "reason": "OK",
    }


_EXCLUDED_ENTRY_ORDER_IDS: frozenset[str] = frozenset({"926294631", "884072419"})
_SELL_HISTORY_LIMIT = 1000
_VERIFIED_MARKET_SELL_CONTEXT = threading.local()
_MARKET_SELL_AUTH_LOCK = threading.Lock()
_PENDING_MARKET_SELL_AUTHS: dict[str, dict[str, Any]] = {}
_OCO_CLAIM_CONSUME_LOCK = threading.Lock()
_CONSUMED_OCO_CLAIM_TOKENS: set[tuple[str, str]] = set()


def _validate_oco_claim_authorization(trade: dict, sym: str) -> str | None:
    """
    Fail-closed cross-process claim authorization check before any OCO submission.

    Requires:
      1. Valid non-excluded entry_order_id
      2. State == OCO_SUBMISSION_PENDING
      3. Well-formed oco_claim_token not already consumed in this process
      4. Positive PostgreSQL verification via verify_tokocrypto_oco_claim()
    """
    if not isinstance(trade, dict) or _is_excluded_trade(trade):
        return None
    entry_oid = str(trade.get("entry_order_id") or "").strip()
    if not entry_oid or entry_oid in _EXCLUDED_ENTRY_ORDER_IDS:
        print(f"  ✗ place_oco: missing or excluded entry_order_id for {sym}; blocking submission")
        return None

    oco_state_cur = str(trade.get("oco_state") or "").strip().upper()
    if oco_state_cur != "OCO_SUBMISSION_PENDING":
        print(
            f"  ✗ place_oco: {sym} requires confirmed OCO_SUBMISSION_PENDING atomic claim "
            f"(got oco_state={oco_state_cur or 'NONE'!r}); blocking un-claimed submission"
        )
        return None

    raw_tok = trade.get("oco_claim_token")
    if not isinstance(raw_tok, str):
        print(f"  ✗ place_oco: {sym} missing string oco_claim_token; blocking submission")
        return None
    claim_token = raw_tok.strip()
    if len(claim_token) < 8 or any(ch.isspace() for ch in claim_token):
        print(f"  ✗ place_oco: {sym} malformed oco_claim_token; blocking submission")
        return None

    with _OCO_CLAIM_CONSUME_LOCK:
        if (entry_oid, claim_token) in _CONSUMED_OCO_CLAIM_TOKENS:
            print(
                f"  ✗ place_oco: {sym} claim token for entry {entry_oid} already consumed; "
                "blocking replay"
            )
            return None

    try:
        ver_res = verify_tokocrypto_oco_claim(entry_oid, claim_token)
    except Exception as exc:
        print(
            f"  ✗ place_oco: {sym} claim verification failed ({exc}); blocking submission"
        )
        return None

    ver_status = str((ver_res or {}).get("status") or "UNKNOWN").strip().upper()
    ver_oid = str((ver_res or {}).get("entry_order_id") or "").strip() if isinstance(ver_res, dict) else ""
    ver_tok = str((ver_res or {}).get("claim_token") or "").strip() if isinstance(ver_res, dict) else ""
    ver_state = str((ver_res or {}).get("oco_state") or "").strip().upper() if isinstance(ver_res, dict) else ""
    if (
        not isinstance(ver_res, dict)
        or ver_status != "CONFIRMED"
        or ver_oid != entry_oid
        or ver_tok != claim_token
        or ver_state != "OCO_SUBMISSION_PENDING"
    ):
        reason = ver_res.get("reason", "") if isinstance(ver_res, dict) else ""
        print(
            f"  ✗ place_oco: {sym} claim token unconfirmed by DB "
            f"(status={ver_status}, reason={reason}); blocking submission"
        )
        return None

    raw_claim_age = ver_res.get("claim_age_sec")
    if raw_claim_age is not None and not isinstance(raw_claim_age, bool):
        try:
            db_claim_age = float(raw_claim_age)
            if not (-5.0 <= db_claim_age < 25.0):
                print(
                    f"  ✗ place_oco: {sym} DB OCO claim lease expired before submission "
                    f"(db_age={db_claim_age:.2f}s >= 25.0s); blocking submission"
                )
                return None
        except (TypeError, ValueError) as age_exc:
            print(
                f"  ✗ place_oco: {sym} malformed DB OCO claim_age_sec ({age_exc}); blocking submission"
            )
            return None
    else:
        explicit_null_ts = "claimed_at" in ver_res and (
            ver_res.get("claimed_at") is None or not str(ver_res.get("claimed_at")).strip()
        )
        if explicit_null_ts:
            print(
                f"  ✗ place_oco: {sym} missing OCO claim timestamp in verification response; blocking submission"
            )
            return None
        raw_claimed_at = (
            ver_res.get("claimed_at")
            if ver_res.get("claimed_at") is not None
            else trade.get("oco_claimed_at")
        )
        if raw_claimed_at is not None and str(raw_claimed_at).strip():
            try:
                c_str = str(raw_claimed_at).strip().replace("Z", "+00:00")
                c_dt = datetime.fromisoformat(c_str)
                if c_dt.tzinfo is None:
                    c_dt = c_dt.replace(tzinfo=timezone.utc)
                claim_age_sec = (datetime.now(timezone.utc) - c_dt).total_seconds()
                if not (-5.0 <= claim_age_sec < 25.0):
                    print(
                        f"  ✗ place_oco: {sym} OCO claim expired or skewed before submission "
                        f"(age={claim_age_sec:.2f}s >= 25.0s); blocking submission"
                    )
                    return None
            except Exception as ts_exc:
                print(
                    f"  ✗ place_oco: {sym} malformed OCO claim timestamp ({ts_exc}); blocking submission"
                )
                return None

    return claim_token


def _is_excluded_trade(trade: dict | None) -> bool:
    """Return True for explicitly excluded trades (e.g., Trade #35 VIRTUAL_IDR)."""
    if not isinstance(trade, dict):
        return False
    oid = str(trade.get("entry_order_id") or "").strip()
    if oid in _EXCLUDED_ENTRY_ORDER_IDS:
        return True
    sym = str(trade.get("symbol") or "").strip().upper()
    raw_id = trade.get("id")
    if raw_id is not None and sym == "VIRTUAL_IDR":
        try:
            if int(raw_id) == 35:
                return True
        except (TypeError, ValueError):
            pass
    return False


def _normalize_epoch_ms(raw_ts: Any) -> int:
    """Normalize epoch seconds/milliseconds to integer milliseconds; invalid -> 0."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return 0
    try:
        f_val = float(raw_ts)
    except (TypeError, ValueError):
        return 0
    if not math.isfinite(f_val) or f_val <= 0:
        return 0
    val = int(f_val)
    if val <= 0:
        return 0
    if val < 100_000_000_000:
        val *= 1000
    return val


def _is_present_nonzero_ts(raw_ts: Any) -> bool:
    if raw_ts is None or isinstance(raw_ts, bool):
        return isinstance(raw_ts, bool)
    s = str(raw_ts).strip()
    if not s or s in ("0", "0.0"):
        return False
    return True


def extract_exchange_entry_time_ms(detail: Any) -> tuple[int, str]:
    """
    Strictly extract exchange BUY order creation/fill timestamp (epoch ms).
    Never synthesizes wall-clock timestamps. Fails closed on absent, zero,
    malformed, or ambiguous timestamps.
    """
    if not isinstance(detail, dict):
        return 0, "MISSING_ENTRY_DETAIL"

    raw_create = detail.get("createTime")
    raw_time = detail.get("time")

    if _is_present_nonzero_ts(raw_create):
        ct_ms = _normalize_epoch_ms(raw_create)
        if ct_ms <= 0:
            return 0, "MALFORMED_ENTRY_CREATE_TIME"
    else:
        ct_ms = 0

    if _is_present_nonzero_ts(raw_time):
        tm_ms = _normalize_epoch_ms(raw_time)
        if tm_ms <= 0:
            return 0, "MALFORMED_ENTRY_TIME"
    else:
        tm_ms = 0

    if ct_ms > 0 and tm_ms > 0 and tm_ms < ct_ms:
        return 0, "AMBIGUOUS_ENTRY_TIMESTAMP_ORDER"

    resolved = ct_ms if ct_ms > 0 else tm_ms
    if resolved <= 0:
        return 0, "MISSING_ENTRY_TIMESTAMP"
    return resolved, "OK"


def _extract_order_create_time_ms(ord_item: dict) -> int:
    """
    Extract original order creation time (epoch ms) without using updateTime.
    Falls back to `time` ONLY when `createTime` is absent/None.
    """
    if "createTime" in ord_item and ord_item.get("createTime") is not None:
        raw_ct = ord_item.get("createTime")
        if str(raw_ct).strip() not in ("", "0", "0.0"):
            return _normalize_epoch_ms(raw_ct)
    if "time" in ord_item and ord_item.get("time") is not None:
        return _normalize_epoch_ms(ord_item.get("time"))
    return 0


def _issue_market_sell_auth(
    executor_obj: Any,
    *,
    trade: dict,
    symbol: str,
    quantity: Decimal,
    remaining_attributable_qty: Decimal,
    operation: str = "recover_stuck_sl",
) -> dict[str, Any] | None:
    """
    Mint a single-use, unforgeable authorization token bound to a specific
    trade ID, entry order ID, normalized symbol, verified quantity, and operation.
    """
    if not isinstance(trade, dict) or _is_excluded_trade(trade):
        return None
    entry_oid = str(trade.get("entry_order_id") or "").strip()
    if not entry_oid or entry_oid in _EXCLUDED_ENTRY_ORDER_IDS:
        return None
    if quantity <= Decimal("0") or remaining_attributable_qty <= Decimal("0"):
        return None
    if quantity > remaining_attributable_qty:
        return None

    raw_tid = trade.get("id")
    trade_id = (
        str(raw_tid).strip()
        if raw_tid is not None and str(raw_tid).strip() != ""
        else None
    )
    nonce = secrets.token_hex(16)
    record: dict[str, Any] = {
        "nonce": nonce,
        "executor_id": id(executor_obj),
        "thread_id": threading.get_ident(),
        "operation": operation,
        "symbol": symbol,
        "entry_order_id": entry_oid,
        "trade_id": trade_id,
        "verified_qty": quantity,
        "remaining_attributable_qty": remaining_attributable_qty,
        "trade_snapshot": dict(trade),
        "consumed": False,
    }
    with _MARKET_SELL_AUTH_LOCK:
        _PENDING_MARKET_SELL_AUTHS[nonce] = record

    return {
        "nonce": nonce,
        "operation": operation,
        "symbol": symbol,
        "entry_order_id": entry_oid,
        "trade_id": trade_id,
        "verified_qty": quantity,
    }


def _revoke_market_sell_auth(nonce: str | None) -> None:
    """Revoke a pending recovery authorization token unconditionally on exit."""
    if not nonce or not isinstance(nonce, str):
        return
    with _MARKET_SELL_AUTH_LOCK:
        rec = _PENDING_MARKET_SELL_AUTHS.pop(nonce, None)
        if isinstance(rec, dict):
            rec["consumed"] = True


def _consume_market_sell_auth(
    auth_ctx: Any,
    *,
    executor_obj: Any,
    symbol: str,
    req_qty: Decimal,
    trade: dict | None,
) -> tuple[bool, dict | None, str]:
    """
    Atomically validate and consume a single-use recovery MARKET SELL token.
    Fails closed on forged tokens, replay, mismatch, or Trade #35.
    """
    if not isinstance(auth_ctx, dict):
        return False, None, "MALFORMED_AUTH_CONTEXT"
    nonce = auth_ctx.get("nonce")
    if not isinstance(nonce, str) or not nonce:
        return False, None, "FORGED_AUTH_MISSING_NONCE"

    with _MARKET_SELL_AUTH_LOCK:
        record = _PENDING_MARKET_SELL_AUTHS.pop(nonce, None)
        if not isinstance(record, dict) or record.get("consumed"):
            return False, None, "FORGED_OR_REUSED_AUTH_TOKEN"
        record["consumed"] = True

    if record.get("executor_id") != id(executor_obj):
        return False, None, "AUTH_EXECUTOR_MISMATCH"
    if record.get("thread_id") != threading.get_ident():
        return False, None, "AUTH_THREAD_MISMATCH"
    if record.get("operation") != "recover_stuck_sl":
        return False, None, "AUTH_OPERATION_MISMATCH"
    if record.get("symbol") != symbol:
        return False, None, "AUTH_SYMBOL_MISMATCH"

    verified_qty = record.get("verified_qty")
    rem_qty = record.get("remaining_attributable_qty")
    if (
        not isinstance(verified_qty, Decimal)
        or not isinstance(rem_qty, Decimal)
        or req_qty != verified_qty
        or req_qty > rem_qty
    ):
        return False, None, "AUTH_QUANTITY_MISMATCH"

    rec_oid = str(record.get("entry_order_id") or "").strip()
    snap = record.get("trade_snapshot")
    if (
        not rec_oid
        or rec_oid in _EXCLUDED_ENTRY_ORDER_IDS
        or not isinstance(snap, dict)
        or _is_excluded_trade(snap)
    ):
        return False, None, "AUTH_EXCLUDED_OR_MISSING_POSITION"

    if trade is not None:
        if not isinstance(trade, dict) or _is_excluded_trade(trade):
            return False, None, "TRADE_EXCLUDED_OR_INVALID"
        passed_oid = str(trade.get("entry_order_id") or "").strip()
        if passed_oid != rec_oid:
            return False, None, "AUTH_ENTRY_ORDER_ID_MISMATCH"
        raw_passed_tid = trade.get("id")
        passed_tid = (
            str(raw_passed_tid).strip()
            if raw_passed_tid is not None and str(raw_passed_tid).strip() != ""
            else None
        )
        if passed_tid != record.get("trade_id"):
            return False, None, "AUTH_TRADE_ID_MISMATCH"
        passed_sym = str(trade.get("symbol") or "").strip().upper()
        if passed_sym and passed_sym != symbol:
            return False, None, "AUTH_TRADE_SYMBOL_MISMATCH"

    return True, snap, "OK"


def _normalize_order_side(raw_side: Any) -> str | None:
    """Normalize Tokocrypto integer/string side values to 'BUY', 'SELL', or None."""
    if raw_side is None or isinstance(raw_side, bool):
        return None
    s = str(raw_side).strip().upper()
    if s in ("0", "BUY"):
        return "BUY"
    if s in ("1", "SELL"):
        return "SELL"
    return None


def _parse_int_status(raw_status: Any) -> int | None:
    """Parse Tokocrypto order status code cleanly."""
    if raw_status is None or isinstance(raw_status, bool):
        return None
    s = str(raw_status).strip().upper()
    mapping = {
        "SYSTEM_PROCESSING": -2,
        "NEW": 0,
        "PARTIALLY_FILLED": 1,
        "FILLED": 2,
        "CANCELED": 3,
        "PENDING_CANCEL": 4,
        "REJECTED": 5,
        "EXPIRED": 6,
    }
    if s in mapping:
        return mapping[s]
    try:
        return int(s)
    except ValueError:
        return None


def _extract_symbol_assets(item: Any, normalize_fn: Any) -> tuple[str, str, str]:
    """Extract normalized (symbol, base_asset, quote_asset) from ExchangeSymbol or dict."""
    if isinstance(item, dict):
        raw_sym = item.get("symbol")
        raw_base = item.get("baseAsset") or item.get("base_asset")
        raw_quote = item.get("quoteAsset") or item.get("quote_asset")
    else:
        raw_sym = getattr(item, "symbol", None)
        raw_base = getattr(item, "base_asset", None)
        raw_quote = getattr(item, "quote_asset", None)

    raw_norm_sym = (
        normalize_fn(str(raw_sym))
        if callable(normalize_fn) and isinstance(raw_sym, str) and raw_sym.strip()
        else None
    )
    sym_s = (
        raw_norm_sym.strip().upper()
        if isinstance(raw_norm_sym, str) and raw_norm_sym.strip()
        else (str(raw_sym).strip().upper() if isinstance(raw_sym, str) and raw_sym.strip() else "")
    )
    base_s = raw_base.strip().upper() if isinstance(raw_base, str) and raw_base.strip() else ""
    quote_s = raw_quote.strip().upper() if isinstance(raw_quote, str) and raw_quote.strip() else ""

    if sym_s and (not base_s or not quote_s) and "_" in sym_s:
        parts = sym_s.split("_", 1)
        if not base_s:
            base_s = parts[0]
        if not quote_s:
            quote_s = parts[1]
    if sym_s and not base_s:
        base_s = _extract_base_asset(sym_s)
    return sym_s, base_s, quote_s


def _verify_cross_pair_inactivity(
    client: Any,
    norm_sym: str,
    entry_time_ms: int,
    normalize_fn: Any,
) -> tuple[bool, str, str, bool]:
    """
    Verify no open orders or post-entry activity exist on sibling type-1 pairs
    sharing the same base asset. Returns (ok, status, reason, transient).
    """
    if not callable(getattr(client, "get_symbols", None)):
        return False, "UNVERIFIED_SELL_HISTORY", "CLIENT_MISSING_GET_SYMBOLS", False

    try:
        all_symbols = client.get_symbols()
    except TokocryptoMalformedResponseError:
        return False, "UNVERIFIED_SELL_HISTORY", "MALFORMED_SYMBOLS_LIST", False
    except TokocryptoError as exc:
        return False, "SELL_HISTORY_UNAVAILABLE", f"GET_SYMBOLS_ERROR: {exc}", True
    except Exception as exc:
        return False, "SELL_HISTORY_UNAVAILABLE", f"GET_SYMBOLS_EXCEPTION: {exc}", False

    if not isinstance(all_symbols, list) or len(all_symbols) == 0:
        return False, "UNVERIFIED_SELL_HISTORY", "CROSS_PAIR_DISCOVERY_UNAVAILABLE", False

    target_base = _extract_base_asset(norm_sym)
    found_target = False
    parsed_entries: list[tuple[str, str, str]] = []
    for sym_entry in all_symbols:
        s_sym, s_base, s_quote = _extract_symbol_assets(sym_entry, normalize_fn)
        if not s_sym:
            return False, "UNVERIFIED_SELL_HISTORY", "MALFORMED_SYMBOL_ENTRY", False
        parsed_entries.append((s_sym, s_base, s_quote))
        if s_sym == norm_sym:
            found_target = True
            if s_base:
                target_base = s_base

    if not found_target:
        return False, "UNVERIFIED_SELL_HISTORY", "CROSS_PAIR_TARGET_SYMBOL_MISSING", False

    sibling_syms = sorted(
        {
            s_sym
            for s_sym, s_base, s_quote in parsed_entries
            if s_sym != norm_sym and (s_base == target_base or s_quote == target_base)
        }
    )

    for sib_sym in sibling_syms:
        try:
            sib_open = client.get_open_orders(sib_sym)
        except TokocryptoMalformedResponseError:
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_MALFORMED_OPEN:{sib_sym}", False
        except TokocryptoError as exc:
            return False, "SELL_HISTORY_UNAVAILABLE", f"CROSS_PAIR_OPEN_ERROR:{sib_sym}:{exc}", True
        except Exception as exc:
            return False, "SELL_HISTORY_UNAVAILABLE", f"CROSS_PAIR_OPEN_EXC:{sib_sym}:{exc}", False

        if not isinstance(sib_open, list):
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_OPEN_NOT_LIST:{sib_sym}", False
        if len(sib_open) > 0:
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_OPEN_ORDER_PRESENT:{sib_sym}", False

        try:
            sib_hist = client.get_order_history(sib_sym, limit=_SELL_HISTORY_LIMIT)
        except TokocryptoMalformedResponseError:
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_MALFORMED_HISTORY:{sib_sym}", False
        except TokocryptoError as exc:
            return False, "SELL_HISTORY_UNAVAILABLE", f"CROSS_PAIR_HISTORY_ERROR:{sib_sym}:{exc}", True
        except Exception as exc:
            return False, "SELL_HISTORY_UNAVAILABLE", f"CROSS_PAIR_HISTORY_EXC:{sib_sym}:{exc}", False

        if not isinstance(sib_hist, list):
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_HISTORY_NOT_LIST:{sib_sym}", False
        if len(sib_hist) >= _SELL_HISTORY_LIMIT:
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_HISTORY_TRUNCATED:{sib_sym}", False

        for ord_item in sib_hist:
            if not isinstance(ord_item, dict):
                return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_MALFORMED_ORDER:{sib_sym}", False
            o_time_ms = _extract_order_create_time_ms(ord_item)
            if o_time_ms <= 0:
                return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_ORDER_MISSING_TIME:{sib_sym}", False
            side = _normalize_order_side(ord_item.get("side"))
            status_code = _parse_int_status(ord_item.get("status"))
            exec_qty = _parse_nonneg_decimal(ord_item.get("executedQty"))
            if side is None or status_code is None or exec_qty is None:
                return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_MALFORMED_ORDER_FIELDS:{sib_sym}", False
            if o_time_ms >= entry_time_ms and (
                exec_qty > Decimal("0") or status_code in (-2, 0, 1, 4)
            ):
                return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_ACTIVITY_DETECTED:{sib_sym}", False

        try:
            sib_trades = client.get_order_trades(
                sib_sym, start_time=entry_time_ms, limit=_SELL_HISTORY_LIMIT
            )
        except TokocryptoMalformedResponseError:
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_MALFORMED_TRADES:{sib_sym}", False
        except TokocryptoError as exc:
            return False, "SELL_HISTORY_UNAVAILABLE", f"CROSS_PAIR_TRADES_ERROR:{sib_sym}:{exc}", True
        except Exception as exc:
            return False, "SELL_HISTORY_UNAVAILABLE", f"CROSS_PAIR_TRADES_EXC:{sib_sym}:{exc}", False

        if not isinstance(sib_trades, list):
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_TRADES_NOT_LIST:{sib_sym}", False
        if len(sib_trades) >= _SELL_HISTORY_LIMIT:
            return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_TRADES_TRUNCATED:{sib_sym}", False

        for raw_fill in sib_trades:
            try:
                fill = _normalize_fill_input(raw_fill)
            except TokocryptoMalformedResponseError:
                return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_MALFORMED_FILL:{sib_sym}", False
            f_time_ms = _normalize_epoch_ms(fill.get("time"))
            f_qty = _parse_nonneg_decimal(fill.get("qty_str"))
            if f_time_ms <= 0 or f_qty is None or f_qty <= Decimal("0"):
                return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_INVALID_FILL:{sib_sym}", False
            if f_time_ms >= entry_time_ms:
                return False, "UNVERIFIED_SELL_HISTORY", f"CROSS_PAIR_FILL_DETECTED:{sib_sym}", False

    return True, "OK", "OK", False


def reconcile_position_sell_inventory(
    client: Any,
    trade: dict,
    symbol: str,
    verified_net_buy_qty: Decimal,
    *,
    step_size: Decimal | str | float | None = None,
    entry_detail: dict | None = None,
    allow_open_order_ids: set[str] | tuple[str, ...] = (),
) -> dict:
    """
    Fail-closed Decimal reconciliation of post-entry SELL orders and fills for a
    specific BUY lifecycle.

    Computes:
        remaining_attributable_qty = verified_net_buy_qty - verified_post_entry_sell_qty

    Cross-validates GET /open/v1/orders (type=1 open & type=2 history) against
    GET /open/v1/orders/trades. Fails closed if SELL history is unavailable,
    truncated, ambiguous, malformed, or lacks matching order/fill records.
    """
    raw_norm = (
        client.normalize_symbol(symbol)
        if hasattr(client, "normalize_symbol") and callable(client.normalize_symbol)
        else None
    )
    norm_sym = (
        raw_norm.strip().upper()
        if isinstance(raw_norm, str)
        else str(symbol or "").strip().upper()
    )
    entry_oid = str((trade or {}).get("entry_order_id") or "").strip()
    step_dec = _parse_nonneg_decimal(step_size) or Decimal("0")

    def _fail(status: str, reason: str, *, transient: bool = False) -> dict:
        return {
            "status": status,
            "verified": False,
            "transient": transient,
            "symbol": norm_sym,
            "entry_order_id": entry_oid,
            "entry_time_ms": 0,
            "verified_net_buy_qty": verified_net_buy_qty,
            "bot_sell_qty": None,
            "manual_sell_qty": None,
            "verified_post_entry_sell_qty": None,
            "remaining_attributable_qty": None,
            "unrounded_remaining_qty": None,
            "is_residual_dust": False,
            "bot_sell_order_ids": [],
            "manual_sell_order_ids": [],
            "manual_sell_trade_ids": [],
            "avg_manual_sell_price": None,
            "last_manual_sell_time_ms": 0,
            "reason": reason,
        }

    if _is_excluded_trade(trade):
        return _fail("EXCLUDED_TRADE", "TRADE_EXPLICITLY_EXCLUDED")

    if not entry_oid:
        return _fail("UNVERIFIED_SELL_HISTORY", "MISSING_ENTRY_ORDER_ID")

    if not isinstance(verified_net_buy_qty, Decimal) or verified_net_buy_qty <= Decimal("0"):
        return _fail("UNVERIFIED_SELL_HISTORY", "INVALID_VERIFIED_NET_BUY_QTY")

    entry_time_ms = _normalize_epoch_ms(trade.get("entry_fill_time"))
    if entry_time_ms <= 0 and isinstance(entry_detail, dict):
        entry_time_ms, _ = extract_exchange_entry_time_ms(entry_detail)
    if entry_time_ms <= 0:
        if not callable(getattr(client, "get_order_detail", None)):
            return _fail("UNVERIFIED_SELL_HISTORY", "MISSING_ENTRY_TIMESTAMP")
        try:
            det = client.get_order_detail(norm_sym, entry_oid)
        except TokocryptoMalformedResponseError:
            return _fail("UNVERIFIED_SELL_HISTORY", "MALFORMED_ENTRY_DETAIL")
        except TokocryptoError as exc:
            return _fail("SELL_HISTORY_UNAVAILABLE", f"ENTRY_DETAIL_ERROR: {exc}", transient=True)
        except Exception as exc:
            return _fail("UNVERIFIED_SELL_HISTORY", f"ENTRY_DETAIL_EXCEPTION: {exc}")
        if isinstance(det, dict):
            entry_time_ms, _ = extract_exchange_entry_time_ms(det)

    if entry_time_ms <= 0:
        return _fail("UNVERIFIED_SELL_HISTORY", "MISSING_ENTRY_TIMESTAMP")

    for req_method in ("get_open_orders", "get_order_history", "get_order_trades"):
        if not callable(getattr(client, req_method, None)):
            return _fail("SELL_HISTORY_UNAVAILABLE", f"CLIENT_MISSING_{req_method.upper()}")

    norm_fn = (
        client.normalize_symbol
        if hasattr(client, "normalize_symbol") and callable(client.normalize_symbol)
        else lambda s: str(s or "").strip().upper()
    )
    cp_ok, cp_status, cp_reason, cp_transient = _verify_cross_pair_inactivity(
        client, norm_sym, entry_time_ms, norm_fn
    )
    if not cp_ok:
        return _fail(cp_status, cp_reason, transient=cp_transient)

    # 1. Open orders snapshot
    allow_set = {str(x).strip() for x in (allow_open_order_ids or ()) if str(x).strip()}
    try:
        open_orders = client.get_open_orders(norm_sym)
    except TokocryptoMalformedResponseError:
        return _fail("UNVERIFIED_SELL_HISTORY", "MALFORMED_OPEN_ORDERS")
    except TokocryptoError as exc:
        return _fail("SELL_HISTORY_UNAVAILABLE", f"OPEN_ORDERS_ERROR: {exc}", transient=True)
    except Exception as exc:
        return _fail("SELL_HISTORY_UNAVAILABLE", f"OPEN_ORDERS_EXCEPTION: {exc}")

    if not isinstance(open_orders, list):
        return _fail("UNVERIFIED_SELL_HISTORY", "OPEN_ORDERS_NOT_LIST")

    open_orders_by_id: dict[str, dict] = {}
    for item in open_orders:
        if not isinstance(item, dict):
            return _fail("UNVERIFIED_SELL_HISTORY", "MALFORMED_OPEN_ORDER_ITEM")
        oid = str(item.get("orderId") or "").strip()
        if not oid or oid not in allow_set:
            return _fail("UNVERIFIED_SELL_HISTORY", "UNEXPECTED_OPEN_ORDER_PRESENT")
        open_orders_by_id[oid] = item

    # 2. Historical orders snapshot (type=2)
    try:
        order_history = client.get_order_history(norm_sym, limit=_SELL_HISTORY_LIMIT)
    except TokocryptoMalformedResponseError:
        return _fail("UNVERIFIED_SELL_HISTORY", "MALFORMED_ORDER_HISTORY")
    except TokocryptoError as exc:
        return _fail("SELL_HISTORY_UNAVAILABLE", f"ORDER_HISTORY_ERROR: {exc}", transient=True)
    except Exception as exc:
        return _fail("SELL_HISTORY_UNAVAILABLE", f"ORDER_HISTORY_EXCEPTION: {exc}")

    if not isinstance(order_history, list):
        return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_HISTORY_NOT_LIST")
    if len(order_history) >= _SELL_HISTORY_LIMIT:
        return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_HISTORY_TRUNCATED")

    # 3. Trade fills snapshot since entry_time_ms
    try:
        symbol_trades = client.get_order_trades(
            norm_sym, start_time=entry_time_ms, limit=_SELL_HISTORY_LIMIT
        )
    except TokocryptoMalformedResponseError:
        return _fail("UNVERIFIED_SELL_HISTORY", "MALFORMED_TRADE_HISTORY")
    except TokocryptoError as exc:
        return _fail("SELL_HISTORY_UNAVAILABLE", f"TRADE_HISTORY_ERROR: {exc}", transient=True)
    except Exception as exc:
        return _fail("SELL_HISTORY_UNAVAILABLE", f"TRADE_HISTORY_EXCEPTION: {exc}")

    if not isinstance(symbol_trades, list):
        return _fail("UNVERIFIED_SELL_HISTORY", "TRADE_HISTORY_NOT_LIST")
    if len(symbol_trades) >= _SELL_HISTORY_LIMIT:
        return _fail("UNVERIFIED_SELL_HISTORY", "TRADE_HISTORY_TRUNCATED")

    # 4. Aggregate & validate fills from GET /open/v1/orders/trades
    seen_fills: dict[str, tuple] = {}
    sell_fills_by_order: dict[str, Decimal] = {}
    sell_quote_by_order: dict[str, Decimal] = {}
    sell_time_by_order: dict[str, int] = {}
    sell_trade_ids_by_order: dict[str, list[str]] = {}

    for raw_fill in symbol_trades:
        try:
            fill = _normalize_fill_input(raw_fill)
        except TokocryptoMalformedResponseError:
            return _fail("UNVERIFIED_SELL_HISTORY", "MALFORMED_TRADE_FILL")

        fill_oid = str(fill.get("order_id") or "").strip()
        if not fill_oid:
            return _fail("UNVERIFIED_SELL_HISTORY", "MISSING_FILL_ORDER_ID")

        fill_sym = str(fill.get("symbol") or "").strip().upper()
        if fill_sym and norm_sym and fill_sym != norm_sym:
            return _fail("UNVERIFIED_SELL_HISTORY", "FILL_SYMBOL_MISMATCH")

        is_buyer = fill.get("is_buyer")
        if is_buyer not in (True, False):
            return _fail("UNVERIFIED_SELL_HISTORY", "MISSING_FILL_IS_BUYER")

        trade_id = str(fill.get("trade_id") or "").strip()
        if not trade_id:
            return _fail("UNVERIFIED_SELL_HISTORY", "MISSING_FILL_TRADE_ID")

        qty_val = _parse_nonneg_decimal(fill.get("qty_str"))
        if qty_val is None or qty_val <= Decimal("0"):
            return _fail("UNVERIFIED_SELL_HISTORY", "INVALID_FILL_QTY")

        fill_time_ms = _normalize_epoch_ms(fill.get("time"))

        # Own entry BUY fills belong to the entry lifecycle; ignore after basic validation.
        if is_buyer is True and fill_oid == entry_oid:
            continue

        if fill_time_ms <= 0:
            return _fail("UNVERIFIED_SELL_HISTORY", "MISSING_FILL_TIMESTAMP")

        price_val = _parse_nonneg_decimal(fill.get("price_str"))
        quote_val = _parse_nonneg_decimal(fill.get("quote_qty_str"))
        if quote_val is None and price_val is not None:
            quote_val = qty_val * price_val

        fingerprint = (fill_oid, fill_sym, is_buyer, qty_val, fill_time_ms)
        if trade_id in seen_fills:
            if seen_fills[trade_id] != fingerprint:
                return _fail("UNVERIFIED_SELL_HISTORY", "CONFLICTING_DUPLICATE_TRADE_ID")
            continue
        seen_fills[trade_id] = fingerprint

        if is_buyer is True:
            if fill_time_ms >= entry_time_ms:
                return _fail("UNVERIFIED_SELL_HISTORY", "AMBIGUOUS_CONCURRENT_BUY_FILL")
            continue

        # SELL fill (is_buyer is False)
        if fill_time_ms < entry_time_ms:
            continue

        sell_fills_by_order[fill_oid] = sell_fills_by_order.get(fill_oid, Decimal("0")) + qty_val
        if quote_val is not None and quote_val > Decimal("0"):
            sell_quote_by_order[fill_oid] = sell_quote_by_order.get(fill_oid, Decimal("0")) + quote_val
        if fill_time_ms > sell_time_by_order.get(fill_oid, 0):
            sell_time_by_order[fill_oid] = fill_time_ms
        sell_trade_ids_by_order.setdefault(fill_oid, []).append(trade_id)

    # 5. Validate historical orders & cross-check against fills
    tp_oid = str(trade.get("tp_order_id") or "").strip()
    sl_oid = str(trade.get("sl_order_id") or "").strip()
    b_list_id = str(trade.get("b_order_list_id") or "").strip()
    bot_ids: set[str] = {oid for oid in (tp_oid, sl_oid) if oid and oid not in ("None", "0")}
    raw_entry_meta = trade.get("raw_entry_order")
    if isinstance(raw_entry_meta, dict):
        for extra_id in raw_entry_meta.get("bot_sell_order_ids") or ():
            s_id = str(extra_id or "").strip()
            if s_id:
                bot_ids.add(s_id)

    hist_sell_orders: dict[str, dict] = {}
    for ord_item in order_history:
        if not isinstance(ord_item, dict):
            return _fail("UNVERIFIED_SELL_HISTORY", "MALFORMED_ORDER_HISTORY_ITEM")

        o_sym_raw = ord_item.get("symbol")
        if o_sym_raw:
            o_sym = (
                client.normalize_symbol(str(o_sym_raw))
                if hasattr(client, "normalize_symbol") and callable(client.normalize_symbol)
                else str(o_sym_raw).strip().upper()
            )
            if o_sym != norm_sym:
                return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_SYMBOL_MISMATCH")

        oid = str(ord_item.get("orderId") or "").strip()
        if not oid:
            return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_MISSING_ID")

        side = _normalize_order_side(ord_item.get("side"))
        if side is None:
            return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_UNRECOGNIZED_SIDE")

        o_time_ms = _extract_order_create_time_ms(ord_item)
        if o_time_ms <= 0:
            return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_MISSING_TIMESTAMP")

        status_code = _parse_int_status(ord_item.get("status"))
        if status_code is None:
            return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_MISSING_STATUS")

        exec_qty = _parse_nonneg_decimal(ord_item.get("executedQty"))
        if exec_qty is None:
            return _fail("UNVERIFIED_SELL_HISTORY", "ORDER_MISSING_OR_INVALID_EXECUTED_QTY")

        if side == "BUY":
            if oid == entry_oid:
                continue
            if o_time_ms >= entry_time_ms:
                if exec_qty > Decimal("0") or status_code in (-2, 0, 1, 4):
                    return _fail("UNVERIFIED_SELL_HISTORY", "AMBIGUOUS_CONCURRENT_BUY_ORDER")
            continue

        # side == "SELL"
        is_relevant = (
            o_time_ms >= entry_time_ms
            or oid in sell_fills_by_order
            or oid in bot_ids
        )
        if not is_relevant:
            continue

        if status_code in (-2, 0, 1, 4) and oid not in allow_set:
            return _fail("UNVERIFIED_SELL_HISTORY", "ACTIVE_SELL_ORDER_IN_FLIGHT")

        if exec_qty > Decimal("0") or oid in sell_fills_by_order:
            o_list_id = str(
                ord_item.get("bOrderListId") or ord_item.get("orderListId") or ""
            ).strip()
            is_bot_leg = oid in bot_ids or (bool(b_list_id) and o_list_id == b_list_id)
            exec_price = _parse_nonneg_decimal(ord_item.get("executedPrice"))
            hist_sell_orders[oid] = {
                "order_id": oid,
                "exec_qty": exec_qty,
                "exec_price": exec_price,
                "time_ms": o_time_ms,
                "status": status_code,
                "is_bot_sell": is_bot_leg,
            }

    # Include explicitly allowed open orders (e.g., Phase C expired/active OCO leg) if they have fills
    for oid, open_item in open_orders_by_id.items():
        if oid in hist_sell_orders:
            continue
        side = _normalize_order_side(open_item.get("side"))
        if side == "SELL" and oid in sell_fills_by_order:
            exec_qty = _parse_nonneg_decimal(open_item.get("executedQty"))
            if exec_qty is None:
                return _fail("UNVERIFIED_SELL_HISTORY", "OPEN_LEG_MISSING_EXECUTED_QTY")
            hist_sell_orders[oid] = {
                "order_id": oid,
                "exec_qty": exec_qty,
                "exec_price": _parse_nonneg_decimal(open_item.get("executedPrice")),
                "time_ms": sell_time_by_order.get(oid, entry_time_ms),
                "status": _parse_int_status(open_item.get("status")) or 0,
                "is_bot_sell": oid in bot_ids,
            }

    all_sell_oids = set(hist_sell_orders.keys()) | set(sell_fills_by_order.keys())
    bot_sell_qty = Decimal("0")
    manual_sell_qty = Decimal("0")
    manual_sell_quote = Decimal("0")
    bot_sell_oids: list[str] = []
    manual_sell_oids: list[str] = []
    manual_sell_trade_ids: list[str] = []
    last_manual_sell_time_ms = 0

    for oid in sorted(all_sell_oids):
        h_ord = hist_sell_orders.get(oid)
        fill_sum = sell_fills_by_order.get(oid)

        if h_ord is None:
            return _fail("UNVERIFIED_SELL_HISTORY", f"SELL_ORDER_MISSING_FROM_HISTORY:{oid}")
        if (fill_sum is not None and fill_sum != h_ord["exec_qty"]) or (
            h_ord["exec_qty"] > Decimal("0") and fill_sum is None
        ):
            return _fail("UNVERIFIED_SELL_HISTORY", f"SELL_FILL_HISTORY_MISMATCH:{oid}")

        qty_sold = fill_sum if fill_sum is not None else h_ord["exec_qty"]
        if h_ord["is_bot_sell"]:
            bot_sell_qty += qty_sold
            bot_sell_oids.append(oid)
        else:
            manual_sell_qty += qty_sold
            manual_sell_oids.append(oid)
            manual_sell_trade_ids.extend(sell_trade_ids_by_order.get(oid, []))
            q_val = sell_quote_by_order.get(oid)
            if q_val is None and h_ord["exec_price"] is not None and h_ord["exec_price"] > Decimal("0"):
                q_val = qty_sold * h_ord["exec_price"]
            if q_val is not None and q_val > Decimal("0"):
                manual_sell_quote += q_val
            last_t = max(h_ord["time_ms"], sell_time_by_order.get(oid, 0))
            if last_t > last_manual_sell_time_ms:
                last_manual_sell_time_ms = last_t

    post_entry_sell_qty = bot_sell_qty + manual_sell_qty
    unrounded_remaining = verified_net_buy_qty - post_entry_sell_qty
    if unrounded_remaining < Decimal("0"):
        return _fail("UNVERIFIED_SELL_HISTORY", "OVER_SELL_OWNERSHIP_AMBIGUITY")

    is_residual_dust = False
    if unrounded_remaining == Decimal("0"):
        remaining_qty = Decimal("0")
    elif (
        post_entry_sell_qty > Decimal("0")
        and step_dec > Decimal("0")
        and unrounded_remaining < step_dec
    ):
        remaining_qty = Decimal("0")
        is_residual_dust = True
    else:
        remaining_qty = unrounded_remaining

    avg_manual_sell_price: Decimal | None = None
    if manual_sell_qty > Decimal("0") and manual_sell_quote > Decimal("0"):
        avg_manual_sell_price = manual_sell_quote / manual_sell_qty

    if remaining_qty <= Decimal("0"):
        if bot_sell_qty > Decimal("0") and manual_sell_qty > Decimal("0"):
            return _fail(
                "MIXED_EXIT_RECONCILIATION_REQUIRED",
                "MIXED_BOT_AND_MANUAL_SELL_WITHOUT_FULL_PROOF",
            )
        if manual_sell_qty > Decimal("0"):
            if avg_manual_sell_price is None or avg_manual_sell_price <= Decimal("0") or last_manual_sell_time_ms <= 0:
                return _fail("UNVERIFIED_SELL_HISTORY", "MANUAL_SELL_EXIT_ACCOUNTING_INCOMPLETE")
            status = "MANUAL_CLOSED"
        else:
            status = "RECONCILED_ZERO"
    else:
        status = "OK"

    return {
        "status": status,
        "verified": True,
        "transient": False,
        "symbol": norm_sym,
        "entry_order_id": entry_oid,
        "entry_time_ms": entry_time_ms,
        "verified_net_buy_qty": verified_net_buy_qty,
        "bot_sell_qty": bot_sell_qty,
        "manual_sell_qty": manual_sell_qty,
        "verified_post_entry_sell_qty": post_entry_sell_qty,
        "remaining_attributable_qty": remaining_qty,
        "unrounded_remaining_qty": unrounded_remaining,
        "is_residual_dust": is_residual_dust,
        "bot_sell_order_ids": bot_sell_oids,
        "manual_sell_order_ids": manual_sell_oids,
        "manual_sell_trade_ids": manual_sell_trade_ids,
        "avg_manual_sell_price": avg_manual_sell_price,
        "last_manual_sell_time_ms": last_manual_sell_time_ms,
        "reason": "OK",
    }


def calculate_unallocated_base_balance(
    free_balance: Decimal | float | str,
    locked_balance: Decimal | float | str,
    target_qty: Decimal | float | str,
    other_unprotected_qty: Decimal | float | str = Decimal("0"),
) -> dict:
    """
    Reconcile sellable base-asset balance in Decimal.
    Existing OCO orders sit inside `locked_balance`, whereas filled unprotected trades
    sharing the same base asset share `free_balance` and must be reserved before sizing.
    """
    free_dec = _parse_nonneg_decimal(free_balance) or Decimal("0")
    locked_dec = _parse_nonneg_decimal(locked_balance) or Decimal("0")
    target_dec = _parse_nonneg_decimal(target_qty) or Decimal("0")
    reserved_dec = _parse_nonneg_decimal(other_unprotected_qty) or Decimal("0")

    allocatable_free = max(Decimal("0"), free_dec - reserved_dec)
    sellable_qty = min(target_dec, allocatable_free)
    return {
        "free_balance": free_dec,
        "locked_balance": locked_dec,
        "other_unprotected_qty": reserved_dec,
        "allocatable_free": allocatable_free,
        "sellable_qty": sellable_qty,
    }


def get_default_sl_buffer_pct(entry_price: Decimal | float | str) -> Decimal:
    """
    Compute stop-limit slippage buffer percentage based on entry price tier.
      < Rp 1,000      → 0.35%  (micro/penny coins: wide spreads, fast drops)
      Rp 1,000-10,000 → 0.25%  (mid-low tier)
      > Rp 10,000     → 0.15%  (major coins: deep books, tight spreads)
    """
    ep = Decimal(str(entry_price))
    if ep < Decimal("1000"):
        return Decimal("0.0035")
    elif ep <= Decimal("10000"):
        return Decimal("0.0025")
    else:
        return Decimal("0.0015")


def validate_protective_oco_eligibility(
    entry_qty: Decimal | float | str,
    entry_price: Decimal | float | str,
    tp_price: Decimal | float | str,
    sl_price: Decimal | float | str,
    sym_info: Any,
    fee_rate: Decimal | float | str = Decimal("0.0015"),
    fee_deducted_from_base: bool = True,
    sl_buffer_pct: Decimal | float | str | None = None,
) -> tuple[bool, str, dict]:
    """
    Generic pre-flight protective OCO eligibility calculation.

    Evaluates whether an entry BUY order will leave sufficient quantity
    and notional to place a protective OCO sell order after:
      1. Trading fee deduction
      2. Step-size precision rounding (floor)
      3. Minimum quantity constraint
      4. Minimum notional constraint on TP leg
      5. Minimum notional constraint on SL stop-limit leg
      6. Tick-size price rounding on TP and SL legs
      7. Price hierarchy validation: TP > Entry > SL Stop > SL Limit

    Returns:
        (is_eligible: bool, reason: str, details: dict)
    """
    d_entry_qty = Decimal(str(entry_qty))
    d_entry_price = Decimal(str(entry_price))
    d_tp_price = Decimal(str(tp_price))
    d_sl_price = Decimal(str(sl_price))
    d_fee_rate = Decimal(str(fee_rate))

    # Extract symbol filter constraints
    tick_size = getattr(sym_info, "tick_size", None)
    if tick_size is None and isinstance(sym_info, dict):
        tick_size = sym_info.get("tick_size")
    d_tick = Decimal(str(tick_size or "0"))

    step_size = getattr(sym_info, "step_size", None)
    if step_size is None and isinstance(sym_info, dict):
        step_size = sym_info.get("step_size")
    d_step = Decimal(str(step_size or "0"))

    min_qty = getattr(sym_info, "min_qty", None)
    if min_qty is None and isinstance(sym_info, dict):
        min_qty = sym_info.get("min_qty")
    d_min_qty = Decimal(str(min_qty or "0"))

    min_notional = getattr(sym_info, "min_notional", None)
    if min_notional is None and isinstance(sym_info, dict):
        min_notional = sym_info.get("min_notional")
    d_min_notional = Decimal(str(min_notional or "0"))
    if d_min_notional <= Decimal("0"):
        d_min_notional = Decimal("20000.0")

    # Protective order prices
    if sl_buffer_pct is None:
        d_buf_pct = get_default_sl_buffer_pct(d_entry_price)
    else:
        d_buf_pct = Decimal(str(sl_buffer_pct))

    d_tp_rounded = decimal_round_tick(d_tp_price, d_tick)
    d_sl_stop = decimal_round_tick(d_sl_price, d_tick)
    d_sl_limit_raw = d_sl_price * (Decimal("1") - d_buf_pct)
    d_sl_limit = decimal_round_tick(d_sl_limit_raw, d_tick)

    # Guard: SL limit must be strictly below SL stop
    if d_sl_limit >= d_sl_stop and d_tick > Decimal("0"):
        d_sl_limit = decimal_round_tick(d_sl_stop - d_tick, d_tick)

    # 1. Expected filled quantity
    expected_fill_qty = d_entry_qty

    # 2. Expected post-fee quantity
    if fee_deducted_from_base:
        expected_post_fee_qty = expected_fill_qty * (Decimal("1") - d_fee_rate)
    else:
        expected_post_fee_qty = expected_fill_qty

    # 3. Usable OCO quantity after step-size rounding (floor down)
    usable_oco_qty = decimal_round_step(expected_post_fee_qty, d_step)

    # Notionals
    tp_notional = usable_oco_qty * d_tp_rounded
    sl_limit_notional = usable_oco_qty * d_sl_limit

    details = {
        "expected_fill_qty": expected_fill_qty,
        "expected_post_fee_qty": expected_post_fee_qty,
        "usable_oco_qty": usable_oco_qty,
        "tp_price_rounded": d_tp_rounded,
        "sl_stop_price": d_sl_stop,
        "sl_limit_price": d_sl_limit,
        "tp_notional": tp_notional,
        "sl_limit_notional": sl_limit_notional,
        "min_notional": d_min_notional,
        "min_qty": d_min_qty,
        "step_size": d_step,
        "tick_size": d_tick,
        "fee_rate": d_fee_rate,
        "fee_deducted_from_base": fee_deducted_from_base,
    }

    # Price hierarchy check: TP > entry > SL stop > SL limit
    if not (d_tp_rounded > d_entry_price > d_sl_stop > d_sl_limit):
        return (
            False,
            f"OCO_PRICE_HIERARCHY_INVALID: tp={d_tp_rounded} entry={d_entry_price} "
            f"sl_stop={d_sl_stop} sl_limit={d_sl_limit}",
            details,
        )

    # Usable quantity checks
    if usable_oco_qty <= Decimal("0"):
        return (
            False,
            f"OCO_INELIGIBLE_AFTER_FEE: usable quantity {usable_oco_qty} rounded to 0 "
            f"(post_fee={expected_post_fee_qty}, step={d_step})",
            details,
        )

    if usable_oco_qty < d_min_qty:
        return (
            False,
            f"OCO_INELIGIBLE_AFTER_FEE: usable quantity {usable_oco_qty} < min_qty {d_min_qty}",
            details,
        )

    # Leg notional checks
    if tp_notional < d_min_notional:
        return (
            False,
            f"OCO_INELIGIBLE_AFTER_FEE: TP notional Rp {tp_notional:,.2f} < min_notional Rp {d_min_notional:,.2f}",
            details,
        )

    if sl_limit_notional < d_min_notional:
        return (
            False,
            f"OCO_INELIGIBLE_AFTER_FEE: SL limit notional Rp {sl_limit_notional:,.2f} < min_notional Rp {d_min_notional:,.2f}",
            details,
        )

    return True, "OK", details


def _parse_stop_price(val: Any) -> float | None:
    """
    Parse stopPrice defensively.
    Returns:
        float >= 0 if valid and finite.
        None if missing, empty, malformed, non-finite (NaN/Inf), or negative.
    """
    if val is None:
        return None
    if isinstance(val, (int, float)):
        if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
            return None
        f = float(val)
        return f if f >= 0.0 else None

    if isinstance(val, str):
        s = val.strip()
        if not s or s.lower() in (
            "null",
            "none",
            "n/a",
            "nan",
            "inf",
            "+inf",
            "-inf",
            "infinity",
            "-infinity",
        ):
            return None
        try:
            f = float(s)
        except (ValueError, TypeError):
            return None
        if not math.isfinite(f) or f < 0.0:
            return None
        return f

    return None


def _classify_order_leg(order: dict) -> str | None:
    """
    Determine whether an exchange order record is a verified 'TP' or 'SL'.
    Returns 'TP', 'SL', or None if ambiguous, malformed, or contradictory.
    """
    if not isinstance(order, dict):
        return None

    stop_p = _parse_stop_price(order.get("stopPrice"))
    if stop_p is None:
        return None

    raw_type = order.get("type")
    if raw_type is None:
        return None
    otype = str(raw_type).strip().upper()

    is_tp_type = otype in ("1", "7", "LIMIT", "LIMIT_MAKER")
    is_sl_type = otype in ("3", "4", "STOP_LOSS", "STOP_LOSS_LIMIT")

    # Take-Profit: zero stopPrice AND explicit LIMIT type AND NOT a STOP_LOSS type
    if stop_p == 0.0 and is_tp_type and not is_sl_type:
        return "TP"

    # Stop-Loss: positive finite stopPrice AND explicit STOP_LOSS type AND NOT a LIMIT type
    if stop_p > 0.0 and is_sl_type and not is_tp_type:
        return "SL"

    # Contradictory (e.g. stopPrice > 0 with LIMIT, or stopPrice == 0 with STOP_LOSS),
    # or unsupported/unknown type
    return None


# ---------------------------------------------------------------------------
# Main executor class
# ---------------------------------------------------------------------------


class TokocryptoOrderExecutor:
    """
    Phase 2 order executor for Tokocrypto real-money spot trading.

    Parameters
    ----------
    client      : TokocryptoClient instance (authenticated)
    supervised  : If True (default), every order requires an explicit 'y'
                  confirmation via stdin before the POST is sent.
    dry_run     : If True, skip all _signed_post calls and print [DRY RUN]
                  lines instead.  Safe to use in all test/staging contexts.
    """

    MIN_NOTIONAL_IDR: float = 20_000.0  # Tokocrypto IDR exchange filter floor
    MAX_SLOTS: int = int(os.environ.get("TOKO_MAX_POSITIONS", "5"))

    DEFAULT_FEE_RATE: Decimal = Decimal(
        os.environ.get("TOKO_DEFAULT_FEE_RATE", "0.0015")
    )  # 0.15% standard taker fee

    def __init__(
        self,
        client: TokocryptoClient,
        supervised: bool = True,
        trading_phase: str = "PHASE_3",
        dry_run: bool = False,
        max_slots: int | None = None,
        check_balance: bool = False,
    ) -> None:
        self.client = client
        self.supervised = supervised
        self._trading_phase = (
            trading_phase  # written to DB at upsert — never rely on column default
        )
        self.dry_run = dry_run
        self.check_balance = check_balance
        self._cached_fee_rate: Decimal | None = None
        if max_slots is not None:
            self.MAX_SLOTS = max_slots

    def get_fee_config(self, symbol: str) -> tuple[Decimal, bool]:
        """
        Return (fee_rate, fee_deducted_from_base) for the given symbol.

        Tokocrypto Spot IDR pairs:
        - Trading fee on BUY is deducted from the received base asset (fee_deducted_from_base=True).
        - Fee rate is dynamically resolved from account takerCommission if client is authenticated,
          otherwise falls back to TOKO_DEFAULT_FEE_RATE env / DEFAULT_FEE_RATE (0.0015 / 0.15%).
        """
        fee_rate = self.DEFAULT_FEE_RATE
        if hasattr(self.client, "authenticated") and self.client.authenticated:
            if self._cached_fee_rate is None:
                try:
                    acc = self.client.get_account()
                    comm = acc.get("takerCommission")
                    if comm is not None:
                        val = Decimal(str(comm))
                        # Normalize basis points (e.g. 15.0 bps) vs decimal fraction (0.0015)
                        if val > Decimal("0.01"):
                            val = val / Decimal("10000")
                        if val > Decimal("0"):
                            self._cached_fee_rate = val
                except Exception:
                    self._cached_fee_rate = self.DEFAULT_FEE_RATE
            if self._cached_fee_rate:
                fee_rate = self._cached_fee_rate

        fee_deducted_from_base = True
        return fee_rate, fee_deducted_from_base

    def _normalize_symbol_str(self, symbol: str) -> str:
        raw_str = str(symbol or "").strip().upper()
        if hasattr(self.client, "normalize_symbol"):
            cand_norm = self.client.normalize_symbol(raw_str)
            if isinstance(cand_norm, str) and cand_norm.strip():
                return cand_norm.strip().upper()
        return raw_str

    def has_active_position(self, symbol: str) -> bool:
        """
        Check if an active lifecycle or working order already exists for this symbol.
        Combines live exchange open orders and database state to enforce one-symbol-one-position.

        Fail-closed: Returns True (blocking entry) if exchange state is ambiguous or unqueryable.
        """
        norm_sym = self._normalize_symbol_str(symbol)
        if entry_submission_unknown(norm_sym):
            print(
                f"  [GUARD] Previous entry submission for {symbol} is unresolved — failing closed."
            )
            return True

        # 1. Query live open orders from exchange (source of truth for working orders)
        try:
            open_orders = self.client.get_open_orders(norm_sym)
            if open_orders:
                # Any active order (BUY entry or SELL OCO/TP/SL leg) means symbol is active
                active_working = [
                    o
                    for o in open_orders
                    if str(o.get("status"))
                    in ("0", "1", "4", "NEW", "PARTIALLY_FILLED", "PENDING_CANCEL")
                ]
                if active_working:
                    print(
                        f"  [GUARD] Live open orders exist on exchange for {symbol} ({len(active_working)} order(s))."
                    )
                    return True
        except Exception as exc:
            # Fail closed: cannot verify exchange state -> do NOT risk duplicate entry!
            print(
                f"  [WARN] Failed to query exchange open orders for {symbol}: {exc} — failing closed."
            )
            return True

        # 2. Query Supabase database state
        try:
            from services.supabase_client import fetch_all_tokocrypto_strict

            trades = fetch_all_tokocrypto_strict() or []
        except Exception as exc:
            # Fail closed: cannot verify database state -> do NOT risk duplicate entry!
            print(
                f"  [WARN] Failed to query Supabase trades for {symbol}: {exc} — failing closed."
            )
            return True

        # Find any matching open lifecycles in database
        open_trades = [
            t
            for t in trades
            if self._normalize_symbol_str(str(t.get("symbol") or "")) == norm_sym
            and t.get("exit_status") == "OPEN"
        ]
        if not open_trades:
            return False

        # 3. Evaluate matching open DB lifecycles against exchange reality
        for t in open_trades:
            entry_st = str(t.get("entry_status", "")).upper()
            if entry_st == "FILLED":
                # Real position holding asset in wallet
                return True

            if entry_st in ("NEW", "PARTIALLY_FILLED", ""):
                # DB indicates pending/partial entry, while exchange reported 0 open orders in step 1.
                entry_oid = str(t.get("entry_order_id") or "").strip()
                if not entry_oid or entry_oid.upper().startswith(
                    ("SUBMITTING_", "PLACEHOLDER", "DRY_")
                ):
                    # Malformed or unconfirmed placeholder record: fail closed
                    return True
                stored_exec_qty = _parse_nonneg_decimal(t.get("entry_executed_qty"))
                stored_exec_quote = _parse_nonneg_decimal(t.get("entry_executed_quote_idr"))
                if (
                    entry_st == "PARTIALLY_FILLED"
                    or (stored_exec_qty is not None and stored_exec_qty > Decimal("0"))
                    or (stored_exec_quote is not None and stored_exec_quote > Decimal("0"))
                    or t.get("entry_fill_price") is not None
                    or t.get("entry_fill_time") is not None
                ):
                    # Partial fill or recorded execution evidence requires monitor reconciliation/exit!
                    return True
                try:
                    detail = self.client.get_order_detail(norm_sym, entry_oid)
                    if not isinstance(detail, dict):
                        return True
                    d_status = _parse_int_status(detail.get("status"))
                    has_exec_qty = (
                        "executedQty" in detail and detail.get("executedQty") is not None
                    )
                    exec_qty_dec = (
                        _parse_nonneg_decimal(detail.get("executedQty"))
                        if has_exec_qty
                        else None
                    )
                    if d_status is None or exec_qty_dec is None:
                        # Incomplete or malformed order detail: fail closed!
                        return True

                    if d_status == 2 or exec_qty_dec > Decimal("0"):
                        # Actually filled or partially filled on exchange -> active!
                        return True
                    if d_status in (3, 5, 6) and exec_qty_dec == Decimal("0"):
                        quote_contradiction = False
                        for qk in ("executedQuoteQty", "cummulativeQuoteQty", "cumQuote"):
                            if detail.get(qk) is not None:
                                qd = _parse_nonneg_decimal(detail.get(qk))
                                if qd is None or qd > Decimal("0"):
                                    quote_contradiction = True
                                    break
                        if quote_contradiction:
                            return True
                        # Confirmed CANCELED/REJECTED/EXPIRED with verified 0 fill on exchange!
                        # Do NOT treat this stale DB record as proof that an exchange order is active.
                        continue
                    # Any other active or unknown status -> treat as active
                    return True
                except Exception as exc:
                    # Including -2013 (Order does not exist): fail closed so monitor reconciles
                    # rather than risking duplicate entry on lag or archived filled orders!
                    print(
                        f"  [WARN] Could not verify pending entry {entry_oid} on exchange ({exc}) — failing closed."
                    )
                    return True

            if entry_st not in ("CANCELED", "REJECTED", "EXPIRED"):
                # Unknown, submission-pending, and reconciliation states occupy
                # the symbol until exchange state is explicitly resolved.
                return True

        return False

    # ------------------------------------------------------------------
    # validate_and_size
    # ------------------------------------------------------------------

    def validate_and_size(
        self,
        cand: dict,
        available_idr: float = 0.0,
        slot_size_override: float | None = None,
    ) -> bool:
        """
        Validate sizing constraints and populate cand['sizing'] + cand['constraints'].

        Returns False (without raising) if:
          - symbol info cannot be fetched
          - qty rounds to 0 after step rounding
          - qty < sym.min_qty
          - notional (qty × price) < min_notional
          - pre-flight protective OCO eligibility fails

        On success, mutates cand in-place:
            cand["sizing"]["qty"]           — rounded quantity
            cand["sizing"]["slot_size_idr"] — IDR allocated to this slot
            cand["constraints"]             — sym.constraints dict
        """
        try:
            sym = self.client.get_symbol(cand["symbol"])
        except TokocryptoError as e:
            print(f"  ✗ validate_and_size: get_symbol failed: {e}")
            return False

        if slot_size_override is not None and slot_size_override > 0:
            slot_size_idr = float(slot_size_override)
        else:
            slot_size_idr = available_idr / self.MAX_SLOTS

        entry_price = float(cand["entry_price"])

        if entry_price <= 0:
            print("  ✗ validate_and_size: entry_price must be > 0")
            return False

        qty = self.client.round_step(slot_size_idr / entry_price, sym.step_size)

        if qty <= 0:
            print(
                f"  ✗ validate_and_size: qty rounded to 0 (slot={slot_size_idr:.0f} IDR, price={entry_price})"
            )
            return False

        if qty < sym.min_qty:
            print(f"  ✗ validate_and_size: qty={qty} < min_qty={sym.min_qty}")
            return False

        min_notional = (
            sym.min_notional if sym.min_notional > 0 else self.MIN_NOTIONAL_IDR
        )

        # If rounding down causes notional to fall below min_notional,
        # round UP by one step if within slot budget + step tolerance (matching scanner)
        if qty > 0 and entry_price * qty < min_notional:
            stepped_qty = self.client.round_step(qty + sym.step_size, sym.step_size)
            if entry_price * stepped_qty >= min_notional:
                if entry_price * stepped_qty <= slot_size_idr + (entry_price * sym.step_size):
                    qty = stepped_qty

        notional = qty * entry_price
        if notional < min_notional:
            print(
                f"  ✗ validate_and_size: notional={notional:.0f} < min_notional={min_notional:.0f}"
            )
            return False

        # --- PRE-FLIGHT OCO ELIGIBILITY CHECK ---
        # Invariant: ENTRY_ALLOWED = OCO_CAN_BE_PLACED_AFTER_ENTRY
        tp_cand = cand.get("tp_price") or cand.get("tp1")
        sl_cand = cand.get("sl_price") or cand.get("sl")

        if tp_cand is not None and sl_cand is not None:
            buf_pct = None
            if hasattr(self, "_sl_buffer_pct_fn") and callable(self._sl_buffer_pct_fn):
                try:
                    buf_pct = self._sl_buffer_pct_fn(entry_price)
                except Exception:
                    buf_pct = None

            fee_rate, fee_from_base = self.get_fee_config(cand["symbol"])

            is_eligible, reason, details = validate_protective_oco_eligibility(
                entry_qty=qty,
                entry_price=entry_price,
                tp_price=float(tp_cand),
                sl_price=float(sl_cand),
                sym_info=sym,
                fee_rate=fee_rate,
                fee_deducted_from_base=fee_from_base,
                sl_buffer_pct=buf_pct,
            )

            if not is_eligible:
                sym_str = cand.get("symbol", "?")
                print(f"  ✗ validate_and_size: {reason} (symbol={sym_str})")
                _send_toko_telegram(
                    f"⛔ [TOKO] Pre-flight OCO Ineligible: {sym_str}\n"
                    f"Reason: {reason}\n"
                    f"BUY aborted before submission."
                )
                return False

        # Success — mutate cand
        cand.setdefault("sizing", {})
        cand["sizing"]["qty"] = qty
        cand["sizing"]["slot_size_idr"] = slot_size_idr
        cand["constraints"] = sym.constraints
        return True

    # ------------------------------------------------------------------
    # build_entry_payload
    # ------------------------------------------------------------------

    def build_entry_payload(self, cand: dict) -> dict:
        """
        Build the POST /open/v1/orders payload for a LIMIT BUY entry.

        Returns numeric types (not strings) — _signed_post handles urlencode.
        """
        tick = cand["constraints"]["tick_size"]
        step = cand["constraints"]["step_size"]

        return {
            "symbol": cand["symbol"],
            "side": 0,  # 0 = BUY
            "type": 1,  # 1 = LIMIT
            "timeInForce": 1,  # 1 = GTC
            "quantity": self.client.round_step(cand["sizing"]["qty"], step),
            "price": self.client.round_tick(cand["entry_price"], tick),
            "timestamp": int(time.time() * 1000),
        }

    # ------------------------------------------------------------------
    # execute_entry
    # ------------------------------------------------------------------

    def execute_entry(self, cand: dict, slot_size_idr: float) -> dict | None:
        sym = self._normalize_symbol_str(cand["symbol"])
        with base_asset_lock(sym), lifecycle_lock(sym):
            return self._execute_entry_locked(cand, slot_size_idr)

    def _execute_entry_locked(self, cand: dict, slot_size_idr: float) -> dict | None:
        """
        Full entry flow: validate → confirm → post → persist → notify.

        Returns the raw exchange response dict on success, None on abort/failure.

        slot_size_idr is used to compute available_idr = slot_size_idr * MAX_SLOTS.
        """
        # 0. Active position guard (one active lifecycle per symbol)
        sym = self._normalize_symbol_str(cand["symbol"])
        cand = {**cand, "symbol": sym}
        if self.has_active_position(sym):
            print(
                f"  ✗ execute_entry: active position already exists for {sym} (duplicate entry rejected)"
            )
            return None

        # 1. Validate and size (use slot_size_idr directly without redundant MAX_SLOTS round-trip)
        if not self.validate_and_size(cand, slot_size_override=slot_size_idr):
            return None

        # 2. Build payload
        payload = self.build_entry_payload(cand)
        sym = self._normalize_symbol_str(cand["symbol"])
        qty = payload["quantity"]
        price = payload["price"]

        # Pre-flight Live IDR Balance & Atomic Reservation Claim
        fee_rate, _ = self.get_fee_config(sym)
        required_idr = float(qty) * float(price) * (1.0 + float(fee_rate))
        prior_sym_reservation: float | None = None
        prior_sym_was_db_synced = False
        claimed_pre_post = False
        if self.check_balance and not self.dry_run:
            try:
                sync_budget_reservations_from_db()
                with _LIFECYCLE_LOCKS_GUARD:
                    already_reserved_same_sym = sym in _ACTIVE_BUDGET_RESERVATIONS
                if already_reserved_same_sym:
                    print(
                        f"  ✗ execute_entry: active/pending budget reservation already exists for {sym} — aborting."
                    )
                    return None
                bal = self.client.get_balance("IDR")
                parsed_live_free: float | None = None
                if bal is not None:
                    raw_free = getattr(bal, "free", None)
                    if isinstance(raw_free, (int, float, str)):
                        parsed_live_free = float(raw_free)
                with _LIFECYCLE_LOCKS_GUARD:
                    if sym in _ACTIVE_BUDGET_RESERVATIONS:
                        print(
                            f"  ✗ execute_entry: active/pending budget reservation already exists for {sym} — aborting."
                        )
                        return None
                    if parsed_live_free is not None:
                        reserved_other = sum(
                            v for k, v in _ACTIVE_BUDGET_RESERVATIONS.items() if k != sym
                        )
                        effective_free = parsed_live_free - reserved_other
                        if effective_free < required_idr:
                            print(
                                f"  ✗ execute_entry: Insufficient live IDR balance "
                                f"(effective free Rp {effective_free:,.2f} < required Rp {required_idr:,.2f}) — aborting."
                            )
                            return None
                    _ACTIVE_BUDGET_RESERVATIONS[sym] = required_idr
                    _DB_SYNCED_BUDGET_RESERVATIONS.discard(sym)
                    _DB_SYNCED_RESERVATION_SEQ.pop(sym, None)
                    claimed_pre_post = True
            except Exception as exc:
                print(
                    f"  [GUARD] Failed to verify live IDR balance ({exc}) — failing closed."
                )
                return None

        if not claimed_pre_post:
            with _LIFECYCLE_LOCKS_GUARD:
                prior_sym_reservation = _ACTIVE_BUDGET_RESERVATIONS.get(sym)
                prior_sym_was_db_synced = sym in _DB_SYNCED_BUDGET_RESERVATIONS
            claim_budget_reservation(sym, required_idr)
        keep_reservation = False
        try:
            # 3. Supervised gate
            if self.supervised:
                if not _confirm(f"Place ENTRY BUY {sym}  qty={qty}  @ {price:,.0f} IDR?"):
                    print("  ✗ Entry aborted by operator.")
                    return None

            # 4. Dry-run bypass
            if self.dry_run:
                fake_order_id = f"DRY_{int(time.time())}"
                print(f"[DRY RUN] execute_entry: BUY {sym} qty={qty} @ {price}")
                return {
                    "data": {"orderId": fake_order_id, "status": 0},
                    "_dry_run": True,
                }

            # Persist an intent before the non-idempotent POST. A restart must not
            # treat an uncertain submission as permission to place another entry.
            reservation_id = f"SUBMITTING_{uuid.uuid4().hex}"
            now_iso = datetime.now(timezone.utc).isoformat()
            upsert_tokocrypto(
                {
                    "symbol": sym,
                    "entry_order_id": reservation_id,
                    "entry_price": float(cand["entry_price"]),
                    "tp_price": float(cand.get("tp_price") or cand.get("tp1") or 0),
                    "sl_price": float(cand.get("sl_price") or cand.get("sl") or 0),
                    "entry_qty": float(qty),
                    "entry_status": "ENTRY_SUBMISSION_PENDING",
                    "exit_status": "OPEN",
                    "oco_state": "ENTRY_SUBMISSION_PENDING",
                    "quantity_contract_version": None,
                    "entry_notional_idr": float(qty) * float(cand["entry_price"]),
                    "supervised": self.supervised,
                    "trading_phase": self._trading_phase,
                    "planned_rr": cand.get("rr"),
                    "risk_pct": cand.get("risk_pct"),
                    "slot_size_idr": slot_size_idr,
                    "created_at": now_iso,
                    "updated_at": now_iso,
                }
            )

            # 4b. Post-intent cross-process collision fence (before non-idempotent exchange POST):
            # If another worker concurrently persisted an open row for this symbol in PostgreSQL,
            # abort pre-POST and cancel our unsubmitted placeholder so <= 1 worker can ever submit.
            if not hasattr(self.has_active_position, "_mock_name"):
                try:
                    from services.supabase_client import fetch_all_tokocrypto_strict

                    post_intent_rows = fetch_all_tokocrypto_strict() or []
                except Exception as fence_exc:
                    print(
                        f"  [GUARD] Post-intent collision check failed for {sym} ({fence_exc}) — aborting pre-POST."
                    )
                    try:
                        update_tokocrypto_by_order_id(
                            reservation_id,
                            {
                                "entry_status": "CANCELED",
                                "exit_status": "CANCELED",
                                "oco_state": "",
                                "exit_reason": "PRE_POST_DB_FENCE_UNAVAILABLE",
                                "updated_at": datetime.now(timezone.utc).isoformat(),
                            },
                        )
                    except Exception:
                        keep_reservation = True
                    return None

                concurrent_open = [
                    r
                    for r in post_intent_rows
                    if self._normalize_symbol_str(str(r.get("symbol") or "")) == sym
                    and str(r.get("entry_order_id") or "") != reservation_id
                    and r.get("exit_status") == "OPEN"
                    and str(r.get("entry_status") or "").upper()
                    not in ("CANCELED", "REJECTED", "EXPIRED")
                ]
                if concurrent_open:
                    print(
                        f"  ✗ execute_entry: concurrent open entry detected for {sym} after intent write "
                        f"({len(concurrent_open)} row(s)); aborting pre-POST."
                    )
                    try:
                        update_tokocrypto_by_order_id(
                            reservation_id,
                            {
                                "entry_status": "CANCELED",
                                "exit_status": "CANCELED",
                                "oco_state": "",
                                "exit_reason": "CONCURRENT_ENTRY_RACE_ABORTED_PRE_POST",
                                "updated_at": datetime.now(timezone.utc).isoformat(),
                            },
                        )
                        # Our own local pre-POST claim is void (aborting before POST): drop it first
                        # so the peer's DB-observed pending reservation is re-hydrated as DB-synced
                        # (V6: claim_budget_reservation never converts an active local claim).
                        release_budget_reservation(sym)
                        sync_budget_reservations_from_db(concurrent_open)
                        with _LIFECYCLE_LOCKS_GUARD:
                            if sym in _DB_SYNCED_BUDGET_RESERVATIONS:
                                keep_reservation = True
                    except Exception:
                        keep_reservation = True
                    return None

            # 5. Exchange call
            try:
                resp = self.client._signed_post("/open/v1/orders", payload)
            except Exception as exc:
                mark_entry_submission_unknown(sym)
                keep_reservation = True  # Outcome ambiguous: retain budget reservation!
                try:
                    update_tokocrypto_by_order_id(
                        reservation_id,
                        {
                            "entry_status": "RECONCILIATION_REQUIRED",
                            "oco_state": "ENTRY_SUBMISSION_UNKNOWN",
                            "updated_at": datetime.now(timezone.utc).isoformat(),
                        },
                    )
                except Exception:
                    logger.exception(
                        "Could not persist unknown entry submission for %s", sym
                    )
                raise TokocryptoSubmissionUnknownError(
                    f"execute_entry: POST outcome unknown for {sym}; automatic retry blocked"
                ) from exc

            # 6. Verify exchange response
            order_data = resp.get("data") if isinstance(resp, dict) else None
            if not isinstance(order_data, dict):
                order_data = resp if isinstance(resp, dict) else None
            raw_oid = order_data.get("orderId") if isinstance(order_data, dict) else None
            entry_oid = (
                str(raw_oid).strip()
                if raw_oid is not None and not isinstance(raw_oid, bool)
                else ""
            )
            entry_oid_upper = entry_oid.upper()
            invalid_confirmed_oid = (
                not entry_oid
                or entry_oid_upper in ("NONE", "NULL", "0")
                or entry_oid_upper.startswith(("SUBMITTING_", "PLACEHOLDER", "DRY_"))
                or entry_oid in _EXCLUDED_ENTRY_ORDER_IDS
            )
            now_iso = datetime.now(timezone.utc).isoformat()

            if invalid_confirmed_oid:
                mark_entry_submission_unknown(sym)
                keep_reservation = True  # Ambiguous/invalid orderId: retain reservation!
                try:
                    update_tokocrypto_by_order_id(
                        reservation_id,
                        {
                            "entry_status": "RECONCILIATION_REQUIRED",
                            "oco_state": "ENTRY_SUBMISSION_UNKNOWN",
                            "updated_at": now_iso,
                        },
                    )
                except Exception:
                    logger.exception(
                        "Could not persist missing/invalid orderId for %s", sym
                    )
                raise TokocryptoSubmissionUnknownError(
                    f"execute_entry: exchange response omitted or returned invalid orderId for {sym}; automatic retry blocked"
                )

            try:
                update_tokocrypto_by_order_id(
                    reservation_id,
                    {
                        "entry_order_id": entry_oid,
                        "entry_status": "NEW",
                        "exit_status": "OPEN",
                        "oco_state": "",
                        "quantity_contract_version": 1,
                        "entry_executed_qty": "0",
                        "entry_executed_quote_idr": "0",
                        "raw_entry_order": order_data if isinstance(order_data, dict) else None,
                        "updated_at": now_iso,
                    },
                )
            except Exception as bind_exc:
                mark_entry_submission_unknown(sym)
                keep_reservation = True  # Exchange order exists, DB enrollment failed: retain reservation!
                logger.error(
                    "Failed to enroll contract-v1 entry %s (%s -> %s): %s",
                    sym,
                    reservation_id,
                    entry_oid,
                    bind_exc,
                )
                _send_toko_telegram(
                    f"⚠️ ENTRY_BIND_UNKNOWN: {sym}  orderId={entry_oid}  "
                    f"Exchange order placed, but DB contract-v1 enrollment failed ({bind_exc}). "
                    f"Automatic retry blocked; manual reconciliation required."
                )
                raise TokocryptoSubmissionUnknownError(
                    f"execute_entry: DB contract-v1 enrollment failed after POST for {sym} "
                    f"(orderId={entry_oid}); automatic retry blocked"
                ) from bind_exc
        finally:
            if not keep_reservation:
                if prior_sym_reservation is not None:
                    claim_budget_reservation(
                        sym,
                        prior_sym_reservation,
                        from_db_sync=prior_sym_was_db_synced,
                    )
                else:
                    release_budget_reservation(sym)

        mark_entry_submission_active(sym)

        # 7. Telegram
        _send_toko_telegram(
            f"📋 Entry placed: {sym}  qty={qty}  @ {price:,.0f} IDR  "
            f"orderId={entry_oid}"
        )

        return resp

    # ------------------------------------------------------------------
    # place_oco
    # ------------------------------------------------------------------

    def _validate_sell_prerequisites(
        self, trade: dict, sym: str, caller: str
    ) -> Decimal | None:
        """
        Shared fail-closed prerequisite check for any SELL/OCO submission path:
        excludes protected Trade #35, requires verified_net_qty > 0, explicit
        reconciliation proof, and unambiguous base-asset ownership.
        """
        if _is_excluded_trade(trade):
            print(
                f"  ✗ {caller}: trade {trade.get('entry_order_id')} ({sym}) is explicitly excluded from automation"
            )
            return None

        raw_verified_qty = trade.get("verified_net_qty")
        if raw_verified_qty is None:
            print(
                f"  ✗ {caller}: missing verified_net_qty for {sym}; "
                "refusing gross entry_qty fallback"
            )
            return None

        qty_dec = _parse_nonneg_decimal(raw_verified_qty)
        if qty_dec is None or qty_dec <= Decimal("0"):
            print(
                f"  ✗ {caller}: invalid or non-positive verified_net_qty={raw_verified_qty!r} for {sym}"
            )
            return None

        recon_status_raw = (
            trade.get("reconciliation_status")
            or trade.get("commission_status")
            or trade.get("net_qty_status")
        )
        recon_status = str(recon_status_raw or "").strip().upper()
        if recon_status not in ("PROVEN_BASE", "PROVEN_NON_BASE") or (
            trade.get("reconciliation_verified") is False
        ):
            print(
                f"  ✗ {caller}: reconciliation_status={recon_status or 'MISSING'} not verified "
                f"for {sym}; blocking submission"
            )
            return None

        other_open_count = int(trade.get("other_unprotected_same_base_count") or 0)
        other_reserved_dec = (
            _parse_nonneg_decimal(trade.get("other_open_base_qty")) or Decimal("0")
        )
        if (
            trade.get("ownership_ambiguous") is True
            or other_open_count > 0
            or other_reserved_dec > Decimal("0")
        ):
            print(
                f"  ✗ {caller}: ambiguous base-asset ownership for {sym} "
                f"(other_unprotected={other_open_count}, other_qty={other_reserved_dec}); failing closed"
            )
            return None

        return qty_dec

    def acquire_oco_claim(
        self,
        trade: dict,
        *,
        owner: str | None = None,
        max_attempts: int = 3,
        allowed_states: tuple[str, ...] = ("OCO_NOT_ATTEMPTED", "OCO_PLACEMENT_FAILED"),
    ) -> tuple[bool, dict | None, dict[str, Any]]:
        """
        Acquire the cross-process PostgreSQL atomic OCO submission claim for `trade`.

        Returns `(claimed_ok, claimed_trade_dict, rpc_result)`.
        Never authorizes submission on ALREADY_CLAIMED, INVALID_STATE, NOT_FOUND,
        ERROR, or UNKNOWN outcomes.
        """
        if not isinstance(trade, dict) or _is_excluded_trade(trade):
            return False, None, {
                "status": "INVALID_STATE",
                "reason": "EXCLUDED_OR_INVALID_TRADE",
            }

        entry_oid = str(trade.get("entry_order_id") or "").strip()
        if not entry_oid:
            return False, None, {
                "status": "INVALID_STATE",
                "reason": "MISSING_ENTRY_ORDER_ID",
            }

        if not claim_oco_submission(entry_oid):
            return False, None, {
                "status": "ALREADY_CLAIMED",
                "reason": "LOCAL_SUBMISSION_CLAIM_ACTIVE",
                "entry_order_id": entry_oid,
            }

        claim_token = uuid.uuid4().hex
        claim_owner = owner or f"{socket.gethostname()}:{os.getpid()}:{threading.get_ident()}"
        try:
            claim_res = claim_tokocrypto_oco_submission(
                entry_oid,
                claim_token=claim_token,
                owner=claim_owner,
                max_attempts=max_attempts,
                allowed_states=allowed_states,
            )
        except Exception as exc:
            release_oco_submission(entry_oid)
            return False, None, {
                "status": "ERROR",
                "reason": str(exc),
                "entry_order_id": entry_oid,
            }

        status = str((claim_res or {}).get("status") or "UNKNOWN").strip().upper()
        returned_token = str((claim_res or {}).get("claim_token") or "").strip()
        if not isinstance(claim_res, dict) or status != "CLAIMED" or returned_token != claim_token:
            # No exchange POST was issued during claim RPC; delegating truth back to DB
            # avoids permanently locking out retries if DB never committed.
            release_oco_submission(entry_oid)
            norm_res = (
                dict(claim_res)
                if isinstance(claim_res, dict)
                else {"status": "UNKNOWN", "reason": "INVALID_RPC_RESULT"}
            )
            norm_res.setdefault("status", status)
            return False, None, norm_res

        claimed_trade = {
            **trade,
            "oco_state": "OCO_SUBMISSION_PENDING",
            "oco_claim_token": claim_token,
            "oco_claim_owner": claim_owner,
            "oco_claimed_at": claim_res.get("claimed_at")
            or datetime.now(timezone.utc).isoformat(),
        }
        return True, claimed_trade, claim_res

    def place_oco(self, trade: dict) -> dict | None:
        sym = trade["symbol"]
        with base_asset_lock(sym), lifecycle_lock(sym):
            return self._place_oco_locked(trade)

    def _place_oco_locked(self, trade: dict) -> dict | None:
        """
        Place an OCO (One-Cancels-Other) SELL order for an open position.

        Uses old Tokocrypto OCO format (price / stopPrice / stopLimitPrice).
        No aboveType/belowType — that is the Binance v3 format, not Tokocrypto.

        Returns the exchange response dict on success, None on abort/constraint fail.
        """
        sym = trade["symbol"]
        tp_dec = _parse_nonneg_decimal(trade.get("tp_price"))
        sl_dec = _parse_nonneg_decimal(trade.get("sl_price"))

        buy_qty_dec = self._validate_sell_prerequisites(trade, sym, "place_oco")
        if buy_qty_dec is None:
            return None

        claim_token = _validate_oco_claim_authorization(trade, sym)
        if not claim_token:
            return None

        if tp_dec is None or sl_dec is None:
            print(
                f"  ✗ place_oco: invalid Decimal inputs (tp={trade.get('tp_price')}, "
                f"sl={trade.get('sl_price')})"
            )
            return None

        # Fetch constraints
        try:
            sym_info = self.client.get_symbol(sym)
        except TokocryptoError as e:
            print(f"  ✗ place_oco: get_symbol failed: {e}")
            return None

        base_asset = _extract_base_asset(sym, sym_info)
        tick_dec = _parse_nonneg_decimal(sym_info.tick_size) or Decimal("0")
        step_dec = _parse_nonneg_decimal(sym_info.step_size) or Decimal("0")

        # Establish remaining attributable inventory:
        # remaining_attributable_qty = verified_net_buy_qty - verified_post_entry_sell_qty
        sell_recon = reconcile_position_sell_inventory(
            self.client,
            trade,
            sym,
            buy_qty_dec,
            step_size=step_dec,
        )
        if not sell_recon.get("verified"):
            print(
                f"  ✗ place_oco: post-entry SELL inventory unverified for {sym} "
                f"({sell_recon.get('status')}: {sell_recon.get('reason')}); blocking OCO"
            )
            return None

        qty_dec = sell_recon.get("remaining_attributable_qty")
        if qty_dec is None or qty_dec <= Decimal("0"):
            print(
                f"  ✗ place_oco: zero remaining attributable inventory for {sym} "
                f"(status={sell_recon.get('status')}, sold={sell_recon.get('verified_post_entry_sell_qty')}); "
                "refusing OCO placement"
            )
            return None

        # Reconcile available base-asset wallet balance in Decimal:
        # Wallet free balance may ONLY reduce remaining attributable qty, NEVER increase it
        # and NEVER serve as proof of inventory ownership.
        try:
            bal = self.client.get_balance(base_asset)
        except TokocryptoError as e:
            print(f"  ✗ place_oco: get_balance({base_asset}) failed: {e}")
            return None

        if bal is None:
            print(f"  ✗ place_oco: get_balance({base_asset}) returned None")
            return None

        free_dec = _parse_nonneg_decimal(getattr(bal, "free", None))
        locked_dec = _parse_nonneg_decimal(getattr(bal, "locked", None)) or Decimal("0")
        if free_dec is None or free_dec <= Decimal("0"):
            print(
                f"  ✗ place_oco: insufficient free {base_asset} balance "
                f"(free={getattr(bal, 'free', None)}, locked={locked_dec})"
            )
            return None

        if free_dec < qty_dec:
            print(
                f"  ℹ place_oco: reducing attributable qty from {qty_dec} to {free_dec} "
                f"(wallet free balance upper bound)"
            )
            qty_dec = free_dec

        # OCO constraint check — tp must be above current price, sl below
        try:
            ref = self.client.get_ticker(sym)
        except TokocryptoError as e:
            print(f"  ✗ place_oco: get_ticker failed: {e}")
            return None

        ref_dec = _parse_nonneg_decimal(ref)
        if ref_dec is None or ref_dec <= Decimal("0"):
            print(f"  ✗ place_oco: invalid ticker reference price: {ref}")
            return None

        buf_pct_dec = Decimal("0.0015")
        if hasattr(self, "_sl_buffer_pct_fn") and callable(self._sl_buffer_pct_fn):
            try:
                buf_candidate = _parse_nonneg_decimal(
                    self._sl_buffer_pct_fn(float(trade.get("entry_price") or sl_dec))
                )
                if buf_candidate is not None and buf_candidate > Decimal("0"):
                    buf_pct_dec = buf_candidate
            except Exception:
                buf_pct_dec = Decimal("0.0015")

        tp_rounded_dec = decimal_round_tick(tp_dec, tick_dec)
        sl_stop_dec = decimal_round_tick(sl_dec, tick_dec)
        sl_limit_dec = decimal_round_tick(
            sl_dec * (Decimal("1") - buf_pct_dec), tick_dec
        )

        # Guard: sl_limit must be strictly below sl_stop
        if sl_limit_dec >= sl_stop_dec:
            sl_limit_dec = decimal_round_tick(sl_stop_dec - tick_dec, tick_dec)

        if not (tp_rounded_dec > ref_dec > sl_stop_dec):
            print(
                f"  ⚠ OCO constraint violated: "
                f"tp={tp_rounded_dec}  ref={ref_dec}  sl_stop={sl_stop_dec}"
            )
            return None

        qty_rounded_dec = decimal_round_step(qty_dec, step_dec)

        # Runtime safety invariants: check usable qty, min_qty, and notionals
        sym_min_notional = _parse_nonneg_decimal(
            getattr(sym_info, "min_notional", None)
        )
        min_notional_dec = (
            sym_min_notional
            if (sym_min_notional is not None and sym_min_notional > Decimal("0"))
            else Decimal(str(self.MIN_NOTIONAL_IDR))
        )
        min_qty_dec = _parse_nonneg_decimal(getattr(sym_info, "min_qty", None)) or Decimal("0")

        tp_notional_dec = qty_rounded_dec * tp_rounded_dec
        sl_notional_dec = qty_rounded_dec * sl_limit_dec

        if qty_rounded_dec <= Decimal("0"):
            print(
                f"  ✗ place_oco: qty rounded to 0 (raw_qty={qty_dec}, step={step_dec})"
            )
            return None

        if min_qty_dec > Decimal("0") and qty_rounded_dec < min_qty_dec:
            print(f"  ✗ place_oco: qty={qty_rounded_dec} < min_qty={min_qty_dec}")
            return None

        if min_notional_dec > Decimal("0") and tp_notional_dec < min_notional_dec:
            print(
                f"  ✗ place_oco: TP notional Rp {tp_notional_dec:,.2f} < min_notional Rp {min_notional_dec:,.2f}"
            )
            return None

        if min_notional_dec > Decimal("0") and sl_notional_dec < min_notional_dec:
            print(
                f"  ✗ place_oco: SL limit notional Rp {sl_notional_dec:,.2f} < min_notional Rp {min_notional_dec:,.2f}"
            )
            return None

        tp_rounded = float(tp_rounded_dec)
        sl_stop = float(sl_stop_dec)
        sl_limit = float(sl_limit_dec)
        qty_rounded = float(qty_rounded_dec)

        # Supervised gate
        if self.supervised:
            if not _confirm(
                f"Place OCO SELL {sym}  qty={qty_rounded}  "
                f"tp={tp_rounded:,.0f}  sl_stop={sl_stop:,.0f}?"
            ):
                print("  ✗ OCO placement aborted by operator.")
                return None

        # Dry-run bypass
        if self.dry_run:
            print(
                f"[DRY RUN] place_oco: SELL {sym} qty={qty_rounded} tp={tp_rounded} sl={sl_stop}"
            )
            return {
                "bOrderListId": "DRY_OCO",
                "orders": [
                    {
                        "orderId": "DRY_TP",
                        "type": 1,
                        "price": tp_rounded,
                        "stopPrice": 0,
                    },
                    {
                        "orderId": "DRY_SL",
                        "type": 4,
                        "price": sl_limit,
                        "stopPrice": sl_stop,
                    },
                ],
            }

        # Re-verify OCO claim ownership & freshness in PostgreSQL immediately before
        # non-idempotent exchange POST (protects against lease expiry/takeover during slow preflight GETs).
        reverified_token = _validate_oco_claim_authorization(trade, sym)
        if not reverified_token or reverified_token != claim_token:
            return None

        # Exchange call (old Tokocrypto OCO format)
        entry_oid_str = str(trade.get("entry_order_id") or "").strip()
        with _OCO_CLAIM_CONSUME_LOCK:
            claim_key = (entry_oid_str, claim_token)
            if claim_key in _CONSUMED_OCO_CLAIM_TOKENS:
                print(
                    f"  ✗ place_oco: {sym} claim token already consumed right before POST; blocking"
                )
                return None
            _CONSUMED_OCO_CLAIM_TOKENS.add(claim_key)

        payload = {
            "symbol": sym,
            "side": 1,  # 1 = SELL
            "quantity": qty_rounded,
            "price": tp_rounded,
            "stopPrice": sl_stop,
            "stopLimitPrice": sl_limit,
            "stopLimitTimeInForce": "GTC",
            "timestamp": int(time.time() * 1000),
        }

        try:
            resp = self.client._signed_post("/open/v1/orders/oco", payload)
        except Exception as exc:
            raise TokocryptoSubmissionUnknownError(
                f"place_oco: POST outcome unknown for {sym}; automatic retry blocked"
            ) from exc

        # Parse order IDs from response
        resp_data = resp.get("data") if isinstance(resp.get("data"), dict) else resp
        orders = resp_data.get("orders") or resp.get("orders") or []

        # Support bOrderListId/orderListId at root, resp_data, or inside child orders
        raw_list_id = (
            resp_data.get("bOrderListId")
            or resp_data.get("orderListId")
            or resp.get("bOrderListId")
            or resp.get("orderListId")
        )
        if not raw_list_id and isinstance(orders, list):
            for o in orders:
                if isinstance(o, dict):
                    cid = o.get("bOrderListId") or o.get("orderListId")
                    if cid:
                        raw_list_id = cid
                        break
        b_order_list_id = str(raw_list_id or "")

        # Deterministically identify TP and SL child legs without relying on array sequence
        entry_fill_p = float(
            trade.get("entry_fill_price") or trade.get("entry_price") or 0
        )
        tp_target = float(trade.get("tp_price") or tp_rounded)
        sl_target = float(trade.get("sl_price") or sl_stop)

        tp_order_id, sl_order_id, leg_reason = self._identify_oco_legs(
            orders, sym, entry_fill_p, tp_target, sl_target
        )

        if tp_order_id and sl_order_id:
            fin_res = finalize_tokocrypto_oco_claim(
                entry_oid_str,
                claim_token,
                "EXECUTING",
                b_order_list_id=b_order_list_id,
                tp_order_id=tp_order_id,
                sl_order_id=sl_order_id,
            )
            fin_status = str((fin_res or {}).get("status") or "UNKNOWN").upper()
            if fin_status != "FINALIZED":
                print(
                    f"  🚨 place_oco({sym}): fenced finalization to EXECUTING rejected "
                    f"(status={fin_status}, reason={fin_res.get('reason') if isinstance(fin_res, dict) else fin_res!r}); "
                    "DB NOT overwritten."
                )
                _send_toko_telegram(
                    f"🚨 OCO CLAIM FINALIZATION BLOCKED: {sym}\n"
                    f"Status={fin_status} after exchange accepted OCO (listId={b_order_list_id}, "
                    f"tp={tp_order_id}, sl={sl_order_id}). Verify DB vs exchange manually."
                )
                if isinstance(resp, dict):
                    return {
                        **resp,
                        "_claim_finalized": False,
                        "_finalize_status": fin_status,
                    }
                return resp
            _send_toko_telegram(
                f"🛡 OCO placed: {sym}\n"
                f"Fill price:  Rp {float(trade.get('entry_fill_price', 0)):,.2f}\n"
                f"TP:          Rp {tp_rounded:,.2f}  (orderId={tp_order_id})\n"
                f"SL trigger:  Rp {sl_stop:,.2f}  limit={sl_limit:,.2f}  (orderId={sl_order_id})\n"
                f"OCO listId:  {b_order_list_id}\n"
                f"Qty:         {qty_rounded_dec} {base_asset}"
            )
        else:
            # Ambiguous or failed identification: DO NOT GUESS!
            # Persist b_order_list_id and mark RECONCILIATION_REQUIRED
            raw_meta = (
                dict(trade.get("raw_entry_order") or {})
                if isinstance(trade.get("raw_entry_order"), dict)
                else {}
            )
            raw_meta["requires_manual_review"] = True
            raw_meta["unidentified_oco_orders"] = orders
            raw_meta["leg_identification_error"] = leg_reason

            fin_res = finalize_tokocrypto_oco_claim(
                entry_oid_str,
                claim_token,
                "RECONCILIATION_REQUIRED",
                b_order_list_id=b_order_list_id,
                tp_order_id="",
                sl_order_id="",
                raw_entry_order=raw_meta,
            )
            fin_status = str((fin_res or {}).get("status") or "UNKNOWN").upper()
            if fin_status != "FINALIZED":
                print(
                    f"  🚨 place_oco({sym}): fenced finalization to RECONCILIATION_REQUIRED rejected "
                    f"(status={fin_status}); DB NOT overwritten."
                )
                if isinstance(resp, dict):
                    return {
                        **resp,
                        "_claim_finalized": False,
                        "_finalize_status": fin_status,
                    }
                return resp
            _send_toko_telegram(
                f"🚨 OCO LEG IDENTIFICATION FAILED: {sym}\n"
                f"OCO was placed on exchange (listId={b_order_list_id}), but TP/SL legs "
                f"could not be deterministically identified ({leg_reason}).\n"
                f"Position marked RECONCILIATION_REQUIRED — manual review required!"
            )

        return resp

    def _identify_oco_legs(
        self,
        orders: list[dict],
        symbol: str,
        entry_price: float = 0.0,
        req_tp: float = 0.0,
        req_sl: float = 0.0,
    ) -> tuple[str | None, str | None, str]:
        """
        Disambiguate TP (LIMIT) and SL (STOP_LOSS_LIMIT) leg orders without relying
        on array order [orders[0], orders[1]].

        Returns:
            (tp_order_id, sl_order_id, reason_str)
            If ambiguous or failed, returns (None, None, error_reason).
        """
        if not orders or len(orders) < 2:
            return None, None, "INSUFFICIENT_ORDERS_RETURNED"

        order_ids = [
            str(o.get("orderId", "")).strip() for o in orders if o.get("orderId")
        ]
        if len(order_ids) < 2 or order_ids[0] == order_ids[1]:
            return None, None, "MISSING_OR_DUPLICATE_ORDER_IDS_IN_CHILDREN"

        # Step 1: Check if child orders in response already have verified attributes
        c0 = _classify_order_leg(orders[0])
        c1 = _classify_order_leg(orders[1])

        if c0 == "TP" and c1 == "SL":
            return order_ids[0], order_ids[1], "IDENTIFIED_FROM_RESPONSE_ATTRIBUTES"
        if c0 == "SL" and c1 == "TP":
            return (
                order_ids[1],
                order_ids[0],
                "IDENTIFIED_FROM_RESPONSE_ATTRIBUTES_REVERSED",
            )

        # Step 2: Query exchange order details if attributes are absent, bare, or ambiguous
        try:
            d0 = self.client.get_order_detail(symbol, order_ids[0])
            d1 = self.client.get_order_detail(symbol, order_ids[1])
        except Exception as exc:
            return None, None, f"QUERY_ORDER_DETAIL_FAILED: {exc}"

        if not isinstance(d0, dict) or not isinstance(d1, dict):
            return None, None, "MALFORMED_ORDER_DETAIL_RESPONSE"

        # Classify from verified exchange details
        cd0 = _classify_order_leg(d0)
        cd1 = _classify_order_leg(d1)

        if cd0 == "TP" and cd1 == "SL":
            return order_ids[0], order_ids[1], "IDENTIFIED_FROM_EXCHANGE_DETAILS"
        if cd0 == "SL" and cd1 == "TP":
            return (
                order_ids[1],
                order_ids[0],
                "IDENTIFIED_FROM_EXCHANGE_DETAILS_REVERSED",
            )

        return None, None, "AMBIGUOUS_OR_UNVERIFIED_LEG_ATTRIBUTES"

    def inspect_open_oco_legs(
        self, symbol: str, expected_list_id: str = ""
    ) -> tuple[tuple[str, str] | None, bool]:
        """Return (verified pair, safe_to_start_new) from a successful open-order snapshot."""
        open_orders = self.client.get_open_orders(symbol)
        if not open_orders:
            return None, True

        groups: dict[str, dict[str, str]] = {}
        ambiguous_protection = False
        for order in open_orders or []:
            if not isinstance(order, dict):
                ambiguous_protection = True
                continue
            list_id = str(
                order.get("bOrderListId") or order.get("orderListId") or ""
            ).strip()
            role = _classify_order_leg(order)
            if role in ("TP", "SL") or (
                expected_list_id and list_id == expected_list_id
            ):
                ambiguous_protection = True
            if not list_id or (expected_list_id and list_id != expected_list_id):
                continue
            order_id = str(order.get("orderId") or "").strip()
            if not order_id or role not in ("TP", "SL"):
                continue
            role_ids = groups.setdefault(list_id, {})
            if role in role_ids:
                return None, False
            role_ids[role] = order_id

        complete = [roles for roles in groups.values() if set(roles) == {"TP", "SL"}]
        if len(complete) == 1:
            return (complete[0]["TP"], complete[0]["SL"]), False
        return None, not ambiguous_protection and not open_orders

    # ------------------------------------------------------------------
    # query_oco_state
    # ------------------------------------------------------------------

    def query_oco_state(self, trade: dict) -> dict:
        """
        Query both OCO legs and derive the current state.

        Returns a dict:
            {
                "state":            <STATE_STR>,
                "exit_price":       float | None,
                "slippage_flagged": bool,
                "raw_tp":           dict,
                "raw_sl":           dict,
            }

        State names (exact):
            EXECUTING               — normal, waiting
            TP_HIT                  — TP leg filled
            SL_HIT                  — SL leg filled
            STUCK_COUNTERPART       — one leg filled but counterpart stuck
            CRITICAL_ANOMALY        — both legs filled (impossible normally)
            BOTH_CANCELED_ANOMALY   — both legs canceled (manual intervention?)
            TP_EXPIRED_PENDING      — TP leg expired, awaiting confirmation
            SL_EXPIRED_PENDING      — SL leg expired, awaiting confirmation
            RECONCILIATION_REQUIRED — query failed or unrecognized combination
        """
        sym = trade["symbol"]
        tp_oid = str(trade.get("tp_order_id", ""))
        sl_oid = str(trade.get("sl_order_id", ""))

        _empty = {
            "state": "RECONCILIATION_REQUIRED",
            "exit_price": None,
            "slippage_flagged": False,
            "raw_tp": {},
            "raw_sl": {},
        }

        # Guard: missing or invalid leg IDs cannot be verified -> RECONCILIATION_REQUIRED
        if (
            not tp_oid
            or not sl_oid
            or tp_oid in ("None", "0")
            or sl_oid in ("None", "0")
        ):
            return {**_empty, "state": "RECONCILIATION_REQUIRED"}

        # Query both legs — a single failure -> RECONCILIATION_REQUIRED
        try:
            raw_tp = self.client.get_order_detail(sym, tp_oid)
            raw_sl = self.client.get_order_detail(sym, sl_oid)
        except Exception as exc:
            logger.warning(
                f"[{sym}] Failed to query OCO leg details (tp={tp_oid}, sl={sl_oid}): {exc}"
            )
            return {**_empty, "state": "RECONCILIATION_REQUIRED"}

        if not isinstance(raw_tp, dict) or not isinstance(raw_sl, dict):
            return {**_empty, "state": "RECONCILIATION_REQUIRED"}

        # Verify leg identity from actual exchange order attributes defensively.
        # Do not infer TP/SL from status alone or pointer ordering: a valid pair
        # must contain exactly one verified TP and one verified SL.
        role_tp = _classify_order_leg(raw_tp)
        role_sl = _classify_order_leg(raw_sl)

        try:
            tp_status = int(raw_tp.get("status", -99))
            sl_status = int(raw_sl.get("status", -99))
        except (ValueError, TypeError):
            return {
                **_empty,
                "state": "RECONCILIATION_REQUIRED",
                "raw_tp": raw_tp,
                "raw_sl": raw_sl,
            }

        persisted_to_db: bool | None = None
        db_persist_error: str | None = None

        if role_tp == "SL" and role_sl == "TP":
            # Swapped legacy pointers detected! Exactly one verified TP and one verified SL exist.
            # Swap in-memory so exit evaluation is 100% accurate.
            raw_tp, raw_sl = raw_sl, raw_tp
            tp_oid, sl_oid = sl_oid, tp_oid
            tp_status, sl_status = sl_status, tp_status
            now_iso = datetime.now(timezone.utc).isoformat()
            try:
                update_tokocrypto_by_order_id(
                    str(trade.get("entry_order_id", "")),
                    {
                        "tp_order_id": tp_oid,
                        "sl_order_id": sl_oid,
                        "updated_at": now_iso,
                    },
                )
                persisted_to_db = True
                logger.info(
                    f"[{sym}] Auto-healed swapped OCO leg pointers persisted: "
                    f"tp_order_id={tp_oid}, sl_order_id={sl_oid}"
                )
            except Exception as exc:
                persisted_to_db = False
                db_persist_error = str(exc)
                logger.warning(
                    f"[{sym}] Failed to persist auto-healed OCO leg pointers "
                    f"(tp={tp_oid}, sl={sl_oid}) to database: {exc}"
                )
        elif role_tp == "TP" and role_sl == "SL":
            # Normal: correct verified pointers
            pass
        else:
            # Narrow fallback: when the exchange payload omits TP/SL markers,
            # we may still classify a valid OCO state from the status pattern.
            # We do not allow contradictory or unsupported leg metadata to
            # override the fail-closed rule.
            def _has_untrusted_leg_identity(order: dict) -> bool:
                if not isinstance(order, dict):
                    return True
                raw_type = order.get("type")
                stop_p = _parse_stop_price(order.get("stopPrice"))
                if raw_type is None:
                    return False
                otype = str(raw_type).strip().upper()
                supported = otype in (
                    "1",
                    "7",
                    "LIMIT",
                    "LIMIT_MAKER",
                    "3",
                    "4",
                    "STOP_LOSS",
                    "STOP_LOSS_LIMIT",
                )
                if not supported:
                    return True
                if stop_p is None:
                    return True
                is_tp_type = otype in ("1", "7", "LIMIT", "LIMIT_MAKER")
                is_sl_type = otype in ("3", "4", "STOP_LOSS", "STOP_LOSS_LIMIT")
                if stop_p == 0.0 and is_sl_type:
                    return True
                if stop_p > 0.0 and is_tp_type:
                    return True
                return False

            if _has_untrusted_leg_identity(raw_tp) or _has_untrusted_leg_identity(
                raw_sl
            ):
                logger.warning(
                    f"[{sym}] Ambiguous or unverified OCO legs (role_tp={role_tp}, role_sl={role_sl}, "
                    f"tp_status={tp_status}, sl_status={sl_status}). Failing closed to RECONCILIATION_REQUIRED."
                )
                return {
                    **_empty,
                    "state": "RECONCILIATION_REQUIRED",
                    "raw_tp": raw_tp,
                    "raw_sl": raw_sl,
                }

            status_pattern_ok = (
                (tp_status == sl_status and tp_status in (-2, 0, 1))
                or (tp_status == 3 and sl_status == 3)
                or (
                    tp_status != sl_status
                    and tp_status in (-2, 0, 1, 2, 3, 6)
                    and sl_status in (-2, 0, 1, 2, 3, 6)
                )
            )

            if not status_pattern_ok or (
                role_tp in ("TP", "SL") and role_sl == role_tp
            ):
                logger.warning(
                    f"[{sym}] Ambiguous or unverified OCO legs (role_tp={role_tp}, role_sl={role_sl}, "
                    f"tp_status={tp_status}, sl_status={sl_status}). Failing closed to RECONCILIATION_REQUIRED."
                )
                return {
                    **_empty,
                    "state": "RECONCILIATION_REQUIRED",
                    "raw_tp": raw_tp,
                    "raw_sl": raw_sl,
                }

        def _exit_price_from(raw: dict) -> float:
            """Always use executedPrice, never price (limit) or ticker."""
            try:
                return float(raw.get("executedPrice", 0) or 0)
            except (ValueError, TypeError):
                return 0.0

        def _slippage_flag(exit_price: float, ref_price: float, is_tp: bool) -> bool:
            try:
                ref = float(ref_price or 0)
                exit_p = float(exit_price or 0)
            except (ValueError, TypeError):
                return False
            if ref <= 0 or exit_p <= 0:
                return False
            slip = abs(exit_p - ref) / ref
            threshold = 0.001 if is_tp else 0.003  # 0.1% TP, 0.3% SL
            return slip > threshold

        def _make_res(
            state: str,
            exit_price: float | None = None,
            slippage: bool = False,
            rtp: dict | None = None,
            rsl: dict | None = None,
        ) -> dict:
            res = {
                "state": state,
                "exit_price": exit_price,
                "slippage_flagged": slippage,
                "raw_tp": rtp if rtp is not None else raw_tp,
                "raw_sl": rsl if rsl is not None else raw_sl,
            }
            if persisted_to_db is not None:
                res["auto_heal_persisted"] = persisted_to_db
                if db_persist_error:
                    res["auto_heal_error"] = db_persist_error
            return res

        # -----------------------------------------------------------------
        # State machine — evaluate in priority order
        # -----------------------------------------------------------------

        # System processing — transient, treat as EXECUTING
        if tp_status == -2 or sl_status == -2:
            return _make_res("EXECUTING")

        # Partial fill — wait
        if tp_status == 1 or sl_status == 1:
            return _make_res("EXECUTING")

        # Both NEW — waiting for market to move
        if tp_status == 0 and sl_status == 0:
            return _make_res("EXECUTING")

        # Clean exits
        if tp_status == 2 and sl_status == 3:
            exit_price = _exit_price_from(raw_tp)
            return _make_res(
                "TP_HIT",
                exit_price=exit_price,
                slippage=_slippage_flag(
                    exit_price, float(trade.get("tp_price", 0)), is_tp=True
                ),
            )

        if tp_status == 3 and sl_status == 2:
            exit_price = _exit_price_from(raw_sl)
            return _make_res(
                "SL_HIT",
                exit_price=exit_price,
                slippage=_slippage_flag(
                    exit_price, float(trade.get("sl_price", 0)), is_tp=False
                ),
            )

        # Tokocrypto can mark the OCO sibling as EXPIRED (6), rather than
        # CANCELED (3), after the other leg fills. Both combinations are a
        # confirmed completed exit, not a pending expired order.
        if tp_status == 2 and sl_status == 6:
            exit_price = _exit_price_from(raw_tp)
            return _make_res(
                "TP_HIT",
                exit_price=exit_price,
                slippage=_slippage_flag(
                    exit_price, float(trade.get("tp_price", 0)), is_tp=True
                ),
            )

        if tp_status == 6 and sl_status == 2:
            exit_price = _exit_price_from(raw_sl)
            return _make_res(
                "SL_HIT",
                exit_price=exit_price,
                slippage=_slippage_flag(
                    exit_price, float(trade.get("sl_price", 0)), is_tp=False
                ),
            )

        # One filled, counterpart stuck — wait 1s and re-query
        if (tp_status == 2 and sl_status == 0) or (tp_status == 0 and sl_status == 2):
            time.sleep(1)
            try:
                raw_tp2 = self.client.get_order_detail(sym, tp_oid)
                raw_sl2 = self.client.get_order_detail(sym, sl_oid)
            except Exception:
                return _make_res("RECONCILIATION_REQUIRED")
            tp2 = int(raw_tp2.get("status", -99))
            sl2 = int(raw_sl2.get("status", -99))
            if (tp2 == 2 and sl2 == 0) or (tp2 == 0 and sl2 == 2):
                return _make_res("STUCK_COUNTERPART", rtp=raw_tp2, rsl=raw_sl2)
            # Clean exits resolved during the 1-second window — evaluate before anomaly checks
            if tp2 == 2 and sl2 == 3:
                exit_price = _exit_price_from(raw_tp2)
                return _make_res(
                    "TP_HIT",
                    exit_price=exit_price,
                    slippage=_slippage_flag(
                        exit_price, float(trade.get("tp_price", 0)), is_tp=True
                    ),
                    rtp=raw_tp2,
                    rsl=raw_sl2,
                )
            if tp2 == 3 and sl2 == 2:
                exit_price = _exit_price_from(raw_sl2)
                return _make_res(
                    "SL_HIT",
                    exit_price=exit_price,
                    slippage=_slippage_flag(
                        exit_price, float(trade.get("sl_price", 0)), is_tp=False
                    ),
                    rtp=raw_tp2,
                    rsl=raw_sl2,
                )
            # Re-evaluate with refreshed status for remaining anomaly checks
            raw_tp, raw_sl = raw_tp2, raw_sl2
            tp_status, sl_status = tp2, sl2

        # Both filled — critical anomaly
        if tp_status == 2 and sl_status == 2:
            return _make_res("CRITICAL_ANOMALY")

        # Both canceled
        if tp_status == 3 and sl_status == 3:
            return _make_res("BOTH_CANCELED_ANOMALY")

        # Expired legs
        if tp_status == 6:
            return _make_res("TP_EXPIRED_PENDING")

        if sl_status == 6:
            return _make_res("SL_EXPIRED_PENDING")

        # Catch-all — unknown combination
        return _make_res("RECONCILIATION_REQUIRED")

    # ------------------------------------------------------------------
    # cancel_order
    # ------------------------------------------------------------------

    def cancel_order(self, symbol: str, order_id: str, *, trade: dict | None = None) -> bool:
        """
        Cancel a single order by orderId.

        Returns True if confirmed canceled, False otherwise (including operator abort).
        """
        oid_str = str(order_id or "").strip()
        if (trade is not None and _is_excluded_trade(trade)) or oid_str in _EXCLUDED_ENTRY_ORDER_IDS:
            print(f"  ✗ cancel_order: order {order_id} ({symbol}) belongs to an excluded trade; aborting.")
            return False

        # Supervised gate
        if self.supervised:
            if not _confirm(f"Cancel order {order_id} on {symbol}?"):
                print("  ✗ Cancel aborted by operator.")
                return False

        # Dry-run bypass
        if self.dry_run:
            print(f"[DRY RUN] cancel_order: {symbol} orderId={order_id}")
            return True

        # Exchange call
        resp = None
        try:
            resp = self.client._signed_post(
                "/open/v1/orders/cancel",
                {
                    "symbol": self.client.normalize_symbol(symbol),
                    "orderId": str(order_id),
                    "timestamp": int(time.time() * 1000),
                },
            )
        except TokocryptoError as e:
            print(f"  ⚠ cancel_order: exchange post call failed: {e}")
        except Exception as e:
            if isinstance(e, RuntimeError) and "CRITICAL PRODUCTION DATABASE WRITE BLOCKED" in str(e):
                raise
            print(f"  ⚠ cancel_order: exchange post transport error: {e}")

        # If immediate response contains confirmed CANCELED status (int 3 or str "CANCELED")
        if resp is not None:
            data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
            status = data.get("status") if isinstance(data, dict) else resp.get("status")
            if status in (3, "CANCELED", "3"):
                return True

        # Verification fallback: query get_order_detail when status is None/absent or POST threw error
        try:
            detail = self.client.get_order_detail(symbol, str(order_id))
            det_status = detail.get("status")
            det_exec_qty = float(detail.get("executedQty", 0) or 0)
            det_orig_qty = float(detail.get("origQty", 0) or 0)

            # CANCELED (3)
            if det_status in (3, "CANCELED", "3"):
                return True

            # FILLED (2) -> order was filled, NOT canceled
            if det_status in (2, "FILLED", "2") or (det_orig_qty > 0 and det_exec_qty >= det_orig_qty):
                print(f"  ⚠ cancel_order: orderId={order_id} was already FILLED (not canceled).")
                return False

            # EXPIRED (6) / REJECTED (5) -> terminal state
            if det_status in (6, "EXPIRED", "6", 5, "REJECTED", "5"):
                if det_exec_qty == 0:
                    return True
                print(f"  ⚠ cancel_order: orderId={order_id} terminal with partial fill (executedQty={det_exec_qty}).")
                return True

            # NEW (0), PARTIALLY_FILLED (1), PENDING_CANCEL (4) -> still active in orderbook
            if det_status in (0, "NEW", "0", 1, "PARTIALLY_FILLED", "1", 4, "PENDING_CANCEL", "4"):
                print(f"  ⚠ cancel_order: orderId={order_id} is still active on exchange (status={det_status!r}).")
                return False

            print(f"  ⚠ cancel_order: unrecognized status={det_status!r} for orderId={order_id}")
            return False
        except Exception as exc:
            print(f"  ✗ cancel_order: get_order_detail verification failed for {order_id}: {exc}")
            return False

    # ------------------------------------------------------------------
    # execute_market_sell
    # ------------------------------------------------------------------

    def execute_market_sell(
        self, symbol: str, quantity: float, *, trade: dict | None = None
    ) -> dict | None:
        """
        Execute emergency MARKET SELL order for Tokocrypto spot.

        Requires either a valid, unconsumed single-use recovery authorization
        bound to trade ID, entry order ID, symbol, quantity, and operation,
        or an explicit verified `trade` dict that passes full prerequisite and
        attributable-inventory reconciliation. Direct unverified calls fail closed.
        """
        if trade is not None and _is_excluded_trade(trade):
            print(
                f"  ✗ execute_market_sell: trade {trade.get('entry_order_id')} ({symbol}) is excluded"
            )
            return None

        req_qty_dec = _parse_nonneg_decimal(quantity)
        if req_qty_dec is None or req_qty_dec <= Decimal("0"):
            print(f"  ✗ execute_market_sell: invalid quantity {quantity!r} for {symbol}")
            return None

        norm_sym = (
            self.client.normalize_symbol(symbol)
            if hasattr(self.client, "normalize_symbol") and callable(self.client.normalize_symbol)
            else str(symbol or "").strip().upper()
        )
        auth_ctx = getattr(_VERIFIED_MARKET_SELL_CONTEXT, "auth", None)
        if auth_ctx is not None:
            ok_auth, _, auth_err = _consume_market_sell_auth(
                auth_ctx,
                executor_obj=self,
                symbol=norm_sym,
                req_qty=req_qty_dec,
                trade=trade,
            )
            if not ok_auth:
                print(
                    f"  ✗ execute_market_sell({symbol}): recovery authorization rejected ({auth_err}); blocking MARKET SELL"
                )
                return None
        else:
            if not isinstance(trade, dict):
                print(
                    f"  ✗ execute_market_sell({symbol}): missing verified attributable inventory context; blocking MARKET SELL"
                )
                return None

            buy_qty_dec = self._validate_sell_prerequisites(
                trade, symbol, "execute_market_sell"
            )
            if buy_qty_dec is None:
                return None

            try:
                sym_info_pre = self.client.get_symbol(symbol)
            except TokocryptoError as e:
                print(f"  ✗ execute_market_sell: get_symbol failed: {e}")
                return None

            step_pre = _parse_nonneg_decimal(getattr(sym_info_pre, "step_size", None)) or Decimal("0")
            sell_recon = reconcile_position_sell_inventory(
                self.client, trade, symbol, buy_qty_dec, step_size=step_pre
            )
            if not sell_recon.get("verified"):
                print(
                    f"  ✗ execute_market_sell({symbol}): SELL inventory unverified ({sell_recon.get('reason')}); blocking MARKET SELL"
                )
                return None
            attr_rem = sell_recon.get("remaining_attributable_qty")
            if attr_rem is None or attr_rem <= Decimal("0"):
                print(
                    f"  ✗ execute_market_sell({symbol}): zero remaining attributable inventory; blocking MARKET SELL"
                )
                return None
            if req_qty_dec > attr_rem:
                req_qty_dec = attr_rem
                quantity = float(req_qty_dec)

        try:
            sym_info = self.client.get_symbol(symbol)
        except TokocryptoError as e:
            print(f"  ✗ execute_market_sell: get_symbol failed: {e}")
            return None

        qty_rounded = self.client.round_step(float(req_qty_dec), sym_info.step_size)
        if qty_rounded <= 0 or qty_rounded < sym_info.min_qty:
            print(
                f"  ✗ execute_market_sell: qty {qty_rounded} < min_qty {sym_info.min_qty}"
            )
            return None

        if self.supervised:
            if not _confirm(f"Emergency MARKET SELL {symbol} qty={qty_rounded}?"):
                print("  ✗ Emergency MARKET SELL aborted by operator.")
                return None

        if self.dry_run:
            print(
                f"[DRY RUN] execute_market_sell: SELL {symbol} qty={qty_rounded} MARKET"
            )
            ticker_p = 0.0
            try:
                ticker_p = float(self.client.get_ticker(symbol))
            except Exception:
                pass
            return {
                "orderId": "DRY_MARKET_SELL",
                "status": 2,
                "executedQty": str(qty_rounded),
                "executedPrice": str(ticker_p),
                "time": int(time.time() * 1000),
            }

        t_order_start = int(time.time() * 1000)

        payload = {
            "symbol": self.client.normalize_symbol(symbol),
            "side": 1,  # 1 = SELL
            "type": 2,  # 2 = MARKET
            "quantity": qty_rounded,
            "timestamp": t_order_start,
        }

        base_asset = _extract_base_asset(symbol)

        bal_before = 0.0
        try:
            b_init = self.client.get_balance(base_asset)
            bal_before = float(b_init.free) if b_init else 0.0
        except Exception:
            pass

        try:
            resp = self.client._signed_post("/open/v1/orders", payload)
        except Exception as e:
            print(f"  ⚠ execute_market_sell: exchange POST call failed/timed out: {e}")
            # Reconciliation attempt 1: check order history for recent filled market sell
            ambiguous_hist_ts = False
            if hasattr(self.client, "get_order_history"):
                try:
                    hist = self.client.get_order_history(symbol, limit=5)
                    if isinstance(hist, list):
                        norm_target_sym = self.client.normalize_symbol(symbol)
                        exp_qty_dec = _parse_nonneg_decimal(qty_rounded) or Decimal("0")
                        max_qty_dec = max(exp_qty_dec, req_qty_dec)
                        matched_candidates: list[dict] = []
                        for o in hist:
                            if not isinstance(o, dict):
                                continue
                            o_side = o.get("side")
                            o_status = o.get("status")
                            if o_side not in (1, "SELL", "1") or o_status not in (2, "FILLED", "2"):
                                continue
                            o_sym = o.get("symbol")
                            if o_sym and self.client.normalize_symbol(str(o_sym)) != norm_target_sym:
                                continue
                            o_type = o.get("type")
                            if o_type is not None and o_type not in (2, "MARKET", "2"):
                                continue

                            o_time = _extract_order_create_time_ms(o)
                            # P0-A: missing, zero, or invalid timestamp is ambiguous — NEVER assume new
                            if o_time <= 0:
                                ambiguous_hist_ts = True
                                continue
                            if o_time < (t_order_start - 60_000):
                                continue

                            raw_o_qty = _parse_nonneg_decimal(o.get("executedQty"))
                            if (
                                raw_o_qty is not None
                                and raw_o_qty > Decimal("0")
                                and exp_qty_dec > Decimal("0")
                                and not (
                                    exp_qty_dec * Decimal("0.98")
                                    <= raw_o_qty
                                    <= max_qty_dec * Decimal("1.02")
                                )
                            ):
                                continue

                            oid = str(o.get("orderId", "")).strip()
                            det = None
                            if oid:
                                try:
                                    det = self.client.get_order_detail(symbol, oid)
                                except Exception:
                                    det = None

                            if isinstance(det, dict):
                                if det.get("status") not in (2, "FILLED", "2"):
                                    continue
                                det_sym = det.get("symbol")
                                if det_sym and self.client.normalize_symbol(str(det_sym)) != norm_target_sym:
                                    continue
                                if det.get("side") is not None and det.get("side") not in (1, "SELL", "1"):
                                    continue
                                det_type = det.get("type")
                                if det_type is not None and det_type not in (2, "MARKET", "2"):
                                    continue
                                det_has_ts = (
                                    ("createTime" in det and det.get("createTime") is not None)
                                    or ("time" in det and det.get("time") is not None)
                                )
                                if det_has_ts:
                                    det_time = _extract_order_create_time_ms(det)
                                    if det_time <= 0:
                                        ambiguous_hist_ts = True
                                        continue
                                    if det_time < (t_order_start - 60_000):
                                        continue
                                raw_det_qty = _parse_nonneg_decimal(det.get("executedQty"))
                                if (
                                    raw_det_qty is not None
                                    and raw_det_qty > Decimal("0")
                                    and exp_qty_dec > Decimal("0")
                                    and not (
                                        exp_qty_dec * Decimal("0.98")
                                        <= raw_det_qty
                                        <= max_qty_dec * Decimal("1.02")
                                    )
                                ):
                                    continue
                                matched_candidates.append(det)
                            else:
                                matched_candidates.append(o)

                        if ambiguous_hist_ts:
                            print(
                                f"  🚨 execute_market_sell({symbol}): history contains filled SELL order(s) "
                                "with missing/zero/invalid timestamp; failing closed."
                            )
                        elif len(matched_candidates) == 1:
                            rec_ord = matched_candidates[0]
                            print(
                                f"  ✅ execute_market_sell: recovered and verified filled sell order "
                                f"{rec_ord.get('orderId')} from history after POST timeout."
                            )
                            return rec_ord
                        elif len(matched_candidates) > 1:
                            print(
                                f"  🚨 execute_market_sell({symbol}): ambiguous multiple filled MARKET SELL "
                                f"orders ({len(matched_candidates)}) in timeout window; failing closed."
                            )
                except Exception as hist_err:
                    print(f"  ⚠ execute_market_sell: order history reconciliation failed: {hist_err}")

            # Reconciliation attempt 2: check if balance dropped
            bal_after = 0.0
            try:
                b_post = self.client.get_balance(base_asset)
                bal_after = float(b_post.free) if b_post else 0.0
            except Exception:
                bal_after = bal_before

            if bal_before > 0 and bal_after < (bal_before * 0.5):
                print(
                    f"  🚨 execute_market_sell({symbol}): POST timed out and balance dropped ({bal_before} -> {bal_after}), "
                    "but order details could not be verified. Halting resells to prevent double sell."
                )
                return None

            print(f"  ✗ execute_market_sell({symbol}): POST failed and order was not executed.")
            return None

        resp_data = resp.get("data") if isinstance(resp.get("data"), dict) else resp
        oid = str(resp_data.get("orderId", ""))
        status = int(resp_data.get("status", -99))
        exec_price = float(resp_data.get("executedPrice", 0) or 0)

        # If not fully detailed in post response, query order detail
        if oid and (status != 2 or exec_price <= 0):
            try:
                detail = self.client.get_order_detail(symbol, oid)
                if isinstance(detail, dict):
                    resp_data = detail
            except Exception as exc:
                print(f"  ⚠ execute_market_sell: query detail failed: {exc}")

        # Fallback to ticker price if executedPrice is still missing/zero
        if float(resp_data.get("executedPrice", 0) or 0) <= 0:
            try:
                ticker_p = float(self.client.get_ticker(symbol))
                if ticker_p > 0:
                    resp_data["executedPrice"] = str(ticker_p)
            except Exception:
                pass

        return resp_data

    def reconcile_emergency_sell_from_history(
        self,
        sym: str,
        remaining_qty: float,
        window_start_ms: int,
        window_end_ms: int | None = None,
        sl_exec_qty: float = 0.0,
        sl_exec_price: float = 0.0,
    ) -> dict | None:
        """
        Check Tokocrypto order history for an existing FILLED MARKET SELL order
        placed during the recovery window, verifying order details directly.
        Returns SL_HIT result dict if matched, None otherwise.
        """
        if not hasattr(self.client, "get_order_history") or remaining_qty <= 0 or window_start_ms <= 0:
            return None
        norm_sym = self.client.normalize_symbol(sym)
        try:
            hist = self.client.get_order_history(sym, limit=10)
            if not isinstance(hist, list):
                return None
            matched_orders = []
            ambiguous_ts_seen = False
            for o in hist:
                if not isinstance(o, dict):
                    continue
                if o.get("side") not in (1, "SELL", "1") or o.get("status") not in (2, "FILLED", "2"):
                    continue
                o_sym = o.get("symbol")
                if o_sym and self.client.normalize_symbol(str(o_sym)) != norm_sym:
                    continue
                o_time = _extract_order_create_time_ms(o)
                # P0-A: missing/zero/invalid timestamp is ambiguous — never assume new
                if o_time <= 0:
                    ambiguous_ts_seen = True
                    continue
                if o_time < window_start_ms:
                    continue
                if window_end_ms and o_time > window_end_ms:
                    continue

                oid = str(o.get("orderId", ""))
                if not oid:
                    continue

                # Mandatory order detail query for verification
                det = None
                try:
                    det = self.client.get_order_detail(sym, oid)
                except Exception:
                    det = None

                if not isinstance(det, dict) or det.get("status") not in (2, "FILLED", "2"):
                    continue

                det_has_ts = (
                    ("createTime" in det and det.get("createTime") is not None)
                    or ("time" in det and det.get("time") is not None)
                )
                if det_has_ts:
                    det_time = _extract_order_create_time_ms(det)
                    if det_time <= 0:
                        ambiguous_ts_seen = True
                        continue
                    if det_time < window_start_ms or (window_end_ms and det_time > window_end_ms):
                        continue

                # Verify symbol match if present in order detail
                det_sym = det.get("symbol")
                if det_sym and self.client.normalize_symbol(str(det_sym)) != norm_sym:
                    continue

                # Verify side is SELL
                if det.get("side") not in (1, "SELL", "1"):
                    continue

                # Verify type is MARKET (type 2)
                ord_type = det.get("type") if det.get("type") is not None else o.get("type")
                if ord_type is not None and ord_type not in (2, "MARKET", "2"):
                    continue

                o_qty = float(det.get("executedQty", 0) or 0)
                o_price = float(det.get("executedPrice", 0) or 0)

                # Strict quantity match: within +-2% tolerance of remaining_qty
                # Rejects orders that are too small (partial fill) or significantly larger (manual sells / other positions)
                if o_price <= 0 or not (remaining_qty * 0.98 <= o_qty <= remaining_qty * 1.02):
                    continue

                matched_orders.append((oid, o_qty, o_price, det))

            if ambiguous_ts_seen:
                print(
                    f"  🚨 reconcile_emergency_sell({sym}): history contains SELL order(s) "
                    "with missing/zero/invalid timestamp; failing closed."
                )
                return None

            # Disambiguation guard: If more than 1 matching order is found within the window,
            # identity is ambiguous (multiple collision candidates). Fail closed to prevent wrong match!
            if len(matched_orders) > 1:
                print(
                    f"  🚨 reconcile_emergency_sell({sym}): ambiguous match — found {len(matched_orders)} matching orders in window. Failing closed."
                )
                return None

            if len(matched_orders) == 1:
                oid, o_qty, o_price, det = matched_orders[0]
                print(
                    f"  ✅ reconcile_emergency_sell({sym}): reconciled existing filled market sell {oid} from history."
                )
                total_exit_qty = sl_exec_qty + o_qty
                blended_price = (
                    (sl_exec_qty * sl_exec_price + o_qty * o_price) / total_exit_qty
                    if total_exit_qty > 0
                    else o_price
                )
                return {
                    "state": "SL_HIT",
                    "exit_price": blended_price,
                    "exit_qty": total_exit_qty,
                    "exit_reason": "EMERGENCY_SL_MARKET",
                    "raw_sl": det,
                    "slippage_flagged": False,
                }
        except Exception as e:
            print(f"  ⚠ reconcile_emergency_sell({sym}) error: {e}")
        return None

    # ------------------------------------------------------------------
    # recover_stuck_sl
    # ------------------------------------------------------------------


    def recover_stuck_sl(self, trade: dict) -> dict | None:
        """
        Safely recover a stuck SL limit order:
        1. Thread concurrency guard via lifecycle_lock.
        2. Idempotency guard: abort if position is already marked exited.
        3. Query latest status of SL order from exchange.
        4. If already FILLED, cancel counterpart TP leg and return clean SL_HIT dict without placing new orders.
        5. If active, CANCEL SL order. Abort if cancel fails to prevent duplicate sell.
        6. Cancel counterpart TP order if present and verify no open orders remain on exchange.
        7. Re-query order detail to confirm cancellation and get exact executedQty.
        8. Verify available wallet balance with brief polling for ledger unfreeze.
        9. Sizing & dust check.
        10. Execute MARKET SELL for remaining unfilled quantity with timeout reconciliation.
        11. Verify no substantial unsold position remains before declaring full exit.
        12. Compute blended exit price if partial fill occurred.
        """
        sym = trade.get("symbol", "")
        sl_oid = str(trade.get("sl_order_id", ""))
        tp_oid = str(trade.get("tp_order_id", "") or "").strip()
        exec_qty_dec = _parse_nonneg_decimal(trade.get("entry_executed_qty"))
        if exec_qty_dec is not None and exec_qty_dec > Decimal("0"):
            entry_qty = float(exec_qty_dec)
        else:
            entry_qty = float(trade.get("entry_qty") or 0)

        with base_asset_lock(sym), lifecycle_lock(sym):
            return self._recover_stuck_sl_locked(trade, sym, sl_oid, tp_oid, entry_qty)

    def _recover_stuck_sl_locked(
        self, trade: dict, sym: str, sl_oid: str, tp_oid: str, entry_qty: float
    ) -> dict | None:
        t_rec_start = int(time.time() * 1000)

        # Idempotency guard: if trade is already marked resolved or excluded, do NOT re-act
        if _is_excluded_trade(trade):
            print(
                f"  ℹ recover_stuck_sl({sym}): trade {trade.get('entry_order_id')} explicitly excluded."
            )
            return None

        exit_st = str(trade.get("exit_status") or "").upper()
        if exit_st in (
            "TP_HIT",
            "SL_HIT",
            "CANCELED",
            "REJECTED",
            "EXPIRED",
            "MANUAL_CLOSED",
            "CLOSED",
        ):
            print(f"  ℹ recover_stuck_sl({sym}): trade already marked {trade.get('exit_status')}. Aborting recovery.")
            return None

        if not sl_oid:
            print(f"  ✗ recover_stuck_sl({sym}): missing sl_order_id")
            return None

        # Enforce same fail-closed fee verification & ownership prerequisites as OCO placement
        buy_qty_dec = self._validate_sell_prerequisites(trade, sym, "recover_stuck_sl")
        if buy_qty_dec is None:
            return None

        # Step 1: Query order detail
        try:
            sl_detail = self.client.get_order_detail(sym, sl_oid)
        except TokocryptoError as e:
            print(f"  ✗ recover_stuck_sl({sym}): get_order_detail failed: {e}")
            return None

        sl_status = sl_detail.get("status")
        sl_exec_qty = float(sl_detail.get("executedQty", 0) or 0)
        sl_exec_price = float(sl_detail.get("executedPrice", 0) or 0)
        sl_orig_qty = float(sl_detail.get("origQty", 0) or entry_qty)

        # Step 2a (P0-B): Verify symbol metadata and post-entry SELL ownership/inventory
        # BEFORE taking any order mutation (including canceling sibling TP even if SL shows FILLED).
        try:
            sym_info = self.client.get_symbol(sym)
        except TokocryptoError as e:
            print(f"  ✗ recover_stuck_sl({sym}): get_symbol failed: {e}")
            return None

        base_asset = _extract_base_asset(sym, sym_info)
        step_dec = _parse_nonneg_decimal(getattr(sym_info, "step_size", None)) or Decimal("0")
        min_qty_dec = _parse_nonneg_decimal(getattr(sym_info, "min_qty", None)) or Decimal("0")
        sl_pre_exec_dec = _parse_nonneg_decimal(sl_exec_qty) or Decimal("0")
        sl_pre_orig_dec = _parse_nonneg_decimal(sl_orig_qty) or buy_qty_dec
        sl_pre_unfilled_dec = max(Decimal("0"), sl_pre_orig_dec - sl_pre_exec_dec)

        allow_legs = tuple(
            oid
            for oid in (str(sl_oid or "").strip(), str(tp_oid or "").strip())
            if oid and oid not in ("None", "0")
        )
        pre_sell_recon = reconcile_position_sell_inventory(
            self.client,
            trade,
            sym,
            buy_qty_dec,
            step_size=step_dec,
            allow_open_order_ids=allow_legs,
        )
        if not pre_sell_recon.get("verified"):
            print(
                f"  ✗ recover_stuck_sl({sym}): pre-cancel SELL inventory unverified "
                f"({pre_sell_recon.get('status')}: {pre_sell_recon.get('reason')}); preserving active SL/TP protection"
            )
            return None

        pre_attr_rem_dec = pre_sell_recon.get("remaining_attributable_qty") or Decimal("0")
        pre_manual_dec = pre_sell_recon.get("manual_sell_qty") or Decimal("0")

        # Step 2b: Only after ownership & SELL inventory reconciliation succeeds,
        # handle already-FILLED SL by canceling sibling TP and resolving SL_HIT.
        if sl_status in (2, "FILLED", "2") or (sl_orig_qty > 0 and sl_exec_qty >= sl_orig_qty):
            if pre_manual_dec > Decimal("0"):
                print(
                    f"  ✗ recover_stuck_sl({sym}): SL leg reports FILLED while manual SELL ({pre_manual_dec}) "
                    "is present; preserving sibling TP and failing closed"
                )
                return None
            if tp_oid and tp_oid not in ("None", "0"):
                self.cancel_order(sym, tp_oid, trade=trade)
            return {
                "state": "SL_HIT",
                "exit_price": sl_exec_price,
                "exit_qty": sl_exec_qty,
                "exit_reason": "OCO_TRIGGERED",
                "raw_sl": sl_detail,
                "slippage_flagged": False,
            }
        if pre_attr_rem_dec <= Decimal("0"):
            raw_meta = (
                dict(trade.get("raw_entry_order") or {})
                if isinstance(trade.get("raw_entry_order"), dict)
                else {}
            )
            claimed_at_iso = raw_meta.get("recovery_claimed_at")
            hist_match = None
            rem_float = float(sl_pre_unfilled_dec)
            if claimed_at_iso:
                try:
                    dt = datetime.fromisoformat(claimed_at_iso.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    c_ms = int(dt.timestamp() * 1000)
                    if c_ms > 0:
                        hist_match = self.reconcile_emergency_sell_from_history(
                            sym,
                            rem_float,
                            window_start_ms=c_ms - 10_000,
                            window_end_ms=c_ms + 180_000,
                            sl_exec_qty=sl_exec_qty,
                            sl_exec_price=sl_exec_price,
                        )
                except Exception:
                    pass
            elif t_rec_start > 0 and pre_manual_dec > Decimal("0"):
                hist_match = self.reconcile_emergency_sell_from_history(
                    sym,
                    rem_float,
                    window_start_ms=t_rec_start - 10_000,
                    window_end_ms=t_rec_start + 180_000,
                    sl_exec_qty=sl_exec_qty,
                    sl_exec_price=sl_exec_price,
                )
            if hist_match:
                return hist_match
            if pre_manual_dec > Decimal("0"):
                print(
                    f"  ℹ recover_stuck_sl({sym}): attributable inventory already closed by manual SELL ({pre_manual_dec}); aborting without canceling or selling"
                )
                return {
                    "state": "MANUAL_CLOSED",
                    "sell_reconciliation": pre_sell_recon,
                }
            if sl_exec_qty > 0 and pre_sell_recon.get("is_residual_dust"):
                return {
                    "state": "SL_HIT",
                    "exit_price": sl_exec_price,
                    "exit_qty": sl_exec_qty,
                    "exit_reason": "OCO_TRIGGERED",
                    "raw_sl": sl_detail,
                    "slippage_flagged": False,
                }
            print(
                f"  ✗ recover_stuck_sl({sym}): zero remaining attributable inventory; aborting without canceling active protection"
            )
            return None

        pre_target_sell_dec = min(pre_attr_rem_dec, sl_pre_unfilled_dec)
        if min_qty_dec > Decimal("0") and decimal_round_step(pre_target_sell_dec, step_dec) < min_qty_dec:
            if sl_exec_qty > 0 and pre_manual_dec == Decimal("0"):
                return {
                    "state": "SL_HIT",
                    "exit_price": sl_exec_price,
                    "exit_qty": sl_exec_qty,
                    "exit_reason": "OCO_TRIGGERED",
                    "raw_sl": sl_detail,
                    "slippage_flagged": False,
                }
            print(
                f"  ✗ recover_stuck_sl({sym}): remaining attributable qty {pre_target_sell_dec} < min_qty {min_qty_dec}; preserving active legs"
            )
            return None

        # Step 3: Atomic Cancel SL leg
        canceled = self.cancel_order(sym, sl_oid, trade=trade)
        if not canceled:
            # Race condition check: did the order fill during the cancel request?
            try:
                rc_detail = self.client.get_order_detail(sym, sl_oid)
                rc_status = rc_detail.get("status")
                rc_exec_qty = float(rc_detail.get("executedQty", 0) or 0)
                rc_exec_price = float(rc_detail.get("executedPrice", 0) or 0)
                rc_orig_qty = float(rc_detail.get("origQty", 0) or entry_qty)
                if rc_status in (2, "FILLED", "2") or (rc_orig_qty > 0 and rc_exec_qty >= rc_orig_qty):
                    if tp_oid and tp_oid not in ("None", "0"):
                        self.cancel_order(sym, tp_oid, trade=trade)
                    return {
                        "state": "SL_HIT",
                        "exit_price": rc_exec_price,
                        "exit_qty": rc_exec_qty,
                        "exit_reason": "OCO_TRIGGERED",
                        "raw_sl": rc_detail,
                        "slippage_flagged": False,
                    }
            except Exception:
                pass

            print(
                f"  ✗ recover_stuck_sl({sym}): cancel_order({sl_oid}) failed. Aborting recovery to prevent duplicate sell."
            )
            return None

        # Step 3b: Cancel and verify counterpart TP leg if present
        if tp_oid and tp_oid not in ("None", "0"):
            tp_canceled = self.cancel_order(sym, tp_oid, trade=trade)
            if not tp_canceled:
                # Race condition check: did TP fill?
                try:
                    tp_det = self.client.get_order_detail(sym, tp_oid)
                    if tp_det.get("status") in (2, "FILLED", "2"):
                        print(
                            f"  ⚠ recover_stuck_sl({sym}): counterpart TP order {tp_oid} was already FILLED! Resolving as TP_HIT."
                        )
                        return {
                            "state": "TP_HIT",
                            "exit_price": float(tp_det.get("executedPrice", 0) or 0),
                            "exit_qty": float(tp_det.get("executedQty", 0) or entry_qty),
                            "exit_reason": "OCO_TRIGGERED",
                            "raw_tp": tp_det,
                            "slippage_flagged": False,
                        }
                except Exception:
                    pass
                print(
                    f"  ✗ recover_stuck_sl({sym}): counterpart TP order {tp_oid} could not be canceled/verified terminal. Aborting."
                )
                return None

        # Open order verification: ensure no active orders remain on exchange for this symbol
        try:
            open_orders = self.client.get_open_orders(sym)
            if not isinstance(open_orders, list) or len(open_orders) > 0:
                print(
                    f"  ✗ recover_stuck_sl({sym}): active open order(s) remain or unverified on exchange: "
                    f"{[o.get('orderId') for o in open_orders] if isinstance(open_orders, list) else open_orders}. Aborting to prevent duplicate sell."
                )
                return None
        except Exception as exc:
            print(f"  ✗ recover_stuck_sl({sym}): open orders check failed: {exc}. Aborting.")
            return None

        # Step 4: Re-query post-cancel
        try:
            sl_detail_post = self.client.get_order_detail(sym, sl_oid)
            sl_exec_qty = float(sl_detail_post.get("executedQty", 0) or 0)
            sl_exec_price = float(sl_detail_post.get("executedPrice", 0) or 0)
            sl_orig_qty = float(sl_detail_post.get("origQty", 0) or sl_orig_qty)
        except Exception:
            sl_detail_post = sl_detail

        sl_exec_dec = _parse_nonneg_decimal(sl_exec_qty) or Decimal("0")
        sl_orig_dec = _parse_nonneg_decimal(sl_orig_qty) or buy_qty_dec
        sl_unfilled_dec = max(Decimal("0"), sl_orig_dec - sl_exec_dec)
        if sl_unfilled_dec <= Decimal("0"):
            # Filled during cancel window
            return {
                "state": "SL_HIT",
                "exit_price": sl_exec_price,
                "exit_qty": sl_exec_qty,
                "exit_reason": "OCO_TRIGGERED",
                "raw_sl": sl_detail_post,
                "slippage_flagged": False,
            }

        try:
            sym_info = self.client.get_symbol(sym)
        except TokocryptoError as e:
            print(f"  ✗ recover_stuck_sl({sym}): get_symbol failed: {e}")
            return None

        base_asset = _extract_base_asset(sym, sym_info)
        step_dec = _parse_nonneg_decimal(getattr(sym_info, "step_size", None)) or Decimal("0")
        min_qty_dec = _parse_nonneg_decimal(getattr(sym_info, "min_qty", None)) or Decimal("0")

        # Step 4b: Reconcile post-entry SELL inventory before inspecting wallet balance.
        # Unrelated wallet balance can NEVER authorize a MARKET SELL.
        sell_recon = reconcile_position_sell_inventory(
            self.client,
            trade,
            sym,
            buy_qty_dec,
            step_size=step_dec,
        )
        if not sell_recon.get("verified"):
            print(
                f"  ✗ recover_stuck_sl({sym}): post-entry SELL inventory unverified "
                f"({sell_recon.get('status')}: {sell_recon.get('reason')}); blocking MARKET SELL"
            )
            return None

        attr_rem_dec = sell_recon.get("remaining_attributable_qty") or Decimal("0")
        manual_sell_dec = sell_recon.get("manual_sell_qty") or Decimal("0")

        if attr_rem_dec <= Decimal("0"):
            # If interrupted recovery placed a MARKET sell in the recovery window, reconcile SL_HIT
            raw_meta = (
                dict(trade.get("raw_entry_order") or {})
                if isinstance(trade.get("raw_entry_order"), dict)
                else {}
            )
            claimed_at_iso = raw_meta.get("recovery_claimed_at")
            hist_match = None
            rem_float = float(sl_unfilled_dec)
            if claimed_at_iso:
                try:
                    dt = datetime.fromisoformat(claimed_at_iso.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    c_ms = int(dt.timestamp() * 1000)
                    if c_ms > 0:
                        hist_match = self.reconcile_emergency_sell_from_history(
                            sym,
                            rem_float,
                            window_start_ms=c_ms - 10_000,
                            window_end_ms=c_ms + 180_000,
                            sl_exec_qty=sl_exec_qty,
                            sl_exec_price=sl_exec_price,
                        )
                except Exception:
                    pass
            elif t_rec_start > 0 and manual_sell_dec > Decimal("0"):
                hist_match = self.reconcile_emergency_sell_from_history(
                    sym,
                    rem_float,
                    window_start_ms=t_rec_start - 10_000,
                    window_end_ms=t_rec_start + 180_000,
                    sl_exec_qty=sl_exec_qty,
                    sl_exec_price=sl_exec_price,
                )
            if hist_match:
                return hist_match

            if manual_sell_dec > Decimal("0"):
                print(
                    f"  ℹ recover_stuck_sl({sym}): attributable inventory already closed by manual SELL ({manual_sell_dec}); aborting MARKET SELL"
                )
                return {
                    "state": "MANUAL_CLOSED",
                    "sell_reconciliation": sell_recon,
                }

            if sl_exec_qty > 0 and sell_recon.get("is_residual_dust"):
                return {
                    "state": "SL_HIT",
                    "exit_price": sl_exec_price,
                    "exit_qty": sl_exec_qty,
                    "exit_reason": "OCO_TRIGGERED",
                    "raw_sl": sl_detail_post,
                    "slippage_flagged": False,
                }

            print(
                f"  ✗ recover_stuck_sl({sym}): zero remaining attributable inventory; blocking MARKET SELL"
            )
            return None

        target_sell_dec = min(attr_rem_dec, sl_unfilled_dec)
        if min_qty_dec > Decimal("0") and decimal_round_step(target_sell_dec, step_dec) < min_qty_dec:
            if sl_exec_qty > 0 and manual_sell_dec == Decimal("0"):
                return {
                    "state": "SL_HIT",
                    "exit_price": sl_exec_price,
                    "exit_qty": sl_exec_qty,
                    "exit_reason": "OCO_TRIGGERED",
                    "raw_sl": sl_detail_post,
                    "slippage_flagged": False,
                }
            print(
                f"  ✗ recover_stuck_sl({sym}): remaining attributable qty {target_sell_dec} < min_qty {min_qty_dec}"
            )
            return None

        # Step 5: Verify available wallet balance as an UPPER BOUND ONLY (up to 3 polls, 300ms pause)
        free_dec = Decimal("0")
        for poll_idx in range(3):
            try:
                bal = self.client.get_balance(base_asset)
                parsed_free = (
                    _parse_nonneg_decimal(getattr(bal, "free", None))
                    if bal is not None
                    else None
                )
                free_dec = parsed_free if parsed_free is not None else Decimal("0")
                if free_dec >= target_sell_dec:
                    break
            except Exception as e:
                print(f"  ⚠ recover_stuck_sl({sym}): get_balance({base_asset}) poll {poll_idx + 1} failed: {e}")
            if poll_idx < 2:
                time.sleep(0.3)

        if free_dec <= Decimal("0"):
            # Check if an emergency market sell was already placed and filled previously
            hist_match = None
            raw_meta = dict(trade.get("raw_entry_order") or {}) if isinstance(trade.get("raw_entry_order"), dict) else {}
            claimed_at_iso = raw_meta.get("recovery_claimed_at")
            if claimed_at_iso:
                try:
                    dt = datetime.fromisoformat(claimed_at_iso.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    c_ms = int(dt.timestamp() * 1000)
                    if c_ms > 0:
                        hist_match = self.reconcile_emergency_sell_from_history(
                            sym,
                            float(target_sell_dec),
                            window_start_ms=c_ms - 10_000,
                            window_end_ms=c_ms + 180_000,
                            sl_exec_qty=sl_exec_qty,
                            sl_exec_price=sl_exec_price,
                        )
                except Exception:
                    pass
            elif t_rec_start > 0:
                hist_match = self.reconcile_emergency_sell_from_history(
                    sym,
                    float(target_sell_dec),
                    window_start_ms=t_rec_start - 10_000,
                    window_end_ms=t_rec_start + 180_000,
                    sl_exec_qty=sl_exec_qty,
                    sl_exec_price=sl_exec_price,
                )
            if hist_match:
                return hist_match

            print(
                f"  ✗ recover_stuck_sl({sym}): zero available balance for {base_asset} (free={free_dec})"
            )
            return None

        sell_dec = min(target_sell_dec, free_dec)
        sell_qty = float(sell_dec)

        # Step 6 (Fix 2): Execute MARKET SELL under bound single-use authorization
        norm_sym = (
            self.client.normalize_symbol(sym)
            if hasattr(self.client, "normalize_symbol") and callable(self.client.normalize_symbol)
            else str(sym or "").strip().upper()
        )
        auth_token = _issue_market_sell_auth(
            self,
            trade=trade,
            symbol=norm_sym,
            quantity=sell_dec,
            remaining_attributable_qty=attr_rem_dec,
            operation="recover_stuck_sl",
        )
        if not auth_token:
            print(
                f"  ✗ recover_stuck_sl({sym}): failed to issue single-use recovery authorization; blocking MARKET SELL"
            )
            return None
        auth_nonce = auth_token["nonce"]
        prev_auth = getattr(_VERIFIED_MARKET_SELL_CONTEXT, "auth", None)
        _VERIFIED_MARKET_SELL_CONTEXT.auth = auth_token
        try:
            mkt_resp = self.execute_market_sell(sym, sell_qty)
        finally:
            _VERIFIED_MARKET_SELL_CONTEXT.auth = prev_auth
            _revoke_market_sell_auth(auth_nonce)

        if not mkt_resp:
            # Check if market sell could not proceed because remaining quantity is non-tradeable dust
            try:
                qty_rounded = self.client.round_step(sell_qty, sym_info.step_size)
                if (qty_rounded <= 0 or qty_rounded < sym_info.min_qty) and sl_exec_qty > 0 and manual_sell_dec == Decimal("0"):
                    print(
                        f"  ℹ recover_stuck_sl({sym}): remaining qty {sell_qty} is residual dust (< min_qty {sym_info.min_qty}). "
                        f"Resolving position with filled SL quantity ({sl_exec_qty})."
                    )
                    return {
                        "state": "SL_HIT",
                        "exit_price": sl_exec_price,
                        "exit_qty": sl_exec_qty,
                        "exit_reason": "OCO_TRIGGERED",
                        "raw_sl": sl_detail_post,
                        "slippage_flagged": False,
                    }
            except Exception:
                pass

            print(f"  ✗ recover_stuck_sl({sym}): emergency market sell failed or ambiguous.")
            return None

        mkt_exec_price = float(mkt_resp.get("executedPrice", 0) or 0)
        mkt_exec_qty = float(mkt_resp.get("executedQty", 0) or sell_qty)
        mkt_exec_dec = _parse_nonneg_decimal(mkt_exec_qty) or sell_dec

        # Step 8: Post-Execution Reconciliation (attributable remaining vs executed market sell)
        total_exit_qty = sl_exec_qty + mkt_exec_qty
        unresolved_dec = max(Decimal("0"), attr_rem_dec - mkt_exec_dec)
        unresolved_qty = float(unresolved_dec)
        try:
            if unresolved_qty >= sym_info.min_qty and (unresolved_qty * mkt_exec_price >= 20000.0):
                print(
                    f"  🚨 recover_stuck_sl({sym}): substantial attributable position ({unresolved_qty}) remains unsold! Requiring reconciliation."
                )
                return None
        except Exception:
            pass

        # Step 9: Blended price calculation over bot exit legs
        if total_exit_qty > 0:
            blended_price = (
                sl_exec_qty * sl_exec_price + mkt_exec_qty * mkt_exec_price
            ) / total_exit_qty
        else:
            blended_price = mkt_exec_price

        ref_price = float(trade.get("sl_price") or 0)
        slip_flag = False
        if ref_price > 0:
            slip_pct = abs(blended_price - ref_price) / ref_price
            slip_flag = slip_pct > 0.003  # 0.3%

        return {
            "state": "SL_HIT",
            "exit_price": blended_price,
            "exit_qty": total_exit_qty,
            "exit_reason": "EMERGENCY_SL_MARKET",
            "raw_sl": mkt_resp,
            "slippage_flagged": slip_flag,
        }
