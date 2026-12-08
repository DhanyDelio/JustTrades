"""
tokocrypto_position_monitor.py — Position monitoring loop for Tokocrypto.

Runs one check cycle over all open Tokocrypto positions:
  - Polls entry order status; if FILLED, places OCO
  - Queries OCO state and resolves TP_HIT / SL_HIT via _resolve_exit
  - Flags anomaly states (CRITICAL_ANOMALY, BOTH_CANCELED_ANOMALY,
    RECONCILIATION_REQUIRED) with high-severity Telegram alerts
  - Never auto-resolves anomalies — human must intervene

PnL always computed from executedPrice in the order detail response.
Never from get_ticker().

Safety invariants:
  - Does NOT place or cancel orders autonomously — delegates to executor.
  - Does NOT auto-resolve CRITICAL_ANOMALY or BOTH_CANCELED_ANOMALY.
  - Does NOT import from binance.* — only TokocryptoClient + executor.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, localcontext
import math
import os
import socket
import threading
import time
import uuid

from core.clients.tokocrypto_client import (
    TokocryptoClient,
    TokocryptoError,
    TokocryptoMalformedResponseError,
)
from core.guards.tokocrypto_stale_entry_guard import (
    TokoStaleState,
    TokoStaleThresholds,
    classify_tokocrypto_stale_entry,
)
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    _extract_base_asset,
    _is_excluded_trade,
    _normalize_fill_input,
    _parse_int_status,
    _parse_nonneg_decimal,
    base_asset_lock,
    claim_oco_submission,
    claim_recovery_submission,
    extract_exchange_entry_time_ms,
    lifecycle_lock,
    reconcile_buy_net_base_quantity,
    reconcile_position_sell_inventory,
    release_entry_submission,
    release_oco_submission,
    release_recovery_submission,
)
from services.supabase_client import (
    backfill_tokocrypto_discovered_oco,
    claim_tokocrypto_oco_submission,
    claim_tokocrypto_recovery,
    claim_tokocrypto_stale_entry_cancel,
    fetch_all_tokocrypto_strict,
    finalize_tokocrypto_oco_claim,
    finalize_tokocrypto_stale_entry_cancel,
    reclaim_tokocrypto_stale_entry_cancel,
    transition_tokocrypto_phase_a_entry,
    transition_tokocrypto_state,
    transition_tokocrypto_to_reconciliation_required,
    update_tokocrypto_by_order_id,
    verify_tokocrypto_oco_claim,
    verify_tokocrypto_stale_entry_cancel,
    verify_tokocrypto_write_readiness,
    TABLE_TOKOCRYPTO,
)
from core.paper_trade_executor import _send_toko_telegram


_RECONCILIATION_WARN_COOLDOWN_SEC = 300.0  # 5 minutes
_last_reconciliation_warning_ts: dict[str, float] = {}


def _notify_transient_reconciliation_failure(sym: str, error_msg: str) -> None:
    """Send throttled Telegram notification on transient exchange reconciliation query failure."""
    now = time.time()
    last = _last_reconciliation_warning_ts.get(sym, 0.0)
    if now - last >= _RECONCILIATION_WARN_COOLDOWN_SEC:
        _last_reconciliation_warning_ts[sym] = now
        _send_toko_telegram(
            f"⚠️ OCO RECONCILIATION TRANSIENT ERROR: {sym}\n"
            f"Failed to query open orders from exchange: {error_msg[:120]}\n"
            "Skipping OCO placement this cycle. Will retry exchange inspection next cycle."
        )


def _is_fresh_oco_claim(claimed_at_raw: object, ttl_sec: float = 30.0) -> bool:
    """Return True only when an existing OCO submission claim timestamp is valid and recent."""
    if claimed_at_raw is None:
        return False
    try:
        if isinstance(claimed_at_raw, (int, float)):
            ts = float(claimed_at_raw)
            if ts > 1e11:
                ts /= 1000.0
            claimed_dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        else:
            raw_str = str(claimed_at_raw).strip()
            if not raw_str:
                return False
            claimed_dt = datetime.fromisoformat(raw_str.replace("Z", "+00:00"))
            if claimed_dt.tzinfo is None:
                claimed_dt = claimed_dt.replace(tzinfo=timezone.utc)
        age_sec = (datetime.now(timezone.utc) - claimed_dt).total_seconds()
        return -5.0 <= age_sec < ttl_sec
    except Exception:
        return False


class TokocryptoPositionMonitor:
    """
    One-cycle position monitor for Tokocrypto real-money trades.

    Parameters
    ----------
    client   : TokocryptoClient instance (authenticated)
    executor : TokocryptoOrderExecutor instance (same client preferred)
    """

    _CANCEL_LEASE_TTL_SEC = 60
    _CANCEL_MIN_REMAINING_SEC = 15

    def __init__(
        self,
        client: TokocryptoClient,
        executor: TokocryptoOrderExecutor,
        *,
        owner_id: str | None = None,
    ) -> None:
        self.client = client
        self.executor = executor
        self._owner_id = str(owner_id).strip() if owner_id else None

    def _get_cancel_owner_id(self) -> str:
        if self._owner_id:
            return self._owner_id
        return f"{socket.gethostname()}:{os.getpid()}:{threading.get_ident()}"

    # ------------------------------------------------------------------
    # Public entry point
    # ------------------------------------------------------------------

    def check_positions(self, verbose: bool = False) -> None:
        """
        Run one monitoring cycle over all Tokocrypto trades.

        Fetches all rows from Toko_Crypto_Spot and processes each open trade.
        Prints a summary of the last 5 closed trades if no open positions exist.
        """
        try:
            trades = fetch_all_tokocrypto_strict()
        except Exception as exc:
            print(
                f"[Toko Monitor] Could not load lifecycle state: {exc}; no automated actions taken."
            )
            return
        open_trades = [
            t for t in trades if (t.get("exit_status") or "").upper() == "OPEN"
        ]

        if not open_trades:
            print("[Toko Monitor] No open positions.")
            closed = [
                t for t in trades if (t.get("exit_status") or "").upper() != "OPEN"
            ]
            if closed:
                print("[Toko Monitor] Last 5 closed trades:")
                for row in closed[-5:]:
                    sym = row.get("symbol", "?")
                    exit_s = row.get("exit_status", "?")
                    pnl = row.get("realized_pnl_idr")
                    pnl_s = f"Rp {pnl:+,.0f}" if pnl is not None else "?"
                    print(f"  {sym}  {exit_s}  {pnl_s}")
            self._check_and_notify_dust(verbose=verbose)
            return

        print(f"[Toko Monitor] Checking {len(open_trades)} open position(s)...")
        for trade in open_trades:
            try:
                if _is_excluded_trade(trade):
                    if verbose:
                        print(
                            f"  [{trade.get('symbol', '?')}] Excluded trade "
                            f"(order_id={trade.get('entry_order_id')}); skipping untouched."
                        )
                    continue
                sym_i = str(trade.get("symbol", "")).upper()
                oid_i = str(trade.get("entry_order_id", "")).strip()
                base_i = _extract_base_asset(sym_i)
                unprotected_siblings = sum(
                    1
                    for other in open_trades
                    if str(other.get("entry_order_id", "")).strip() != oid_i
                    and str(other.get("entry_status") or "").upper()
                    not in ("CANCELED", "REJECTED", "EXPIRED")
                    and _extract_base_asset(str(other.get("symbol", "")).upper()) == base_i
                    and not (
                        str(other.get("tp_order_id") or "").strip()
                        and str(other.get("sl_order_id") or "").strip()
                    )
                )
                annotated = (
                    {**trade, "other_unprotected_same_base_count": unprotected_siblings}
                    if unprotected_siblings > 0
                    else trade
                )
                self._check_one(annotated, verbose)
            except Exception as exc:
                sym = trade.get("symbol", "?")
                print(f"  ✗ _check_one({sym}): unhandled error: {exc}")

        self._check_and_notify_dust(verbose=verbose)

    def _check_and_notify_dust(self, verbose: bool = False) -> None:
        """
        Evaluate wallet dust balances and send throttled Telegram notification.
        Fail-safe: Never raises or interrupts position monitoring.
        """
        try:
            from core.utils.tokocrypto_dust import (
                classify_and_aggregate_dust,
                notify_dust_summary_if_needed,
            )

            # 1. Fetch balances
            try:
                balances = self.client.get_balances()
            except Exception as exc:
                if verbose:
                    print(f"  [Toko Dust] Could not fetch balances: {exc}", flush=True)
                return

            # 2. Database state (fail closed to None on exception)
            try:
                db_trades = fetch_all_tokocrypto_strict()
            except Exception:
                db_trades = None

            # 3. Exchange open orders (fail closed to None on exception)
            try:
                exchange_orders = self.client.get_open_orders()
            except Exception:
                exchange_orders = None

            summary = classify_and_aggregate_dust(
                balances=balances,
                client=self.client,
                open_trades=db_trades,
                exchange_open_orders=exchange_orders,
            )

            sent = notify_dust_summary_if_needed(
                summary=summary,
                sender_fn=_send_toko_telegram,
            )
            if sent and verbose:
                print(
                    f"  [Toko Dust] Sent dust notification to Telegram "
                    f"(Eligible: Rp {summary.total_eligible_dust_idr:,.0f})",
                    flush=True,
                )
        except Exception as exc:
            if verbose:
                print(f"  [Toko Dust] Non-fatal check error: {exc}", flush=True)

    def _validate_stale_setup(self, trade: dict) -> dict:
        """
        Validate whether the original entry zone is still structurally intact.
        Uses chart_analyzer on the corresponding Binance USDT pair if available.
        Fails closed: Any error, unavailable chart data, or unparseable zone yields
        zone_valid='unknown', which NEVER permits cancellation.
        """
        sym = str(trade.get("symbol", ""))
        try:
            from core.scanners.tokocrypto_candidate_scanner import _to_binance_symbol
            import services.chart_analyzer as ca

            binance_sym = _to_binance_symbol(sym)
            result = ca.analyze_symbol(binance_sym, save_chart=False)
            if not result:
                return {"zone_valid": "unknown", "reason": "ANALYSIS_UNAVAILABLE"}

            entry_idr = float(trade.get("entry_price") or 0.0)
            if entry_idr <= 0 or math.isnan(entry_idr) or math.isinf(entry_idr):
                return {"zone_valid": "unknown", "reason": "INVALID_ENTRY_PRICE"}

            try:
                usdt_idr = float(self.client.get_ticker("USDT_IDR"))
                if usdt_idr <= 0 or math.isnan(usdt_idr) or math.isinf(usdt_idr):
                    return {"zone_valid": "unknown", "reason": "INVALID_USDT_RATE"}
            except Exception as exc:
                return {"zone_valid": "unknown", "reason": f"USDT_RATE_FETCH_FAILED: {exc}"}

            entry_usd = entry_idr / usdt_idr
            for zone in result.get("support_zones", []):
                try:
                    low, high = float(zone.get("low", 0)), float(zone.get("high", 0))
                    if low <= entry_usd <= high * 1.003:
                        return {
                            "zone_valid": True,
                            "reason": "SUPPORT_ZONE_RETAINED",
                            "zone": {"low": low, "high": high},
                        }
                except (ValueError, TypeError):
                    continue
            return {"zone_valid": False, "reason": "ENTRY_ZONE_NOT_RETAINED"}
        except Exception as exc:
            return {"zone_valid": "unknown", "reason": f"ANALYSIS_ERROR: {exc}"}

    def _evaluate_and_cancel_stale_entry(
        self, trade: dict, detail: dict, sym: str, entry_oid: str, verbose: bool
    ) -> tuple[dict | None, dict | None]:
        """
        Evaluate if an unfilled limit buy (status=0) is stale.
        Policy:
        1. NORMAL: (< 3d or < 15%) -> No action.
        2. OLD_DISTANCE_INSUFFICIENT: (>= 3d, < 15%) -> Aged, kept for observation, setup valid.
        3. REVIEW_REQUIRED: (>= 3d, 15% <= dist < 20%) -> Flagged for review.
        4. STALE_SERIOUS: (>= 3d, 20% <= dist < cancel_pct if cancel_pct > 20%) -> Priority review.
        5. CANCEL_CANDIDATE: (>= 3d, dist >= cancel_pct, default 20.0%) -> Eligible for stale cleanup.

        If CANCEL_CANDIDATE and TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED=1:
        Attempts cancel and re-queries detail for exchange verification.
        Returns (re_queried_detail, stale_audit_meta) if cancel was executed and verified; (None, None) otherwise.
        Fail-closed: On any parsing, network, validation, or verification error, returns (None, None) without mutating state.
        """
        auto_cancel = os.environ.get("TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED", "0") == "1"
        thr = TokoStaleThresholds.from_env()

        # Parse order age from open_time or created_at
        open_time_str = trade.get("open_time") or trade.get("created_at")
        if not open_time_str:
            return None, None

        try:
            open_dt = datetime.fromisoformat(str(open_time_str).replace("Z", "+00:00"))
            if open_dt.tzinfo is None:
                open_dt = open_dt.replace(tzinfo=timezone.utc)
            age_days = (datetime.now(timezone.utc) - open_dt).total_seconds() / 86400.0
            if age_days < 0 or math.isnan(age_days) or math.isinf(age_days):
                return None, None
        except Exception:
            return None, None

        # Parse entry price
        try:
            entry_price = float(trade.get("entry_price") or detail.get("price") or 0.0)
            if entry_price <= 0 or math.isnan(entry_price) or math.isinf(entry_price):
                return None, None
        except (ValueError, TypeError):
            return None, None

        # Fetch current ticker
        try:
            cur_price = float(self.client.get_ticker(sym))
            if cur_price <= 0 or math.isnan(cur_price) or math.isinf(cur_price):
                return None, None
            dist_pct = ((cur_price - entry_price) / entry_price) * 100.0
            if math.isnan(dist_pct) or math.isinf(dist_pct):
                return None, None
        except Exception as exc:
            if verbose:
                print(f"  [{sym}] stale check: get_ticker failed: {exc}", flush=True)
            return None, None

        # Evaluate tiered classification
        stale_state = classify_tokocrypto_stale_entry(age_days, dist_pct, thr)

        if stale_state == TokoStaleState.NORMAL:
            return None, None

        if stale_state == TokoStaleState.OLD_DISTANCE_INSUFFICIENT:
            if verbose:
                print(
                    f"  [{sym}] ℹ [STALE OBSERVE] Order is old (age={age_days:.1f}d >= {thr.min_age_days:.1f}d) "
                    f"but price near entry (dist={dist_pct:+.1f}% < {thr.review_pct:.1f}%). Setup retained.",
                    flush=True,
                )
            return None, None

        if stale_state == TokoStaleState.REVIEW_REQUIRED:
            if verbose:
                print(
                    f"  [{sym}] ℹ [STALE REVIEW] Review required: age={age_days:.1f}d >= {thr.min_age_days:.1f}d, "
                    f"dist={dist_pct:+.1f}% in [{thr.review_pct:.1f}%, {thr.serious_pct:.1f}%). Setup flagged for review.",
                    flush=True,
                )
            return None, None

        if stale_state == TokoStaleState.STALE_SERIOUS:
            # High priority log because Tokocrypto slots are limited to 5
            print(
                f"  [{sym}] ⚠️ [STALE SERIOUS] Priority review (limited slots): age={age_days:.1f}d >= {thr.min_age_days:.1f}d, "
                f"dist={dist_pct:+.1f}% in [{thr.serious_pct:.1f}%, {thr.cancel_pct:.1f}%).",
                flush=True,
            )
            return None, None

        # CANCEL_CANDIDATE: age >= min_age_days and dist >= cancel_pct (default 20.0%)
        # Primary objective: free up the limited 5 Tokocrypto slots when price has runaway.
        verdict = self._validate_stale_setup(trade)
        chart_reason = verdict.get("reason", "unknown")
        zone_valid = verdict.get("zone_valid")
        print(
            f"  [{sym}] ⚠️ [STALE CANCEL CANDIDATE] Stale cleanup eligible: age={age_days:.1f}d >= {thr.min_age_days:.1f}d, "
            f"dist={dist_pct:+.1f}% >= {thr.cancel_pct:.1f}% (chart: {chart_reason}, zone_valid={zone_valid}).",
            flush=True,
        )

        stale_meta = {
            "reason": "STALE_ENTRY_CANCELED",
            "stale_policy": {
                "min_age_days": thr.min_age_days,
                "cancel_pct": thr.cancel_pct,
                "review_pct": thr.review_pct,
                "serious_pct": thr.serious_pct,
            },
            "order_age_days": round(age_days, 2),
            "price_distance_pct": round(dist_pct, 2),
            "entry_price": entry_price,
            "current_price": cur_price,
            "exchange_order_id": entry_oid,
            "chart_validation": verdict,
            "canceled_at": datetime.now(timezone.utc).isoformat(),
        }

        if not auto_cancel:
            if verbose:
                print(
                    f"  [{sym}] ℹ [STALE SHADOW] Would cleanup stale entry: age={age_days:.1f}d >= {thr.min_age_days:.1f}d, "
                    f"dist={dist_pct:+.1f}% >= {thr.cancel_pct:.1f}%. (auto-cancel disabled)",
                    flush=True,
                )
            return None, None

        # Auto-cancel enabled — verify exclusion, non-placeholder ID & production DB write readiness BEFORE any claim/cancel
        if (
            _is_excluded_trade(trade)
            or not entry_oid
            or entry_oid in ("926294631", "884072419")
            or entry_oid.upper().startswith(("SUBMITTING_", "PLACEHOLDER", "DRY_"))
        ):
            print(
                f"  [{sym}] ℹ [STALE AUTO-CANCEL BLOCKED] trade {entry_oid} is excluded or placeholder; aborting cancel.",
                flush=True,
            )
            return None, None

        try:
            db_ready, db_reason = verify_tokocrypto_write_readiness("stale_entry_auto_cancel")
        except Exception as ready_exc:
            db_ready, db_reason = False, str(ready_exc)

        if not db_ready:
            print(
                f"  [{sym}] ✗ [STALE AUTO-CANCEL BLOCKED] Production DB write readiness failed "
                f"({db_reason}); aborting exchange cancel_order to prevent unpersisted cancellation.",
                flush=True,
            )
            return None, None

        owner_id = self._get_cancel_owner_id()
        try:
            claim_res = claim_tokocrypto_stale_entry_cancel(
                entry_oid,
                owner=owner_id,
                lease_ttl_sec=self._CANCEL_LEASE_TTL_SEC,
            )
        except Exception as claim_exc:
            print(
                f"  [{sym}] ✗ [STALE AUTO-CANCEL BLOCKED] claim RPC raised ({type(claim_exc).__name__}); aborting cancel.",
                flush=True,
            )
            return None, None

        claim_status = str((claim_res or {}).get("status") or "UNKNOWN").strip().upper()
        claim_oid = str((claim_res or {}).get("entry_order_id") or "").strip() if isinstance(claim_res, dict) else ""
        raw_tok = (claim_res or {}).get("cancel_token") if isinstance(claim_res, dict) else None
        cancel_token = raw_tok.strip() if isinstance(raw_tok, str) else ""

        if claim_status != "CLAIMED" or claim_oid != entry_oid or not cancel_token:
            reason = (claim_res or {}).get("reason", "") if isinstance(claim_res, dict) else ""
            print(
                f"  [{sym}] ℹ [STALE AUTO-CANCEL SKIPPED] lease claim not acquired "
                f"(status={claim_status}, reason={reason}); zero exchange cancel sent.",
                flush=True,
            )
            return None, None

        filled_trade = self._verify_cancel_and_finalize_lease(
            trade=trade,
            sym=sym,
            entry_oid=entry_oid,
            cancel_token=cancel_token,
            stale_meta=stale_meta,
            need_exchange_cancel=True,
            pre_verified_detail=None,
            verbose=verbose,
        )
        return {"_lease_handled": True, "filled_trade": filled_trade}, stale_meta

    def _validate_post_cancel_detail(self, sym: str, post_detail: Any) -> bool:
        """Strictly validate post-cancel order detail structure before lease finalization."""
        if not isinstance(post_detail, dict):
            print(f"  [{sym}] ✗ post-cancel detail not a dict; retaining lease/slot.", flush=True)
            return False
        if "status" not in post_detail or post_detail.get("status") is None:
            print(f"  [{sym}] ✗ post-cancel detail missing status; retaining lease/slot.", flush=True)
            return False
        if _parse_int_status(post_detail.get("status")) is None:
            print(f"  [{sym}] ✗ post-cancel detail invalid status format; retaining lease/slot.", flush=True)
            return False
        if "executedQty" not in post_detail or post_detail.get("executedQty") is None:
            print(f"  [{sym}] ✗ post-cancel detail missing executedQty; retaining lease/slot.", flush=True)
            return False
        if _parse_nonneg_decimal(post_detail.get("executedQty")) is None:
            print(f"  [{sym}] ✗ post-cancel detail invalid executedQty; retaining lease/slot.", flush=True)
            return False
        return True

    def _verify_cancel_and_finalize_lease(
        self,
        *,
        trade: dict,
        sym: str,
        entry_oid: str,
        cancel_token: str,
        stale_meta: dict | None,
        need_exchange_cancel: bool,
        pre_verified_detail: dict | None,
        verbose: bool,
    ) -> dict | None:
        """
        Execute verified lease cancel + token-fenced finalization without EVER logging
        or exposing `cancel_token`. Returns updated `trade` dict ONLY when finalization
        commits `FILLED + OCO_NOT_ATTEMPTED` so Phase B can protect the position.
        """
        post_detail = pre_verified_detail
        if need_exchange_cancel:
            try:
                ver_res = verify_tokocrypto_stale_entry_cancel(
                    entry_oid,
                    cancel_token=cancel_token,
                    min_remaining_sec=self._CANCEL_MIN_REMAINING_SEC,
                )
            except Exception as ver_exc:
                print(
                    f"  [{sym}] ✗ [CANCEL LEASE VERIFY FAILED] ({type(ver_exc).__name__}); aborting exchange cancel.",
                    flush=True,
                )
                return None

            ver_status = str((ver_res or {}).get("status") or "UNKNOWN").strip().upper()
            ver_valid = (ver_res or {}).get("valid") is True if isinstance(ver_res, dict) else False
            ver_oid = str((ver_res or {}).get("entry_order_id") or "").strip() if isinstance(ver_res, dict) else ""

            if ver_status != "VALID" or not ver_valid or ver_oid != entry_oid:
                ver_reason = (ver_res or {}).get("reason", "") if isinstance(ver_res, dict) else ""
                print(
                    f"  [{sym}] ✗ [CANCEL LEASE NOT VALID] (status={ver_status}, reason={ver_reason}); "
                    "aborting exchange cancel_order.",
                    flush=True,
                )
                return None

            print(
                f"  [{sym}] ⚠️ Initiating lease-verified stale entry cancel on exchange...",
                flush=True,
            )
            try:
                self.executor.cancel_order(sym, entry_oid, trade=trade)
            except Exception as exc:
                print(f"  [{sym}] ✗ cancel_order failed with exception: {exc}", flush=True)

            try:
                post_detail = self.client.get_order_detail(sym, entry_oid)
            except TokocryptoError as det_err:
                err_s = str(det_err)
                if "-2013" in err_s or "order does not exist" in err_s.lower():
                    now_iso = datetime.now(timezone.utc).isoformat()
                    meta = (
                        dict(trade.get("raw_entry_order") or {})
                        if isinstance(trade.get("raw_entry_order"), dict)
                        else {}
                    )
                    meta["requires_manual_review"] = True
                    meta["phase_a_reconciliation"] = {
                        "status": "RECONCILIATION_REQUIRED",
                        "reason": "ENTRY_ORDER_NOT_FOUND_AFTER_CANCEL",
                        "checked_at": now_iso,
                    }
                    try:
                        finalize_tokocrypto_stale_entry_cancel(
                            entry_oid,
                            cancel_token=cancel_token,
                            target_entry_status="RECONCILIATION_REQUIRED",
                            target_exit_status="OPEN",
                            target_oco_state="RECONCILIATION_REQUIRED",
                            exit_reason="ENTRY_ORDER_NOT_FOUND_AFTER_CANCEL",
                            raw_entry_order=meta,
                        )
                    except Exception:
                        pass
                    _send_toko_telegram(
                        f"🚨 ENTRY ORDER NOT FOUND AFTER CANCEL (-2013): {sym} (orderId={entry_oid}) -> RECONCILIATION_REQUIRED"
                    )
                    return None
                print(
                    f"  [{sym}] ✗ post-cancel verification failed: {det_err}; retaining lease/slot.",
                    flush=True,
                )
                return None
            except Exception as det_exc:
                print(
                    f"  [{sym}] ✗ post-cancel verification failed ({type(det_exc).__name__}); retaining lease/slot.",
                    flush=True,
                )
                return None

        if not self._validate_post_cancel_detail(sym, post_detail):
            return None

        resolved = self._resolve_phase_a_target(
            trade,
            post_detail,
            sym,
            entry_oid,
            is_stale_cancel=(stale_meta is not None),
            stale_meta=stale_meta,
            for_cancel_finalize=True,
        )
        action = resolved.get("action")
        if action in ("KEEP_LEASE_PENDING", "TRANSIENT_SKIP", "STALE_OBSERVATION", "NO_OP_WORKING"):
            if verbose:
                print(
                    f"  [{sym}] cancel lease retained pending definitive terminal state (action={action}).",
                    flush=True,
                )
            return None

        rpc_kwargs = resolved["rpc_kwargs"]
        try:
            fin_res = finalize_tokocrypto_stale_entry_cancel(
                entry_oid,
                cancel_token=cancel_token,
                **rpc_kwargs,
            )
        except Exception as fin_exc:
            fin_res = {"status": "ERROR", "reason": type(fin_exc).__name__}

        fin_status = str((fin_res or {}).get("status") or "UNKNOWN").strip().upper()
        fin_reason = (fin_res or {}).get("reason", "") if isinstance(fin_res, dict) else ""
        fin_oid = str((fin_res or {}).get("entry_order_id") or "").strip() if isinstance(fin_res, dict) else ""

        if fin_status != "FINALIZED" or fin_oid != entry_oid:
            print(
                f"  🚨 [{sym}] finalize_tokocrypto_stale_entry_cancel did not commit "
                f"(status={fin_status}, reason={fin_reason}); retaining slot fail-closed.",
                flush=True,
            )
            if fin_status in ("UNKNOWN", "ERROR", "INVALID_STATE"):
                _send_toko_telegram(
                    f"🚨 STALE CANCEL FINALIZE {fin_status}: {sym} (orderId={entry_oid}, reason={str(fin_reason)[:120]})"
                )
            return None

        alert_kind = resolved.get("alert_kind")
        if alert_kind == "ZERO_FILL_TERMINAL":
            terminal_name = resolved["terminal_name"]
            exit_reason = resolved["exit_reason"]
            release_entry_submission(sym)
            _send_toko_telegram(
                f"ℹ️ Entry {terminal_name}: {sym}  orderId={entry_oid}  "
                f"(0 fill, slot released, reason={exit_reason})"
            )
            if verbose:
                print(
                    f"  [{sym}] entry {terminal_name} (0 fill) — finalized via cancel lease."
                )
            return None

        if alert_kind == "FILLED_OK":
            updated_trade = {
                **trade,
                **resolved["trade_updates"],
                "entry_cancel_token": None,
                "entry_cancel_owner": None,
                "entry_cancel_claimed_at": None,
                "entry_cancel_ttl_sec": None,
                "entry_cancel_expires_at": None,
            }
            _send_toko_telegram(
                f"✅ Entry FILLED (during cancel race): {sym}  qty={resolved['fill_qty']}  "
                f"fill_price={resolved['fill_price']:,.0f} IDR"
            )
            return updated_trade

        if alert_kind == "TERMINAL_PARTIAL_FILL":
            _send_toko_telegram(
                f"⚠️ Entry {resolved['terminal_name']} after PARTIAL FILL: {sym}  "
                f"exec_qty={resolved['fill_qty']} -> RECONCILIATION_REQUIRED"
            )
            return None

        if alert_kind == "PARTIAL_WORKING":
            _send_toko_telegram(
                f"⚠️ Entry PARTIAL FILL (Working): {sym}  qty={resolved['fill_qty']}  "
                f"fill_price={resolved['fill_price']:,.0f} IDR"
            )
            return None

        _send_toko_telegram(
            f"⚠️ Entry cancel finalized to RECONCILIATION_REQUIRED: {sym} (orderId={entry_oid})"
        )
        return None

    def _reclaim_and_resolve_pending_cancel(
        self, trade: dict, sym: str, entry_oid: str, verbose: bool
    ) -> dict | None:
        """
        Handle a row observed in `entry_status == 'ENTRY_CANCEL_PENDING'`:
        1. Attempt atomic `reclaim_tokocrypto_stale_entry_cancel` (succeeds ONLY if lease expired).
        2. If `LEASE_ACTIVE`, leave active owner undisturbed.
        3. If `RECLAIMED` (new rotated token), inspect exchange order detail first:
           - If already terminal / filled / partial on exchange, finalize directly WITHOUT re-canceling.
           - If still working unfilled (`status == 0` and `executedQty == 0`), verify lease (`VALID`)
             then cancel + re-query + finalize.
        """
        if (
            _is_excluded_trade(trade)
            or not entry_oid
            or entry_oid in ("926294631", "884072419")
            or entry_oid.upper().startswith(("SUBMITTING_", "PLACEHOLDER", "DRY_"))
        ):
            return None

        cur_oco_raw = str(trade.get("oco_state") or "").strip()
        if (
            cur_oco_raw
            or str(trade.get("b_order_list_id") or "").strip()
            or str(trade.get("tp_order_id") or "").strip()
            or str(trade.get("sl_order_id") or "").strip()
            or str(trade.get("oco_claim_token") or "").strip()
        ):
            print(
                f"  ✗ [{sym}] ENTRY_CANCEL_PENDING row {entry_oid} has conflicting OCO state; failing closed.",
                flush=True,
            )
            return None

        try:
            db_ready, db_reason = verify_tokocrypto_write_readiness("stale_entry_cancel_reclaim")
        except Exception as ready_exc:
            db_ready, db_reason = False, str(ready_exc)
        if not db_ready:
            if verbose:
                print(
                    f"  [{sym}] ENTRY_CANCEL_PENDING reclaim blocked by DB write guard ({db_reason}).",
                    flush=True,
                )
            return None

        owner_id = self._get_cancel_owner_id()
        try:
            rec_res = reclaim_tokocrypto_stale_entry_cancel(
                entry_oid,
                new_owner=owner_id,
                new_lease_ttl_sec=self._CANCEL_LEASE_TTL_SEC,
            )
        except Exception as rec_exc:
            print(
                f"  [{sym}] ✗ reclaim_tokocrypto_stale_entry_cancel raised ({type(rec_exc).__name__}); skipping.",
                flush=True,
            )
            return None

        rec_status = str((rec_res or {}).get("status") or "UNKNOWN").strip().upper()
        rec_oid = str((rec_res or {}).get("entry_order_id") or "").strip() if isinstance(rec_res, dict) else ""
        raw_tok = (rec_res or {}).get("cancel_token") if isinstance(rec_res, dict) else None
        cancel_token = raw_tok.strip() if isinstance(raw_tok, str) else ""

        if rec_status == "LEASE_ACTIVE":
            if verbose:
                print(
                    f"  [{sym}] ENTRY_CANCEL_PENDING lease still active; skipping without interference.",
                    flush=True,
                )
            return None

        if rec_status != "RECLAIMED" or rec_oid != entry_oid or not cancel_token:
            rec_reason = (rec_res or {}).get("reason", "") if isinstance(rec_res, dict) else ""
            print(
                f"  [{sym}] ✗ ENTRY_CANCEL_PENDING reclaim did not succeed "
                f"(status={rec_status}, reason={rec_reason}); zero exchange actions taken.",
                flush=True,
            )
            return None

        # Lease reclaimed with rotated token: inspect exchange state BEFORE deciding whether to cancel
        try:
            obs_detail = self.client.get_order_detail(sym, entry_oid)
        except TokocryptoError as det_err:
            err_s = str(det_err)
            if "-2013" in err_s or "order does not exist" in err_s.lower():
                now_iso = datetime.now(timezone.utc).isoformat()
                meta = (
                    dict(trade.get("raw_entry_order") or {})
                    if isinstance(trade.get("raw_entry_order"), dict)
                    else {}
                )
                meta["requires_manual_review"] = True
                meta["phase_a_reconciliation"] = {
                    "status": "RECONCILIATION_REQUIRED",
                    "reason": "ENTRY_ORDER_NOT_FOUND_ON_RECLAIM",
                    "checked_at": now_iso,
                }
                try:
                    finalize_tokocrypto_stale_entry_cancel(
                        entry_oid,
                        cancel_token=cancel_token,
                        target_entry_status="RECONCILIATION_REQUIRED",
                        target_exit_status="OPEN",
                        target_oco_state="RECONCILIATION_REQUIRED",
                        exit_reason="ENTRY_ORDER_NOT_FOUND_ON_RECLAIM",
                        raw_entry_order=meta,
                    )
                except Exception:
                    pass
                _send_toko_telegram(
                    f"🚨 ENTRY ORDER NOT FOUND ON RECLAIM (-2013): {sym} (orderId={entry_oid}) -> RECONCILIATION_REQUIRED"
                )
                return None
            print(
                f"  [{sym}] ✗ reclaim get_order_detail failed: {det_err}; retaining reclaimed lease.",
                flush=True,
            )
            return None
        except Exception as det_exc:
            print(
                f"  [{sym}] ✗ reclaim get_order_detail failed ({type(det_exc).__name__}); retaining reclaimed lease.",
                flush=True,
            )
            return None

        if not self._validate_post_cancel_detail(sym, obs_detail):
            return None

        obs_status = _parse_int_status(obs_detail.get("status"))
        obs_exec_qty = _parse_nonneg_decimal(obs_detail.get("executedQty"))
        still_working_zero_fill = obs_status == 0 and obs_exec_qty == Decimal("0")

        reclaim_meta = {
            "reason": "STALE_ENTRY_RECLAIMED_CANCELED",
            "exchange_order_id": entry_oid,
            "reclaim_count": (rec_res or {}).get("reclaim_count"),
            "canceled_at": datetime.now(timezone.utc).isoformat(),
        }
        return self._verify_cancel_and_finalize_lease(
            trade=trade,
            sym=sym,
            entry_oid=entry_oid,
            cancel_token=cancel_token,
            stale_meta=reclaim_meta if (still_working_zero_fill or obs_status == 3) else None,
            need_exchange_cancel=still_working_zero_fill,
            pre_verified_detail=None if still_working_zero_fill else obs_detail,
            verbose=verbose,
        )

    def _extract_verified_quote_from_trades(
        self,
        sym: str,
        entry_oid: str,
        exec_qty_dec: Decimal,
        order_trades: list[dict] | None,
    ) -> Decimal | None:
        """
        Compute exact quote IDR spend from deduplicated BUY trade fills when
        sum(fill_qty) == exec_qty_dec and every fill carries positive price/quoteQty.
        Conflicting duplicate tradeIds or corrupt explicit quoteQty fail closed (None).
        """
        if not isinstance(order_trades, list) or not order_trades or exec_qty_dec <= Decimal("0"):
            return None
        norm_sym = str(sym or "").strip().upper()
        norm_oid = str(entry_oid or "").strip()
        seen_fills: dict[str, tuple[Decimal, Decimal, Decimal | None]] = {}
        qty_sum = Decimal("0")
        quote_sum = Decimal("0")
        for raw_fill in order_trades:
            if not isinstance(raw_fill, dict):
                return None
            try:
                fill = _normalize_fill_input(raw_fill)
            except Exception:
                return None
            f_oid = str(fill.get("order_id") or raw_fill.get("orderId") or "").strip()
            if f_oid != norm_oid:
                continue
            f_sym = str(fill.get("symbol") or raw_fill.get("symbol") or "").strip().upper()
            if f_sym and norm_sym and f_sym != norm_sym:
                return None
            if fill.get("is_buyer") is not True:
                return None
            tid = str(fill.get("trade_id") or raw_fill.get("tradeId") or raw_fill.get("id") or "").strip()
            if not tid:
                return None
            q_val = _parse_nonneg_decimal(fill.get("qty_str") or raw_fill.get("qty"))
            if q_val is None or q_val <= Decimal("0"):
                return None
            p_val = _parse_nonneg_decimal(fill.get("price_str") or raw_fill.get("price"))
            has_explicit_quote = ("quoteQty" in raw_fill and raw_fill.get("quoteQty") is not None) or (
                "executedQuoteQty" in raw_fill and raw_fill.get("executedQuoteQty") is not None
            )
            raw_quote = (
                raw_fill.get("quoteQty")
                if raw_fill.get("quoteQty") is not None
                else raw_fill.get("executedQuoteQty")
            )
            if has_explicit_quote:
                q_idr = _parse_nonneg_decimal(raw_quote)
                if q_idr is None or q_idr <= Decimal("0"):
                    return None
            else:
                if p_val is None or p_val <= Decimal("0"):
                    return None
                q_idr = q_val * p_val
            if tid in seen_fills:
                if seen_fills[tid] != (q_val, q_idr, p_val):
                    return None
                continue
            seen_fills[tid] = (q_val, q_idr, p_val)
            qty_sum += q_val
            quote_sum += q_idr
        if qty_sum != exec_qty_dec or quote_sum <= Decimal("0"):
            return None
        return quote_sum

    def _resolve_phase_a_target(
        self,
        trade: dict,
        detail: Any,
        sym: str,
        entry_oid: str,
        *,
        is_stale_cancel: bool = False,
        stale_meta: dict | None = None,
        for_cancel_finalize: bool = False,
    ) -> dict:
        """
        Deterministically map an exchange order detail observation to a validated
        Phase A target state and accounting payload matching both
        `transition_tokocrypto_phase_a_entry` and `finalize_tokocrypto_stale_entry_cancel`.

        Returns a dict with `action`:
          - 'TRANSITION'          : invoke Phase A RPC with `rpc_kwargs`
          - 'NO_OP_WORKING'       : order still working unfilled (status 0/4/-2, exec_qty == 0)
          - 'KEEP_LEASE_PENDING'  : cancel lease still awaiting terminal confirmation
          - 'STALE_OBSERVATION'   : exchange observation regressed vs stored execution evidence
          - 'TRANSIENT_SKIP'      : transient exchange metadata/trade fetch error; retry next cycle
        """
        now_iso = datetime.now(timezone.utc).isoformat()
        base_raw_meta = (
            dict(trade.get("raw_entry_order") or {})
            if isinstance(trade.get("raw_entry_order"), dict)
            else {}
        )

        def _escalate_reconciliation(
            reason_code: str,
            detail_msg: str,
            *,
            exec_qty_val: Decimal | None = None,
            exec_quote_val: Decimal | None = None,
            fill_price_val: Decimal | None = None,
            fill_time_val: int | None = None,
            step_val: Decimal | None = None,
            exit_reason_val: str | None = None,
        ) -> dict:
            meta = dict(base_raw_meta)
            meta["requires_manual_review"] = True
            meta["phase_a_reconciliation"] = {
                "status": "RECONCILIATION_REQUIRED",
                "reason": reason_code,
                "detail": detail_msg,
                "checked_at": now_iso,
            }
            return {
                "action": "TRANSITION",
                "rpc_kwargs": {
                    "target_entry_status": "RECONCILIATION_REQUIRED",
                    "target_exit_status": "OPEN",
                    "target_oco_state": "RECONCILIATION_REQUIRED",
                    "executed_qty": exec_qty_val,
                    "executed_quote_idr": exec_quote_val,
                    "entry_fill_price": fill_price_val,
                    "entry_fill_time": fill_time_val,
                    "step_size": step_val,
                    "fee_verified": False,
                    "exchange_verified_zero_fill": False,
                    "exit_reason": exit_reason_val,
                    "raw_entry_order": meta,
                    "raw_exit_detail": None,
                },
                "trade_updates": {},
                "alert_kind": "RECONCILIATION_REQUIRED",
                "alert_reason": f"{reason_code}: {detail_msg}",
            }

        if not isinstance(detail, dict):
            return _escalate_reconciliation("MALFORMED_ORDER_DETAIL", "Order detail is not a dict")

        d_status = _parse_int_status(detail.get("status"))
        has_exec_key = "executedQty" in detail and detail.get("executedQty") is not None
        exec_qty_dec = _parse_nonneg_decimal(detail.get("executedQty")) if has_exec_key else None

        if d_status is None or exec_qty_dec is None:
            return _escalate_reconciliation(
                "AMBIGUOUS_ORDER_DETAIL",
                f"Missing or invalid status={detail.get('status')!r} / executedQty={detail.get('executedQty')!r}",
            )

        stored_entry_st = str(trade.get("entry_status") or "").strip().upper()
        stored_exec_qty = _parse_nonneg_decimal(trade.get("entry_executed_qty"))
        stored_exec_quote = _parse_nonneg_decimal(trade.get("entry_executed_quote_idr"))
        stored_fill_price = _parse_nonneg_decimal(trade.get("entry_fill_price"))
        has_stored_fill_evidence = (
            stored_entry_st == "PARTIALLY_FILLED"
            or (stored_exec_qty is not None and stored_exec_qty > Decimal("0"))
            or (stored_exec_quote is not None and stored_exec_quote > Decimal("0"))
            or trade.get("entry_fill_price") is not None
            or trade.get("entry_fill_time") is not None
        )

        # Legacy PARTIALLY_FILLED row with NULL entry_executed_qty must escalate per SQL L1369
        if stored_entry_st == "PARTIALLY_FILLED" and trade.get("entry_executed_qty") is None:
            return _escalate_reconciliation(
                "LEGACY_PARTIAL_FILL_REQUIRES_RECONCILIATION",
                "Legacy PARTIALLY_FILLED row lacks entry_executed_qty baseline",
            )

        # Monotonicity guard: exchange executedQty must never regress below stored entry_executed_qty
        if stored_exec_qty is not None and exec_qty_dec < stored_exec_qty:
            return {
                "action": "STALE_OBSERVATION",
                "reason": f"EXECUTED_QTY_REGRESSION ({exec_qty_dec} < {stored_exec_qty})",
            }

        # Working unfilled order (NEW=0, PENDING_CANCEL=4, SYSTEM_PROCESSING=-2) with 0 fill
        if d_status in (-2, 0, 4) and exec_qty_dec == Decimal("0"):
            if has_stored_fill_evidence:
                return {
                    "action": "STALE_OBSERVATION",
                    "reason": "ZERO_EXEC_QTY_ON_PARTIALLY_FILLED_ROW",
                }
            return {
                "action": "KEEP_LEASE_PENDING" if for_cancel_finalize else "NO_OP_WORKING"
            }

        # Terminal zero-fill: CANCELED (3), REJECTED (5), EXPIRED (6) with verified executedQty == 0
        if d_status in (3, 5, 6) and exec_qty_dec == Decimal("0"):
            if has_stored_fill_evidence:
                return _escalate_reconciliation(
                    "CONTRADICTORY_ZERO_FILL_TERMINAL",
                    f"Exchange reported status={d_status} with executedQty=0 despite stored fill evidence",
                )
            for qk in ("executedQuoteQty", "cummulativeQuoteQty", "cumQuote"):
                if detail.get(qk) is not None:
                    qd = _parse_nonneg_decimal(detail.get(qk))
                    if qd is None or qd > Decimal("0"):
                        return _escalate_reconciliation(
                            "CONTRADICTORY_ZERO_FILL_QUOTE",
                            f"Exchange reported executedQty=0 with {qk}={detail.get(qk)!r}",
                        )
            status_names = {3: "CANCELED", 5: "REJECTED", 6: "EXPIRED"}
            terminal_name = status_names[d_status]
            if is_stale_cancel and stale_meta:
                age_val = stale_meta.get("order_age_days")
                dist_val = stale_meta.get("price_distance_pct")
                if isinstance(age_val, (int, float)) and isinstance(dist_val, (int, float)):
                    exit_reason = f"STALE_ENTRY_CANCELED (age={age_val}d, dist={dist_val:+}%)"
                else:
                    base_r = str(stale_meta.get("reason") or "STALE_ENTRY_RECLAIMED_CANCELED")
                    rc = stale_meta.get("reclaim_count")
                    exit_reason = f"{base_r} (reclaim_count={rc})" if rc is not None else base_r
                existing_exit_raw = (
                    dict(trade.get("raw_exit_detail"))
                    if isinstance(trade.get("raw_exit_detail"), dict)
                    else {}
                )
                raw_exit_detail: dict | None = {**existing_exit_raw, **stale_meta}
            else:
                exit_reason = f"ENTRY_{terminal_name}"
                raw_exit_detail = dict(detail)
            return {
                "action": "TRANSITION",
                "rpc_kwargs": {
                    "target_entry_status": terminal_name,
                    "target_exit_status": terminal_name,
                    "target_oco_state": "",
                    "executed_qty": Decimal("0"),
                    "executed_quote_idr": Decimal("0"),
                    "entry_fill_price": None,
                    "entry_fill_time": None,
                    "step_size": None,
                    "fee_verified": False,
                    "exchange_verified_zero_fill": True,
                    "exit_reason": exit_reason,
                    "raw_entry_order": None,
                    "raw_exit_detail": raw_exit_detail,
                },
                "trade_updates": {},
                "alert_kind": "ZERO_FILL_TERMINAL",
                "terminal_name": terminal_name,
                "exit_reason": exit_reason,
            }

        # Any other status with executedQty == 0 (e.g. status=2 FILLED or status=1 PARTIALLY_FILLED with 0 qty!)
        if exec_qty_dec <= Decimal("0"):
            return _escalate_reconciliation(
                "CONTRADICTORY_ZERO_QTY_ON_FILLED_STATUS",
                f"Exchange reported status={d_status} with executedQty={exec_qty_dec}",
            )

        # Positive execution (exec_qty_dec > 0): fetch symbol step_size & trades
        try:
            sym_info = self.client.get_symbol(sym)
        except TokocryptoMalformedResponseError:
            return _escalate_reconciliation("MALFORMED_SYMBOL_INFO", f"Malformed symbol metadata for {sym}")
        except TokocryptoError as sym_err:
            return {"action": "TRANSIENT_SKIP", "reason": str(sym_err)}
        except Exception as sym_exc:
            return _escalate_reconciliation("SYMBOL_INFO_ERROR", str(sym_exc))

        step_dec = _parse_nonneg_decimal(getattr(sym_info, "step_size", None)) if sym_info is not None else None
        if step_dec is None or step_dec <= Decimal("0"):
            return _escalate_reconciliation(
                "INVALID_STEP_SIZE", f"Missing or non-positive step_size for {sym}"
            )

        orig_qty_dec = _parse_nonneg_decimal(trade.get("entry_qty"))
        if orig_qty_dec is not None and orig_qty_dec > Decimal("0") and exec_qty_dec > orig_qty_dec:
            return _escalate_reconciliation(
                "EXEC_QTY_EXCEEDS_ORIG_QTY",
                f"Exchange executedQty={exec_qty_dec} exceeds stored entry_qty={orig_qty_dec}",
            )

        fill_time_ms, fill_time_reason = extract_exchange_entry_time_ms(detail)
        valid_fill_time: int | None = fill_time_ms if fill_time_ms > 0 else None

        # Strictly require exchange executedPrice > 0 (never guess fill price from limit price alone,
        # unless verified trade fills below prove exact execution quote & VWAP)
        exec_price_dec = _parse_nonneg_decimal(detail.get("executedPrice"))
        if exec_price_dec is not None and exec_price_dec <= Decimal("0"):
            exec_price_dec = None

        explicit_quote_dec: Decimal | None = None
        quote_corrupt = False
        for qk in ("executedQuoteQty", "cummulativeQuoteQty", "cumQuote"):
            if detail.get(qk) is not None:
                parsed_q = _parse_nonneg_decimal(detail.get(qk))
                if parsed_q is None or parsed_q <= Decimal("0"):
                    quote_corrupt = True
                else:
                    explicit_quote_dec = parsed_q
                break

        if quote_corrupt:
            return _escalate_reconciliation(
                "INVALID_EXECUTED_QUOTE_QTY",
                "Exchange returned non-positive or malformed executedQuoteQty for positive fill",
            )

        # Fetch order_trades when needed for quote derivation or full-fill fee verification
        order_trades: list[dict] | None = None
        need_trades = (explicit_quote_dec is None) or (d_status == 2) or (
            d_status in (3, 5, 6)
            and orig_qty_dec is not None
            and orig_qty_dec > Decimal("0")
            and (orig_qty_dec - exec_qty_dec) < step_dec
        )
        if need_trades:
            try:
                order_trades = self.client.get_order_trades(sym, order_id=entry_oid)
            except TokocryptoMalformedResponseError:
                order_trades = None
            except TokocryptoError as tr_err:
                return {"action": "TRANSIENT_SKIP", "reason": str(tr_err)}
            except Exception:
                order_trades = None

        explicit_exec_price_dec = exec_price_dec
        trades_quote_dec = self._extract_verified_quote_from_trades(
            sym, entry_oid, exec_qty_dec, order_trades
        )
        exec_quote_dec = explicit_quote_dec or trades_quote_dec
        if exec_quote_dec is None and exec_price_dec is not None and exec_price_dec > Decimal("0"):
            exec_quote_dec = exec_qty_dec * exec_price_dec

        with localcontext() as _vwap_ctx:
            _vwap_ctx.prec = 50
            if exec_price_dec is None and exec_quote_dec is not None and exec_quote_dec > Decimal("0"):
                derived_px = (exec_quote_dec / exec_qty_dec).quantize(Decimal("0.0000000001"))
                if derived_px > Decimal("0"):
                    exec_price_dec = derived_px

            if exec_price_dec is not None:
                exp_scale = -exec_price_dec.as_tuple().exponent if exec_price_dec.as_tuple().exponent < 0 else 0
                if exp_scale > 10:
                    exec_price_dec = exec_price_dec.quantize(Decimal("0.0000000001"))
                if exec_price_dec <= Decimal("0") or exec_price_dec >= Decimal("100000000000000000000"):
                    exec_price_dec = None

        # Monotonicity & co-monotonicity checks against stored (entry_executed_qty, entry_executed_quote_idr)
        if stored_exec_quote is not None:
            if exec_quote_dec is not None and exec_quote_dec < stored_exec_quote:
                return {
                    "action": "STALE_OBSERVATION",
                    "reason": f"EXECUTED_QUOTE_REGRESSION ({exec_quote_dec} < {stored_exec_quote})",
                }
            if exec_quote_dec is None:
                return _escalate_reconciliation(
                    "MISSING_PAIRED_QUOTE_FOR_EXISTING_PAIR",
                    "Exchange omitted quote evidence after paired quote was already recorded",
                )
            if stored_exec_qty is not None:
                if exec_qty_dec == stored_exec_qty and exec_quote_dec != stored_exec_quote:
                    return _escalate_reconciliation(
                        "QTY_UNCHANGED_QUOTE_CHANGED",
                        f"Quote changed ({stored_exec_quote} -> {exec_quote_dec}) without qty change",
                    )
                if exec_qty_dec > stored_exec_qty and exec_quote_dec <= stored_exec_quote:
                    return _escalate_reconciliation(
                        "QTY_INCREASED_WITHOUT_QUOTE_INCREASE",
                        f"Qty advanced ({stored_exec_qty} -> {exec_qty_dec}) without quote increase",
                    )

        # Cross-check explicit order quote vs trade-fills quote & explicit VWAP consistency
        if explicit_quote_dec is not None and trades_quote_dec is not None:
            quote_tol = max(Decimal("1"), explicit_quote_dec * Decimal("0.0005"))
            if abs(explicit_quote_dec - trades_quote_dec) > quote_tol:
                return _escalate_reconciliation(
                    "QUOTE_MISMATCH_ORDER_VS_TRADES",
                    f"Order executedQuoteQty={explicit_quote_dec} disagrees with verified trade fills quote={trades_quote_dec}",
                )

        if (
            explicit_exec_price_dec is not None
            and explicit_exec_price_dec > Decimal("0")
            and exec_quote_dec is not None
            and exec_quote_dec > Decimal("0")
            and (explicit_quote_dec is not None or trades_quote_dec is not None)
        ):
            with localcontext() as _imp_ctx:
                _imp_ctx.prec = 50
                implied_px = exec_quote_dec / exec_qty_dec
                tick_tol = _parse_nonneg_decimal(getattr(sym_info, "tick_size", None)) or Decimal("1")
                px_tol = max(Decimal("2") * tick_tol, implied_px * Decimal("0.005"), Decimal("1"))
                px_mismatch = abs(explicit_exec_price_dec - implied_px) > px_tol
            if px_mismatch:
                return _escalate_reconciliation(
                    "EXEC_PRICE_QUOTE_INCONSISTENT",
                    f"Order executedPrice={explicit_exec_price_dec} disagrees with implied VWAP={implied_px} (quote={exec_quote_dec} / qty={exec_qty_dec})",
                )

        # Preserve stored fill price when neither qty nor quote advanced (SQL L1244 / L2290)
        if (
            stored_fill_price is not None
            and stored_exec_qty is not None
            and exec_qty_dec == stored_exec_qty
            and exec_quote_dec == stored_exec_quote
        ):
            exec_price_dec = stored_fill_price

        # Safe evidence tuple for RECONCILIATION_REQUIRED escalation (only pass when SQL pairing rules hold)
        recon_qty = exec_qty_dec if exec_price_dec is not None else None
        recon_quote = exec_quote_dec if recon_qty is not None else None
        recon_px = exec_price_dec if recon_qty is not None else None
        if stored_fill_price is not None and recon_px is None:
            recon_qty = None
            recon_quote = None

        if orig_qty_dec is None or orig_qty_dec <= Decimal("0"):
            return _escalate_reconciliation(
                "MISSING_ORIG_ENTRY_QTY",
                "Stored row lacks positive entry_qty required for contract verification",
                exec_qty_val=recon_qty,
                exec_quote_val=recon_quote,
                fill_price_val=recon_px,
                fill_time_val=valid_fill_time,
                step_val=step_dec,
            )

        rem_qty_dec = orig_qty_dec - exec_qty_dec
        is_full_qty = rem_qty_dec < step_dec
        is_partial_qty = rem_qty_dec >= step_dec

        # Subcase A: Full fill (d_status == 2, or terminal d_status in 3/5/6 within 1 step_size of entry_qty)
        if d_status == 2 or (d_status in (3, 5, 6) and is_full_qty):
            if not is_full_qty or exec_quote_dec is None or exec_price_dec is None:
                return _escalate_reconciliation(
                    "INCOMPLETE_OR_MISMATCHED_FILLED_EVIDENCE",
                    f"status={d_status} exec_qty={exec_qty_dec} orig_qty={orig_qty_dec} quote={exec_quote_dec} px={exec_price_dec}",
                    exec_qty_val=recon_qty,
                    exec_quote_val=recon_quote,
                    fill_price_val=recon_px,
                    fill_time_val=valid_fill_time,
                    step_val=step_dec,
                )

            if fill_time_ms <= 0:
                meta = dict(base_raw_meta)
                meta["requires_manual_review"] = True
                meta["entry_timestamp_reconciliation"] = {
                    "status": "RECONCILIATION_REQUIRED",
                    "reason": fill_time_reason,
                    "checked_at": now_iso,
                }
                return {
                    "action": "TRANSITION",
                    "rpc_kwargs": {
                        "target_entry_status": "FILLED",
                        "target_exit_status": "OPEN",
                        "target_oco_state": "RECONCILIATION_REQUIRED",
                        "executed_qty": exec_qty_dec,
                        "executed_quote_idr": exec_quote_dec,
                        "entry_fill_price": exec_price_dec,
                        "entry_fill_time": None,
                        "step_size": step_dec,
                        "fee_verified": False,
                        "exchange_verified_zero_fill": False,
                        "exit_reason": None,
                        "raw_entry_order": meta,
                        "raw_exit_detail": None,
                    },
                    "trade_updates": {},
                    "alert_kind": "FILLED_MISSING_TIMESTAMP",
                    "fill_time_reason": fill_time_reason,
                    "fill_qty": float(exec_qty_dec),
                    "fill_price": float(exec_price_dec),
                }

            base_asset = _extract_base_asset(sym, sym_info)
            recon = (
                reconcile_buy_net_base_quantity(
                    symbol=sym,
                    entry_order_id=entry_oid,
                    base_asset=base_asset,
                    order_detail=detail,
                    order_trades=order_trades,
                    step_size=step_dec,
                    assume_commission_excludes_cfx=False,
                )
                if isinstance(order_trades, list)
                else None
            )
            fee_ok = (
                isinstance(recon, dict)
                and recon.get("verified") is True
                and recon.get("status") in ("PROVEN_BASE", "PROVEN_NON_BASE")
                and _parse_nonneg_decimal(recon.get("net_qty")) is not None
                and Decimal(str(recon["net_qty"])) > Decimal("0")
            )
            if fee_ok and recon is not None:
                return {
                    "action": "TRANSITION",
                    "rpc_kwargs": {
                        "target_entry_status": "FILLED",
                        "target_exit_status": "OPEN",
                        "target_oco_state": "OCO_NOT_ATTEMPTED",
                        "executed_qty": exec_qty_dec,
                        "executed_quote_idr": exec_quote_dec,
                        "entry_fill_price": exec_price_dec,
                        "entry_fill_time": fill_time_ms,
                        "step_size": step_dec,
                        "fee_verified": True,
                        "exchange_verified_zero_fill": False,
                        "exit_reason": None,
                        "raw_entry_order": None,
                        "raw_exit_detail": None,
                    },
                    "trade_updates": {
                        "entry_executed_qty": str(exec_qty_dec),
                        "entry_executed_quote_idr": str(exec_quote_dec),
                        "entry_fill_price": float(exec_price_dec),
                        "entry_fill_time": fill_time_ms,
                        "entry_status": "FILLED",
                        "oco_state": "OCO_NOT_ATTEMPTED",
                        "verified_net_qty": str(recon["net_qty"]),
                        "reconciliation_status": recon["status"],
                        "reconciliation_verified": True,
                    },
                    "alert_kind": "FILLED_OK",
                    "fill_qty": float(exec_qty_dec),
                    "fill_price": float(exec_price_dec),
                }

            recon_status = (
                str(recon.get("status") or "UNVERIFIED_COMMISSION")
                if isinstance(recon, dict)
                else "UNVERIFIED_COMMISSION"
            )
            recon_reason = (
                str(recon.get("reason") or "FEE_EVIDENCE_UNAVAILABLE")
                if isinstance(recon, dict)
                else "FEE_EVIDENCE_UNAVAILABLE"
            )
            meta = dict(base_raw_meta)
            meta["requires_manual_review"] = True
            meta["commission_reconciliation"] = {
                "status": recon_status,
                "reason": recon_reason,
                "checked_at": now_iso,
            }
            return {
                "action": "TRANSITION",
                "rpc_kwargs": {
                    "target_entry_status": "FILLED",
                    "target_exit_status": "OPEN",
                    "target_oco_state": "RECONCILIATION_REQUIRED",
                    "executed_qty": exec_qty_dec,
                    "executed_quote_idr": exec_quote_dec,
                    "entry_fill_price": exec_price_dec,
                    "entry_fill_time": fill_time_ms,
                    "step_size": step_dec,
                    "fee_verified": False,
                    "exchange_verified_zero_fill": False,
                    "exit_reason": None,
                    "raw_entry_order": meta,
                    "raw_exit_detail": None,
                },
                "trade_updates": {},
                "alert_kind": "FILLED_UNVERIFIED_FEE",
                "fill_qty": float(exec_qty_dec),
                "fill_price": float(exec_price_dec),
                "recon_status": recon_status,
            }

        # Subcase B: Terminal partial fill (CANCELED/REJECTED/EXPIRED with 0 < exec_qty < entry_qty - step_size)
        if d_status in (3, 5, 6) and is_partial_qty:
            status_names = {3: "CANCELED", 5: "REJECTED", 6: "EXPIRED"}
            terminal_name = status_names[d_status]
            meta = dict(base_raw_meta)
            meta["requires_manual_review"] = True
            meta["terminal_partial_fill_reconciliation"] = {
                "exchange_terminal_status": terminal_name,
                "executed_qty": str(exec_qty_dec),
                "orig_entry_qty": str(orig_qty_dec),
                "executed_quote_idr": str(exec_quote_dec) if exec_quote_dec is not None else None,
                "checked_at": now_iso,
            }
            if is_stale_cancel and stale_meta:
                meta["stale_cancel_audit"] = stale_meta
            return {
                "action": "TRANSITION",
                "rpc_kwargs": {
                    "target_entry_status": "RECONCILIATION_REQUIRED",
                    "target_exit_status": "OPEN",
                    "target_oco_state": "RECONCILIATION_REQUIRED",
                    "executed_qty": recon_qty,
                    "executed_quote_idr": recon_quote,
                    "entry_fill_price": recon_px,
                    "entry_fill_time": valid_fill_time,
                    "step_size": step_dec,
                    "fee_verified": False,
                    "exchange_verified_zero_fill": False,
                    "exit_reason": f"ENTRY_{terminal_name}_PARTIAL_FILL_RECONCILIATION",
                    "raw_entry_order": meta,
                    "raw_exit_detail": None,
                },
                "trade_updates": {},
                "alert_kind": "TERMINAL_PARTIAL_FILL",
                "terminal_name": terminal_name,
                "fill_qty": float(exec_qty_dec),
                "fill_price": float(exec_price_dec or 0),
            }

        # Subcase C: Active working partial fill (d_status in 1/0/4 with 0 < exec_qty < entry_qty - step_size)
        if d_status in (-2, 0, 1, 4) and is_partial_qty:
            if fill_time_ms <= 0 or exec_quote_dec is None or exec_price_dec is None:
                return _escalate_reconciliation(
                    "PARTIAL_FILL_INCOMPLETE_EVIDENCE",
                    f"Partial fill missing timestamp ({fill_time_reason}) or quote/price",
                    exec_qty_val=recon_qty,
                    exec_quote_val=recon_quote,
                    fill_price_val=recon_px,
                    fill_time_val=valid_fill_time,
                    step_val=step_dec,
                )
            return {
                "action": "TRANSITION",
                "rpc_kwargs": {
                    "target_entry_status": "PARTIALLY_FILLED",
                    "target_exit_status": "OPEN",
                    "target_oco_state": "",
                    "executed_qty": exec_qty_dec,
                    "executed_quote_idr": exec_quote_dec,
                    "entry_fill_price": exec_price_dec,
                    "entry_fill_time": fill_time_ms,
                    "step_size": step_dec,
                    "fee_verified": False,
                    "exchange_verified_zero_fill": False,
                    "exit_reason": None,
                    "raw_entry_order": None,
                    "raw_exit_detail": None,
                },
                "trade_updates": {},
                "alert_kind": "PARTIAL_WORKING",
                "fill_qty": float(exec_qty_dec),
                "fill_price": float(exec_price_dec),
            }

        return _escalate_reconciliation(
            "UNSUPPORTED_EXCHANGE_ENTRY_OBSERVATION",
            f"status={d_status} exec_qty={exec_qty_dec} orig_qty={orig_qty_dec}",
            exec_qty_val=recon_qty,
            exec_quote_val=recon_quote,
            fill_price_val=recon_px,
            fill_time_val=valid_fill_time,
            step_val=step_dec,
        )

    def _reconcile_entry_net_qty(
        self, sym: str, entry_oid: str, detail: dict | None = None
    ) -> tuple[dict | None, str]:
        """
        Verify BUY fill and commission evidence via Decimal reconciliation before any OCO.
        Returns (recon_dict_or_none, status_tag) where status_tag is:
          - 'OK'               : verified PROVEN_BASE or PROVEN_NON_BASE with net_qty > 0
          - 'TRANSIENT_ERROR'  : exchange API / network failure (retry safely later)
          - 'UNVERIFIED'       : missing/malformed fee evidence, UNVERIFIED_COMMISSION,
                                 or UNPROVEN_FEE_OVERLAP (must halt in RECONCILIATION_REQUIRED)
        """
        try:
            sym_info = self.client.get_symbol(sym)
        except TokocryptoMalformedResponseError:
            return None, "UNVERIFIED"
        except TokocryptoError:
            return None, "TRANSIENT_ERROR"
        except Exception:
            return None, "UNVERIFIED"

        if sym_info is None:
            return None, "UNVERIFIED"

        base_asset = _extract_base_asset(sym, sym_info)
        step_size = getattr(sym_info, "step_size", None)

        if detail is None:
            try:
                detail = self.client.get_order_detail(sym, entry_oid)
            except TokocryptoMalformedResponseError:
                return None, "UNVERIFIED"
            except TokocryptoError:
                return None, "TRANSIENT_ERROR"
            except Exception:
                return None, "UNVERIFIED"

        try:
            order_trades = self.client.get_order_trades(sym, order_id=entry_oid)
        except TokocryptoMalformedResponseError:
            return None, "UNVERIFIED"
        except TokocryptoError:
            return None, "TRANSIENT_ERROR"
        except Exception:
            return None, "UNVERIFIED"

        recon = reconcile_buy_net_base_quantity(
            symbol=sym,
            entry_order_id=entry_oid,
            base_asset=base_asset,
            order_detail=detail,
            order_trades=order_trades,
            step_size=step_size,
            assume_commission_excludes_cfx=False,
        )
        if (
            isinstance(recon, dict)
            and recon.get("verified") is True
            and recon.get("status") in ("PROVEN_BASE", "PROVEN_NON_BASE")
            and _parse_nonneg_decimal(recon.get("net_qty")) is not None
            and Decimal(str(recon["net_qty"])) > Decimal("0")
        ):
            return recon, "OK"
        return recon if isinstance(recon, dict) else None, "UNVERIFIED"

    @staticmethod
    def _has_verified_net_qty(trade: dict) -> bool:
        qty = _parse_nonneg_decimal(trade.get("verified_net_qty"))
        status = str(
            trade.get("reconciliation_status")
            or trade.get("commission_status")
            or trade.get("net_qty_status")
            or ""
        ).strip().upper()
        return (
            qty is not None
            and qty > Decimal("0")
            and status in ("PROVEN_BASE", "PROVEN_NON_BASE")
            and trade.get("reconciliation_verified") is not False
        )

    def _check_one(self, trade: dict, verbose: bool) -> None:
        sym = str(trade.get("symbol", "?"))
        with base_asset_lock(sym), lifecycle_lock(sym):
            self._check_one_locked(trade, verbose)

    def _check_one_locked(self, trade: dict, verbose: bool) -> None:
        """Process one open trade through the full entry → OCO → exit flow."""
        if _is_excluded_trade(trade):
            if verbose:
                print(
                    f"  [{trade.get('symbol', '?')}] Excluded trade "
                    f"(order_id={trade.get('entry_order_id')}); skipping untouched."
                )
            return

        sym = trade.get("symbol", "?")
        entry_oid = str(trade.get("entry_order_id", ""))
        entry_status = (trade.get("entry_status") or "").upper()
        exit_status_raw = trade.get("exit_status")
        exit_status = (exit_status_raw or "").upper()
        b_order_list = str(trade.get("b_order_list_id") or "").strip()
        tp_oid = str(trade.get("tp_order_id") or "").strip()
        sl_oid = str(trade.get("sl_order_id") or "").strip()
        has_oco = bool(tp_oid and sl_oid)

        CLOSED_EXIT_STATES = {
            "TP_HIT",
            "SL_HIT",
            "CANCELED",
            "REJECTED",
            "EXPIRED",
            "MANUAL_CLOSED",
            "CLOSED",
        }
        if exit_status in CLOSED_EXIT_STATES:
            if verbose:
                print(f"  [{sym}] trade is closed (exit_status={exit_status}); skipping.")
            return

        if verbose:
            print(
                f"  [{sym}] entry_status={entry_status}  OCO={b_order_list or ('legs:' + tp_oid)}"
            )

        # ----------------------------------------------------------------
        # Phase 0: Interrupted Recovery Guard for SL_RECOVERY_IN_PROGRESS
        # ----------------------------------------------------------------
        if trade.get("oco_state") == "SL_RECOVERY_IN_PROGRESS":
            now_iso = datetime.now(timezone.utc).isoformat()
            raw_meta = (
                dict(trade.get("raw_entry_order") or {})
                if isinstance(trade.get("raw_entry_order"), dict)
                else {}
            )
            claimed_at_iso = raw_meta.get("recovery_claimed_at")
            window_start_ms = 0
            window_end_ms = 0
            if claimed_at_iso:
                try:
                    dt = datetime.fromisoformat(claimed_at_iso.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    claim_ms = int(dt.timestamp() * 1000)
                    if claim_ms > 0:
                        window_start_ms = claim_ms - 10_000
                        window_end_ms = claim_ms + 180_000
                except Exception:
                    pass

            # Only attempt history reconciliation if recovery_claimed_at is a valid timestamp.
            # If timestamp is missing/unparseable, fail closed to RECONCILIATION_REQUIRED directly.
            if window_start_ms > 0 and window_end_ms > 0:
                exec_qty_p0 = _parse_nonneg_decimal(trade.get("entry_executed_qty"))
                entry_qty = (
                    float(exec_qty_p0)
                    if exec_qty_p0 is not None and exec_qty_p0 > Decimal("0")
                    else float(trade.get("entry_qty") or 0)
                )
                reconciled = self.executor.reconcile_emergency_sell_from_history(
                    sym, remaining_qty=entry_qty, window_start_ms=window_start_ms, window_end_ms=window_end_ms
                )
                if reconciled and reconciled.get("state") == "SL_HIT":
                    self._resolve_exit(trade, reconciled)
                    _send_toko_telegram(
                        f"🚨 STUCK-SL RECOVERED (CRASH RECONCILIATION): {sym}\n"
                        f"Prior recovery SELL confirmed filled on exchange.\n"
                        f"Exit price: Rp {float(reconciled.get('exit_price', 0)):,.2f}\n"
                        f"Reason: {reconciled.get('exit_reason')}"
                    )
                    return

            # If not verified filled, atomically transition to RECONCILIATION_REQUIRED
            raw_meta["requires_manual_review"] = True
            raw_meta["interrupted_at"] = now_iso
            transitioned = transition_tokocrypto_state(
                entry_oid,
                from_state="SL_RECOVERY_IN_PROGRESS",
                to_state="RECONCILIATION_REQUIRED",
                fields={
                    "raw_entry_order": raw_meta,
                    "updated_at": now_iso,
                },
            )
            if transitioned:
                _send_toko_telegram(
                    f"⚠️ RECOVERY_INTERRUPTED: {sym}  "
                    f"Trade was in SL_RECOVERY_IN_PROGRESS from prior run.  "
                    f"Auto-retry blocked to prevent double sell — manual reconciliation required."
                )
            return

        # ----------------------------------------------------------------
        # Phase A.00: Interrupted pre-bind submission detection
        # (ENTRY_SUBMISSION_PENDING past grace window or ENTRY_SUBMISSION_UNKNOWN)
        # ----------------------------------------------------------------
        cur_oco_state_upper = str(trade.get("oco_state") or "").strip().upper()
        if (
            entry_status in ("ENTRY_SUBMISSION_PENDING", "ENTRY_SUBMISSION_UNKNOWN")
            or cur_oco_state_upper == "ENTRY_SUBMISSION_UNKNOWN"
        ):
            age_sec: float | None = None
            ts_raw = trade.get("updated_at") or trade.get("created_at")
            if isinstance(ts_raw, str) and ts_raw.strip():
                try:
                    dt_ts = datetime.fromisoformat(ts_raw.strip().replace("Z", "+00:00"))
                    if dt_ts.tzinfo is None:
                        dt_ts = dt_ts.replace(tzinfo=timezone.utc)
                    age_sec = (datetime.now(timezone.utc) - dt_ts).total_seconds()
                except Exception:
                    age_sec = None

            if (
                entry_status == "ENTRY_SUBMISSION_PENDING"
                and cur_oco_state_upper != "ENTRY_SUBMISSION_UNKNOWN"
                and age_sec is not None
                and -5.0 <= age_sec < 45.0
            ):
                if verbose:
                    print(
                        f"  [{sym}] entry in {entry_status} within in-flight grace window ({age_sec:.1f}s); skipping."
                    )
                return

            raw_meta = (
                dict(trade.get("raw_entry_order") or {})
                if isinstance(trade.get("raw_entry_order"), dict)
                else {}
            )
            already_alerted = bool(raw_meta.get("interrupted_submission_alerted"))
            open_oids: list[str] = []
            try:
                open_orders = self.client.get_open_orders(sym)
                if isinstance(open_orders, list):
                    open_oids = [
                        str(o.get("orderId")).strip()
                        for o in open_orders
                        if isinstance(o, dict) and o.get("orderId") is not None
                    ]
            except Exception:
                open_oids = []

            now_iso = datetime.now(timezone.utc).isoformat()
            raw_meta["requires_manual_review"] = True
            raw_meta["interrupted_submission_alerted"] = True
            raw_meta["interrupted_entry_submission"] = {
                "detected_at": now_iso,
                "prior_entry_status": entry_status,
                "prior_oco_state": cur_oco_state_upper,
                "observed_open_order_ids": open_oids,
            }
            escalated_ok = False
            if entry_oid:
                try:
                    update_tokocrypto_by_order_id(
                        entry_oid,
                        {
                            "entry_status": "RECONCILIATION_REQUIRED",
                            "oco_state": "RECONCILIATION_REQUIRED",
                            "raw_entry_order": raw_meta,
                            "updated_at": now_iso,
                        },
                    )
                    escalated_ok = True
                except RuntimeError as esc_rt:
                    if "CRITICAL PRODUCTION DATABASE WRITE BLOCKED" in str(esc_rt):
                        raise
                except Exception:
                    pass

            if escalated_ok and not already_alerted:
                _send_toko_telegram(
                    f"🚨 INTERRUPTED ENTRY SUBMISSION: {sym}\n"
                    f"Placeholder {entry_oid} remained in {entry_status} after crash/timeout.\n"
                    f"Observed open orderIds={open_oids or 'none'}.\n"
                    f"Escalated to RECONCILIATION_REQUIRED — manual review required."
                )
            return

        # ----------------------------------------------------------------
        # Phase A.0: Open RECONCILIATION_REQUIRED monotonic evidence check
        # Never downgrades RECONCILIATION_REQUIRED; never proceeds to OCO.
        # ----------------------------------------------------------------
        if entry_status == "RECONCILIATION_REQUIRED":
            cur_oco_st = str(trade.get("oco_state") or "").strip().upper()
            if (
                entry_oid
                and not entry_oid.upper().startswith(("SUBMITTING_", "PLACEHOLDER", "DRY_"))
                and trade.get("quantity_contract_version") == 1
                and cur_oco_st == "RECONCILIATION_REQUIRED"
                and not has_oco
                and not b_order_list
                and not str(trade.get("oco_claim_token") or "").strip()
                and not str(trade.get("entry_cancel_token") or "").strip()
            ):
                try:
                    recon_det = self.client.get_order_detail(sym, entry_oid)
                except Exception:
                    recon_det = None
                if isinstance(recon_det, dict):
                    obs_qty = _parse_nonneg_decimal(recon_det.get("executedQty"))
                    stored_qty = _parse_nonneg_decimal(trade.get("entry_executed_qty"))
                    stored_quote = _parse_nonneg_decimal(trade.get("entry_executed_quote_idr"))
                    orig_qty = _parse_nonneg_decimal(trade.get("entry_qty"))
                    if (
                        obs_qty is not None
                        and obs_qty > Decimal("0")
                        and (stored_qty is None or obs_qty > stored_qty)
                        and (orig_qty is None or orig_qty <= Decimal("0") or obs_qty <= orig_qty)
                    ):
                        obs_px = _parse_nonneg_decimal(recon_det.get("executedPrice"))
                        explicit_obs_px = obs_px if (obs_px is not None and obs_px > Decimal("0")) else None
                        obs_quote = None
                        explicit_q_present = False
                        for qk in ("executedQuoteQty", "cummulativeQuoteQty", "cumQuote"):
                            if recon_det.get(qk) is not None:
                                explicit_q_present = True
                                obs_quote = _parse_nonneg_decimal(recon_det.get(qk))
                                break
                        quote_valid = not (
                            explicit_q_present and (obs_quote is None or obs_quote <= Decimal("0"))
                        )
                        if quote_valid:
                            if not explicit_q_present and explicit_obs_px is not None:
                                obs_quote = obs_qty * explicit_obs_px
                            px_quote_consistent = True
                            with localcontext() as _p0_ctx:
                                _p0_ctx.prec = 50
                                if (
                                    explicit_obs_px is not None
                                    and explicit_q_present
                                    and obs_quote is not None
                                    and obs_quote > Decimal("0")
                                ):
                                    implied_obs_px = obs_quote / obs_qty
                                    px_tol = max(implied_obs_px * Decimal("0.005"), Decimal("2"))
                                    if abs(explicit_obs_px - implied_obs_px) > px_tol:
                                        px_quote_consistent = False
                                if (obs_px is None or obs_px <= Decimal("0")) and obs_quote is not None and obs_quote > Decimal("0"):
                                    obs_px = (obs_quote / obs_qty).quantize(Decimal("0.0000000001"))
                                if obs_px is not None:
                                    px_scale = -obs_px.as_tuple().exponent if obs_px.as_tuple().exponent < 0 else 0
                                    if px_scale > 10:
                                        obs_px = obs_px.quantize(Decimal("0.0000000001"))
                                    if obs_px <= Decimal("0") or obs_px >= Decimal("100000000000000000000"):
                                        obs_px = None
                            if (
                                px_quote_consistent
                                and obs_px is not None
                                and obs_px > Decimal("0")
                                and obs_quote is not None
                                and obs_quote > Decimal("0")
                                and (stored_quote is None or obs_quote > stored_quote)
                            ):
                                try:
                                    transition_tokocrypto_phase_a_entry(
                                        entry_oid,
                                        expected_entry_statuses=["RECONCILIATION_REQUIRED"],
                                        target_entry_status="RECONCILIATION_REQUIRED",
                                        target_exit_status="OPEN",
                                        target_oco_state="RECONCILIATION_REQUIRED",
                                        executed_qty=obs_qty,
                                        executed_quote_idr=obs_quote,
                                        entry_fill_price=obs_px,
                                    )
                                except Exception:
                                    pass
            if verbose:
                print(f"  [{sym}] entry in RECONCILIATION_REQUIRED; awaiting manual review.")
            return

        # ----------------------------------------------------------------
        # Phase A.1: Stale-entry cancel lease recovery (ENTRY_CANCEL_PENDING)
        # ----------------------------------------------------------------
        if entry_status == "ENTRY_CANCEL_PENDING":
            reclaimed_filled_trade = self._reclaim_and_resolve_pending_cancel(
                trade, sym, entry_oid, verbose
            )
            if reclaimed_filled_trade is not None:
                trade = reclaimed_filled_trade
                entry_status = "FILLED"
            else:
                return

        # ----------------------------------------------------------------
        # Phase A: Entry order not yet confirmed filled
        # ----------------------------------------------------------------
        if entry_status in ("NEW", "PARTIALLY_FILLED", ""):
            if not entry_oid or entry_oid.upper().startswith(("SUBMITTING_", "PLACEHOLDER", "DRY_")):
                if verbose:
                    print(
                        f"  [{sym}] unconfirmed placeholder entry_order_id={entry_oid!r}; skipping Phase A poll."
                    )
                return

            # Never overwrite conflicting exit/OCO/claim/lease state during Phase A entry checks
            cur_oco_raw = str(trade.get("oco_state") or "").strip()
            if (
                has_oco
                or b_order_list
                or cur_oco_raw
                or str(trade.get("oco_claim_token") or "").strip()
                or trade.get("oco_claimed_at") is not None
                or str(trade.get("oco_claim_owner") or "").strip()
                or str(trade.get("entry_cancel_token") or "").strip()
            ):
                print(
                    f"  ✗ [{sym}] Phase A row {entry_oid} has conflicting OCO/lease state "
                    f"(oco_state={cur_oco_raw!r}, has_oco={has_oco}); refusing entry transition.",
                    flush=True,
                )
                return

            try:
                detail = self.client.get_order_detail(sym, entry_oid)
            except TokocryptoError as e:
                err_str = str(e)
                if "-2013" in err_str or "order does not exist" in err_str.lower():
                    now_iso = datetime.now(timezone.utc).isoformat()
                    raw_meta = (
                        dict(trade.get("raw_entry_order") or {})
                        if isinstance(trade.get("raw_entry_order"), dict)
                        else {}
                    )
                    raw_meta["requires_manual_review"] = True
                    raw_meta["phase_a_reconciliation"] = {
                        "status": "RECONCILIATION_REQUIRED",
                        "reason": "ENTRY_ORDER_NOT_FOUND_ON_EXCHANGE",
                        "checked_at": now_iso,
                    }
                    try:
                        nf_res = transition_tokocrypto_phase_a_entry(
                            entry_oid,
                            expected_entry_statuses=[entry_status],
                            target_entry_status="RECONCILIATION_REQUIRED",
                            target_exit_status="OPEN",
                            target_oco_state="RECONCILIATION_REQUIRED",
                            exit_reason="ENTRY_ORDER_NOT_FOUND_ON_EXCHANGE",
                            raw_entry_order=raw_meta,
                        )
                    except Exception as nf_exc:
                        nf_res = {"status": "ERROR", "reason": str(nf_exc)}
                    nf_status = str((nf_res or {}).get("status") or "UNKNOWN").strip().upper()
                    print(
                        f"  ✗ [{sym}] entry order {entry_oid} not found on exchange (-2013) -> "
                        f"RECONCILIATION_REQUIRED (rpc={nf_status})"
                    )
                    if nf_status in ("UPDATED", "UNKNOWN", "ERROR"):
                        _send_toko_telegram(
                            f"🚨 ENTRY ORDER NOT FOUND (-2013): {sym} (orderId={entry_oid}, rpc={nf_status}) -> RECONCILIATION_REQUIRED"
                        )
                else:
                    print(f"  ✗ [{sym}] get_order_detail(entry) failed: {e}")
                return

            d_status_init = _parse_int_status(detail.get("status")) if isinstance(detail, dict) else None
            exec_qty_init = (
                _parse_nonneg_decimal(detail.get("executedQty"))
                if isinstance(detail, dict) and "executedQty" in detail and detail.get("executedQty") is not None
                else None
            )

            is_stale_cancel = False
            stale_meta = None
            if d_status_init == 0 and exec_qty_init == Decimal("0"):
                post_detail, maybe_stale_meta = self._evaluate_and_cancel_stale_entry(
                    trade, detail, sym, entry_oid, verbose
                )
                if isinstance(post_detail, dict) and post_detail.get("_lease_handled") is True:
                    filled_from_lease = post_detail.get("filled_trade")
                    if isinstance(filled_from_lease, dict):
                        trade = filled_from_lease
                        entry_status = "FILLED"
                    else:
                        return
                elif post_detail is not None:
                    detail = post_detail
                    stale_meta = maybe_stale_meta
                    is_stale_cancel = True

            if entry_status != "FILLED":
                resolved = self._resolve_phase_a_target(
                    trade,
                    detail,
                    sym,
                    entry_oid,
                    is_stale_cancel=is_stale_cancel,
                    stale_meta=stale_meta,
                )
                action = resolved.get("action")
                if action == "NO_OP_WORKING":
                    if verbose:
                        print(f"  [{sym}] entry not yet filled (status={d_status_init})")
                    return
                if action == "TRANSIENT_SKIP":
                    print(
                        f"  ⚠ [{sym}] transient exchange query error during Phase A reconciliation "
                        f"({resolved.get('reason')}); skipping cycle.",
                        flush=True,
                    )
                    return
                if action == "STALE_OBSERVATION":
                    print(
                        f"  ⚠ [{sym}] stale/contradictory exchange observation ignored fail-closed "
                        f"({resolved.get('reason')}).",
                        flush=True,
                    )
                    return

                rpc_kwargs = resolved["rpc_kwargs"]
                try:
                    rpc_res = transition_tokocrypto_phase_a_entry(
                        entry_oid,
                        expected_entry_statuses=[entry_status],
                        **rpc_kwargs,
                    )
                except Exception as rpc_exc:
                    rpc_res = {"status": "ERROR", "reason": str(rpc_exc)}

                rpc_status = str((rpc_res or {}).get("status") or "UNKNOWN").strip().upper()
                rpc_reason = (rpc_res or {}).get("reason", "") if isinstance(rpc_res, dict) else ""

                if rpc_status == "UNKNOWN":
                    print(
                        f"  🚨 [{sym}] transition_tokocrypto_phase_a_entry returned UNKNOWN "
                        f"({rpc_reason}); halting cycle fail-closed without retry.",
                        flush=True,
                    )
                    _send_toko_telegram(
                        f"🚨 PHASE A RPC UNKNOWN: {sym} (orderId={entry_oid}, reason={str(rpc_reason)[:120]})\n"
                        "Outcome ambiguous; automatic retry and OCO placement blocked."
                    )
                    return

                if rpc_status in ("ERROR", "INVALID_STATE"):
                    print(
                        f"  🚨 [{sym}] transition_tokocrypto_phase_a_entry rejected "
                        f"({rpc_status}: {rpc_reason}); halting fail-closed.",
                        flush=True,
                    )
                    _send_toko_telegram(
                        f"🚨 PHASE A RPC REJECTED: {sym} (orderId={entry_oid}, status={rpc_status}, reason={str(rpc_reason)[:120]})"
                    )
                    return

                if rpc_status in ("STATE_MISMATCH", "STALE_EXEC_QTY", "STALE_QUOTE_QTY", "NOT_FOUND"):
                    if verbose:
                        print(
                            f"  [{sym}] Phase A transition skipped ({rpc_status}: {rpc_reason}); "
                            "preserving concurrent/newer DB state.",
                            flush=True,
                        )
                    return

                if rpc_status not in ("UPDATED", "ALREADY_APPLIED", "RECONCILIATION_EVIDENCE_UPDATED"):
                    print(
                        f"  🚨 [{sym}] Unexpected Phase A RPC status {rpc_status!r}; failing closed.",
                        flush=True,
                    )
                    return

                did_mutate = rpc_status in ("UPDATED", "RECONCILIATION_EVIDENCE_UPDATED")
                alert_kind = resolved.get("alert_kind")

                if alert_kind == "ZERO_FILL_TERMINAL":
                    terminal_name = resolved["terminal_name"]
                    exit_reason = resolved["exit_reason"]
                    release_entry_submission(sym)
                    if did_mutate:
                        _send_toko_telegram(
                            f"ℹ️ Entry {terminal_name}: {sym}  orderId={entry_oid}  "
                            f"(0 fill, slot released, reason={exit_reason})"
                        )
                    if verbose:
                        print(
                            f"  [{sym}] entry {terminal_name} (0 fill) — synchronized via Phase A RPC ({rpc_status})."
                        )
                    return

                if alert_kind == "FILLED_OK":
                    # Preserve original trade['entry_qty'] immutable; attach verified execution evidence
                    trade = {
                        **trade,
                        **resolved["trade_updates"],
                    }
                    if did_mutate:
                        _send_toko_telegram(
                            f"✅ Entry FILLED: {sym}  qty={resolved['fill_qty']}  "
                            f"fill_price={resolved['fill_price']:,.0f} IDR"
                        )
                    entry_status = "FILLED"

                elif alert_kind == "FILLED_MISSING_TIMESTAMP":
                    print(
                        f"  ⚠ [{sym}] Entry FILLED without valid exchange timestamp "
                        f"({resolved['fill_time_reason']}); blocking OCO -> RECONCILIATION_REQUIRED",
                        flush=True,
                    )
                    if did_mutate:
                        _send_toko_telegram(
                            f"⚠️ Entry FILLED missing timestamp: {sym} "
                            f"(orderId={entry_oid}, reason={resolved['fill_time_reason']}) -> RECONCILIATION_REQUIRED"
                        )
                    return

                elif alert_kind == "FILLED_UNVERIFIED_FEE":
                    if did_mutate:
                        _send_toko_telegram(
                            f"⚠️ Entry FILLED unverified commission: {sym} "
                            f"(orderId={entry_oid}, status={resolved['recon_status']}) -> RECONCILIATION_REQUIRED"
                        )
                    return

                elif alert_kind == "PARTIAL_WORKING":
                    if did_mutate:
                        _send_toko_telegram(
                            f"⚠️ Entry PARTIAL FILL (Working): {sym}  qty={resolved['fill_qty']}  "
                            f"fill_price={resolved['fill_price']:,.0f} IDR"
                        )
                    if verbose:
                        print(
                            f"  [{sym}] entry partially filled (qty={resolved['fill_qty']}), still working."
                        )
                    return

                elif alert_kind == "TERMINAL_PARTIAL_FILL":
                    if did_mutate:
                        _send_toko_telegram(
                            f"⚠️ Entry {resolved['terminal_name']} after PARTIAL FILL: {sym}  "
                            f"exec_qty={resolved['fill_qty']} -> RECONCILIATION_REQUIRED"
                        )
                    return

                else:
                    if did_mutate:
                        _send_toko_telegram(
                            f"⚠️ Entry Phase A reconciliation required: {sym} "
                            f"(orderId={entry_oid}, {resolved.get('alert_reason', '')})"
                        )
                    return

        # ----------------------------------------------------------------
        # Phase B: Entry filled, OCO not yet placed
        # ----------------------------------------------------------------
        if entry_status == "FILLED" and not has_oco:
            # Retry guard — stop retrying after MAX_OCO_RETRIES to avoid
            # Telegram spam. The counter persists in Supabase.
            MAX_OCO_RETRIES = 3
            attempts = int(trade.get("oco_placement_attempts") or 0)
            oco_state_cur = (trade.get("oco_state") or "").upper()

            # Determine if this state is eligible for initial placement or retry
            is_initial_attempt = (oco_state_cur == "OCO_NOT_ATTEMPTED")
            is_retryable_failure = (
                oco_state_cur == "OCO_PLACEMENT_FAILED"
                and attempts < MAX_OCO_RETRIES
            )
            is_placement_eligible = is_initial_attempt or is_retryable_failure

            exchange_check_failed = False
            try:
                discovered, safe_to_start = self.executor.inspect_open_oco_legs(
                    sym, b_order_list
                )
            except Exception as exc:
                discovered = None
                safe_to_start = False
                exchange_check_failed = True
                print(
                    f"  [{sym}] ⚠️ OCO open-order reconciliation query failed: {exc}",
                    flush=True,
                )
                _notify_transient_reconciliation_failure(sym, str(exc))

            if exchange_check_failed:
                # Transient exchange failure during open order query:
                # Do NOT permanently lock into RECONCILIATION_REQUIRED,
                # do NOT call place_oco(), stop processing this trade this cycle.
                # Next cycle will re-query the exchange cleanly.
                if verbose:
                    print(
                        f"  [{sym}] transient exchange query failure; aborting OCO processing this cycle."
                    )
                return

            if discovered:
                tp_oid, sl_oid = discovered
                obs_claim_tok = str(trade.get("oco_claim_token") or "").strip() or None
                try:
                    bf_res = backfill_tokocrypto_discovered_oco(
                        entry_oid,
                        tp_oid,
                        sl_oid,
                        b_order_list_id=b_order_list or None,
                        expected_oco_state=oco_state_cur or None,
                        expected_claim_token=obs_claim_tok,
                    )
                except Exception as bf_exc:
                    bf_res = {"status": "ERROR", "reason": str(bf_exc)}

                bf_status = str((bf_res or {}).get("status") or "UNKNOWN").strip().upper()
                if bf_status in ("BACKFILLED", "ALREADY_BACKFILLED"):
                    trade = {
                        **trade,
                        "tp_order_id": tp_oid,
                        "sl_order_id": sl_oid,
                        "oco_claim_token": None,
                        "oco_claimed_at": None,
                        "oco_claim_owner": None,
                    }
                    has_oco = True
                elif bf_status == "STALE_OWNER":
                    if verbose:
                        print(
                            f"  [{sym}] discovered OCO backfill skipped (STALE_OWNER: "
                            f"{bf_res.get('reason') if isinstance(bf_res, dict) else ''}); "
                            "preserving newer DB claim owner.",
                            flush=True,
                        )
                    return
                else:
                    reason = bf_res.get("reason", "") if isinstance(bf_res, dict) else ""
                    print(
                        f"  [{sym}] 🚨 Atomic OCO backfill failed/rejected "
                        f"({bf_status}: {reason}); failing closed without submitting new OCO.",
                        flush=True,
                    )
                    if bf_status in ("INVALID_STATE", "ERROR", "UNKNOWN"):
                        _send_toko_telegram(
                            f"🚨 OCO BACKFILL BLOCKED: {sym}\n"
                            f"Status={bf_status} ({str(reason)[:120]})\n"
                            "Discovered exchange OCO legs could not be safely reconciled into DB; "
                            "automatic OCO submission blocked."
                        )
                    return
            elif (
                not safe_to_start
                or not is_placement_eligible
                or b_order_list
            ):
                claim_tok = str(trade.get("oco_claim_token") or "").strip()
                if (
                    oco_state_cur == "OCO_SUBMISSION_PENDING"
                    and not claim_tok
                    and _is_fresh_oco_claim(trade.get("oco_claimed_at"), ttl_sec=30.0)
                ):
                    if verbose:
                        print(
                            f"  [{sym}] active OCO_SUBMISSION_PENDING claim in progress; "
                            "skipping cycle without overwriting state.",
                            flush=True,
                        )
                    return

                if oco_state_cur != "RECONCILIATION_REQUIRED":
                    escalated = False
                    if oco_state_cur == "OCO_SUBMISSION_PENDING" and claim_tok:
                        # Always consult authoritative PostgreSQL post-lock clock (`verify_tokocrypto_oco_claim`)
                        # whenever `oco_claimed_at` is non-empty — prevents BOTH ahead (+skew) local clocks
                        # from revoking a live <25s lease AND lagging (-skew) local clocks from silently
                        # skipping an expired >=30s lease!
                        if trade.get("oco_claimed_at") is not None and str(trade.get("oco_claimed_at")).strip():
                            try:
                                ver_peer = verify_tokocrypto_oco_claim(entry_oid, claim_tok)
                            except Exception as ver_exc:
                                ver_peer = {"status": "ERROR", "reason": str(ver_exc)}
                            vp_status = str((ver_peer or {}).get("status") or "UNKNOWN").strip().upper()
                            if vp_status == "CONFIRMED":
                                if verbose:
                                    print(
                                        f"  [{sym}] DB confirms OCO_SUBMISSION_PENDING lease is still fresh; "
                                        "preserving active claim owner.",
                                        flush=True,
                                    )
                                return
                            if vp_status == "CLAIM_EXPIRED":
                                raw_age = ver_peer.get("claim_age_sec") if isinstance(ver_peer, dict) else None
                                try:
                                    db_age_sec = (
                                        float(raw_age)
                                        if raw_age is not None and not isinstance(raw_age, bool)
                                        else None
                                    )
                                except (TypeError, ValueError):
                                    db_age_sec = None
                                if db_age_sec is not None and 0.0 <= db_age_sec < 30.0:
                                    if verbose:
                                        print(
                                            f"  [{sym}] OCO claim inside DB 30s post-POST grace window "
                                            f"(age={db_age_sec:.2f}s); skipping escalation.",
                                            flush=True,
                                        )
                                    return
                            if vp_status == "STALE_OR_UNCONFIRMED":
                                if verbose:
                                    print(
                                        f"  [{sym}] OCO claim token already rotated/resolved in DB; skipping.",
                                        flush=True,
                                    )
                                return
                            if vp_status in ("UNKNOWN", "ERROR"):
                                vp_reason = ver_peer.get("reason", "") if isinstance(ver_peer, dict) else ""
                                print(
                                    f"  [{sym}] 🚨 OCO stale-claim DB verification failed/ambiguous "
                                    f"({vp_status}: {vp_reason}); failing closed without escalation.",
                                    flush=True,
                                )
                                _send_toko_telegram(
                                    f"🚨 OCO ESCALATION AMBIGUOUS: {sym}\n"
                                    f"Verify status={vp_status} ({str(vp_reason)[:120]})\n"
                                    "Manual verification required; automatic OCO placement stopped."
                                )
                                return
                        try:
                            fin_esc = finalize_tokocrypto_oco_claim(
                                entry_oid,
                                claim_tok,
                                "RECONCILIATION_REQUIRED",
                            )
                        except Exception as esc_exc:
                            fin_esc = {"status": "ERROR", "reason": str(esc_exc)}
                        fin_status = str((fin_esc or {}).get("status") or "UNKNOWN").strip().upper()
                        if fin_status == "FINALIZED":
                            escalated = True
                        elif fin_status in ("UNKNOWN", "ERROR"):
                            reason = fin_esc.get("reason", "") if isinstance(fin_esc, dict) else ""
                            print(
                                f"  [{sym}] 🚨 OCO stale-claim escalation failed/ambiguous "
                                f"({fin_status}: {reason}); failing closed without retry.",
                                flush=True,
                            )
                            _send_toko_telegram(
                                f"🚨 OCO ESCALATION AMBIGUOUS: {sym}\n"
                                f"Status={fin_status} ({str(reason)[:120]})\n"
                                "Manual verification required; automatic OCO placement stopped."
                            )
                    else:
                        try:
                            esc_res = transition_tokocrypto_to_reconciliation_required(
                                entry_oid,
                                expected_oco_state=trade.get("oco_state"),
                                allow_tokenless_pending=True,
                            )
                        except Exception as esc_exc:
                            esc_res = {"status": "ERROR", "reason": str(esc_exc)}
                        esc_status = str((esc_res or {}).get("status") or "UNKNOWN").strip().upper()
                        if esc_status == "UPDATED":
                            escalated = True
                        elif esc_status == "STALE_STATE":
                            if verbose:
                                print(
                                    f"  [{sym}] OCO escalation skipped (STALE_STATE); "
                                    "preserving concurrent state/claim owner.",
                                    flush=True,
                                )
                        else:
                            reason = esc_res.get("reason", "") if isinstance(esc_res, dict) else ""
                            print(
                                f"  [{sym}] 🚨 Conditional OCO escalation failed/ambiguous "
                                f"({esc_status}: {reason}); failing closed without retry.",
                                flush=True,
                            )
                            _send_toko_telegram(
                                f"🚨 OCO ESCALATION AMBIGUOUS: {sym}\n"
                                f"Status={esc_status} ({str(reason)[:120]})\n"
                                "Conditional transition to RECONCILIATION_REQUIRED did not confirm; "
                                "automatic OCO placement stopped."
                            )
                    if escalated:
                        _send_toko_telegram(
                            f"🚨 OCO STATE UNKNOWN: {sym}\n"
                            "Stored state and exchange open orders do not prove a complete TP/SL pair; "
                            "automatic OCO placement stopped for manual reconciliation."
                        )
                else:
                    if verbose:
                        print(
                            f"  [{sym}] awaiting manual reconciliation (state={oco_state_cur})"
                        )
                return

            if not has_oco and not self._has_verified_net_qty(trade):
                if trade.get("_transient_recon_error"):
                    if verbose:
                        print(
                            f"  [{sym}] transient fee reconciliation failure; skipping OCO placement this cycle."
                        )
                    return

                recon, err_kind = self._reconcile_entry_net_qty(sym, entry_oid)
                if err_kind == "TRANSIENT_ERROR":
                    if verbose:
                        print(
                            f"  [{sym}] transient commission reconciliation error; aborting OCO this cycle."
                        )
                    return
                if err_kind != "OK" or recon is None:
                    recon_status = (
                        str(recon.get("status") or "UNVERIFIED_COMMISSION")
                        if isinstance(recon, dict)
                        else "UNVERIFIED_COMMISSION"
                    )
                    recon_reason = (
                        str(recon.get("reason") or "FEE_EVIDENCE_UNAVAILABLE")
                        if isinstance(recon, dict)
                        else "FEE_EVIDENCE_UNAVAILABLE"
                    )
                    raw_meta = (
                        dict(trade.get("raw_entry_order") or {})
                        if isinstance(trade.get("raw_entry_order"), dict)
                        else {}
                    )
                    raw_meta["requires_manual_review"] = True
                    raw_meta["commission_reconciliation"] = {
                        "status": recon_status,
                        "reason": recon_reason,
                        "checked_at": datetime.now(timezone.utc).isoformat(),
                    }
                    if oco_state_cur != "RECONCILIATION_REQUIRED":
                        try:
                            esc_res = transition_tokocrypto_to_reconciliation_required(
                                entry_oid,
                                expected_oco_state=trade.get("oco_state"),
                                extra_fields={
                                    "raw_entry_order": raw_meta,
                                    "updated_at": datetime.now(timezone.utc).isoformat(),
                                },
                                allow_tokenless_pending=False,
                            )
                        except Exception as esc_exc:
                            esc_res = {"status": "ERROR", "reason": str(esc_exc)}
                        esc_status = str((esc_res or {}).get("status") or "UNKNOWN").strip().upper()
                        if esc_status == "UPDATED":
                            _send_toko_telegram(
                                f"🚨 OCO BLOCKED (FEE EVIDENCE UNVERIFIED): {sym}\n"
                                f"Status: {recon_status} ({recon_reason})\n"
                                "Position preserved in RECONCILIATION_REQUIRED; automatic OCO blocked."
                            )
                        elif esc_status == "STALE_STATE":
                            if verbose:
                                print(
                                    f"  [{sym}] fee-recon escalation skipped (STALE_STATE); "
                                    "preserving concurrent state/claim owner.",
                                    flush=True,
                                )
                        else:
                            reason = esc_res.get("reason", "") if isinstance(esc_res, dict) else ""
                            print(
                                f"  [{sym}] 🚨 Fee-recon escalation failed/ambiguous "
                                f"({esc_status}: {reason}); failing closed without retry.",
                                flush=True,
                            )
                            _send_toko_telegram(
                                f"🚨 OCO FEE-RECON ESCALATION AMBIGUOUS: {sym}\n"
                                f"Status={esc_status} ({str(reason)[:120]})\n"
                                "Automatic OCO blocked; manual verification required."
                            )
                    return
                trade = {
                    **trade,
                    "verified_net_qty": str(recon["net_qty"]),
                    "reconciliation_status": recon["status"],
                    "reconciliation_verified": True,
                }

            if not has_oco and (
                trade.get("ownership_ambiguous") is True
                or int(trade.get("other_unprotected_same_base_count") or 0) > 0
                or (_parse_nonneg_decimal(trade.get("other_open_base_qty")) or Decimal("0"))
                > Decimal("0")
            ):
                if oco_state_cur != "RECONCILIATION_REQUIRED":
                    self._mark_reconciliation_required(
                        trade,
                        reason="AMBIGUOUS_POSITION_OWNERSHIP",
                        alert_title=f"🚨 OCO BLOCKED (AMBIGUOUS POSITION OWNERSHIP): {sym}",
                        alert_body=(
                            "Multiple open unprotected positions share this base asset; "
                            "automatic OCO stopped for manual reconciliation."
                        ),
                        oco_state_cur=oco_state_cur,
                    )
                return

            if not has_oco:
                sell_recon = self._run_sell_inventory_gate(
                    trade,
                    sym,
                    oco_state_cur=oco_state_cur,
                    block_title=f"🚨 OCO BLOCKED (INVENTORY UNVERIFIED): {sym}",
                    blocked_action="automatic OCO blocked",
                    verbose=verbose,
                )
                if sell_recon is None:
                    return

            if not has_oco and not claim_oco_submission(entry_oid):
                if verbose:
                    print(
                        f"  [{sym}] OCO submission is already claimed or unresolved; skipping."
                    )
                return

            if not has_oco:
                claim_token = uuid.uuid4().hex
                claim_owner = f"{socket.gethostname()}:{os.getpid()}:{threading.get_ident()}"
                try:
                    claim_res = claim_tokocrypto_oco_submission(
                        entry_oid,
                        claim_token=claim_token,
                        owner=claim_owner,
                        max_attempts=MAX_OCO_RETRIES,
                    )
                except Exception as claim_exc:
                    claim_res = {"status": "ERROR", "reason": str(claim_exc)}

                claim_status = str((claim_res or {}).get("status") or "UNKNOWN").strip().upper()
                returned_token = str((claim_res or {}).get("claim_token") or "").strip()
                if (
                    not isinstance(claim_res, dict)
                    or claim_status != "CLAIMED"
                    or returned_token != claim_token
                ):
                    # No exchange OCO POST was issued; delegate authoritative state back to DB.
                    release_oco_submission(entry_oid)
                    claim_reason = (
                        str(claim_res.get("reason") or "")
                        if isinstance(claim_res, dict)
                        else ""
                    )
                    if claim_status in ("ERROR", "UNKNOWN"):
                        print(
                            f"  [{sym}] 🚨 Atomic OCO DB claim failed/ambiguous "
                            f"({claim_status}: {claim_reason}); aborting exchange POST.",
                            flush=True,
                        )
                        _send_toko_telegram(
                            f"🚨 OCO PERSISTENCE FAILED BEFORE SUBMISSION: {sym}\n"
                            f"{claim_status}: {claim_reason[:120]}\n"
                            "Exchange POST aborted for safety."
                        )
                    elif verbose:
                        print(
                            f"  [{sym}] OCO atomic claim rejected ({claim_status}: {claim_reason}); skipping.",
                            flush=True,
                        )
                    return

                claimed_trade = {
                    **trade,
                    "oco_state": "OCO_SUBMISSION_PENDING",
                    "oco_claim_token": claim_token,
                    "oco_claim_owner": claim_owner,
                    "oco_claimed_at": claim_res.get("claimed_at")
                    or datetime.now(timezone.utc).isoformat(),
                }

                try:
                    oco_result = self.executor.place_oco(claimed_trade)
                except Exception as oco_exc:
                    try:
                        fin_res = finalize_tokocrypto_oco_claim(
                            entry_oid,
                            claim_token,
                            "RECONCILIATION_REQUIRED",
                        )
                    except Exception as fin_exc:
                        fin_res = {"status": "ERROR", "reason": str(fin_exc)}
                    fin_status = str((fin_res or {}).get("status") or "UNKNOWN").upper()
                    _send_toko_telegram(
                        f"🚨 OCO SUBMISSION UNKNOWN: {sym}\n"
                        f"{str(oco_exc)[:160]} (db_finalize={fin_status})\n"
                        "No automatic retry; verify exchange orders manually."
                    )
                    print(
                        f"  [{sym}] 🚨 OCO outcome unknown; automatic retry blocked "
                        f"(db_finalize={fin_status}): {oco_exc}",
                        flush=True,
                    )
                else:
                    if oco_result is None:
                        attempts += 1
                        is_exhausted = (attempts >= MAX_OCO_RETRIES)
                        next_state = "RECONCILIATION_REQUIRED" if is_exhausted else "OCO_PLACEMENT_FAILED"
                        try:
                            fin_res = finalize_tokocrypto_oco_claim(
                                entry_oid,
                                claim_token,
                                next_state,
                                oco_placement_attempts=attempts,
                            )
                        except Exception as db_exc:
                            fin_res = {"status": "ERROR", "reason": str(db_exc)}
                            fin_status = "ERROR"
                        else:
                            fin_status = str((fin_res or {}).get("status") or "UNKNOWN").upper()

                        if fin_status != "FINALIZED":
                            # State persistence failed or claim ownership changed: do NOT release
                            # in-memory submission claim, keeping it flagged as unresolved.
                            err_detail = (
                                str(fin_res.get("reason") or fin_status)
                                if isinstance(fin_res, dict)
                                else fin_status
                            )
                            print(
                                f"  [{sym}] 🚨 Failed to finalize OCO failure state ({fin_status}): {err_detail}",
                                flush=True,
                            )
                            _send_toko_telegram(
                                f"🚨 OCO STATE PERSISTENCE FAILED: {sym}\n"
                                f"Pre-submit rejected, but DB claim finalize returned {fin_status} "
                                f"({err_detail[:120]}).\n"
                                "Submission claim retained as unresolved; manual reconciliation required."
                            )
                        else:
                            # DB update confirmed: release submission claim so next cycle can retry cleanly
                            release_oco_submission(entry_oid)
                            if is_exhausted:
                                _send_toko_telegram(
                                    f"🚨 OCO RETRIES EXHAUSTED: {sym} ({attempts}/{MAX_OCO_RETRIES} attempts failed).\n"
                                    "Pre-submit checks failed repeatedly; automatic retry stopped. Manual reconciliation required."
                                )
                            else:
                                _send_toko_telegram(
                                    f"⚠️ OCO NOT PLACED: {sym} (attempt {attempts}/{MAX_OCO_RETRIES} failed pre-submit). "
                                    "Will retry on next cycle if price/conditions recover."
                                )
                return

        # ----------------------------------------------------------------
        # Phase C: OCO placed — query its state
        # ----------------------------------------------------------------
        if has_oco:
            state_dict = self.executor.query_oco_state(trade)
            oco_state = state_dict["state"]
            now_iso = datetime.now(timezone.utc).isoformat()

            # Backfill b_order_list_id if it was missing locally
            if not b_order_list:
                raw_tp = state_dict.get("raw_tp") or {}
                raw_sl = state_dict.get("raw_sl") or {}
                discovered = (
                    raw_tp.get("bOrderListId")
                    or raw_tp.get("orderListId")
                    or raw_sl.get("bOrderListId")
                    or raw_sl.get("orderListId")
                )
                if discovered:
                    b_order_list = str(discovered).strip()
                    trade["b_order_list_id"] = b_order_list
                    update_tokocrypto_by_order_id(
                        entry_oid,
                        {
                            "b_order_list_id": b_order_list,
                            "updated_at": now_iso,
                        },
                    )

            if verbose:
                print(f"  [{sym}] OCO state: {oco_state}")

            if oco_state == "EXECUTING":
                update_tokocrypto_by_order_id(
                    entry_oid,
                    {
                        "oco_state": "EXECUTING",
                        "updated_at": now_iso,
                    },
                )
                # ── Stuck-OCO shadow detection ────────────────────────────
                # If OCO shows EXECUTING but price has already breached SL,
                # the SL leg may be stuck (same 2ZUSDT pattern from Binance).
                # Cycle N:   set stuck_oco_suspected_at, alert, do NOT cancel.
                # Cycle N+1: if still stuck → escalate alert.
                try:
                    ticker = self.client.get_ticker(sym)
                    current = float(ticker) if ticker else None
                except Exception:
                    current = None

                if current is not None and trade.get("sl_price"):
                    sl_level = float(trade["sl_price"])
                    if current <= sl_level:
                        raw = dict(trade.get("raw_entry_order") or {})
                        detection = raw.get("stuck_oco_detection", {})
                        suspected_at = detection.get("suspected_at")

                        if not suspected_at:
                            # Cycle N — first detection
                            detection["suspected_at"] = now_iso
                            raw["stuck_oco_detection"] = detection
                            update_tokocrypto_by_order_id(
                                entry_oid,
                                {
                                    "raw_entry_order": raw,
                                    "updated_at": now_iso,
                                },
                            )
                            _send_toko_telegram(
                                f"⚠️ STUCK-OCO SUSPECTED: {sym}\n"
                                f"Price {current:,.2f} ≤ SL {sl_level:,.2f} "
                                f"but OCO still EXECUTING.\n"
                                f"First detected: {now_iso}\n"
                                f"Monitoring next cycle — no action yet."
                            )
                            print(
                                f"  [{sym}] ⚠ Stuck-OCO suspected: "
                                f"price {current:,.2f} ≤ SL {sl_level:,.2f}",
                                flush=True,
                            )
                        else:
                            # Cycle N+1 — confirmed stuck, escalate
                            _send_toko_telegram(
                                f"🚨 STUCK-OCO CONFIRMED: {sym}\n"
                                f"Price {current:,.2f} ≤ SL {sl_level:,.2f} "
                                f"for 2+ cycles, OCO still EXECUTING.\n"
                                f"First detected: {suspected_at}\n"
                                f"Manual intervention required — check OCO legs."
                            )
                            print(
                                f"  [{sym}] 🚨 Stuck-OCO confirmed — "
                                f"escalated alert sent.",
                                flush=True,
                            )

            elif oco_state in ("TP_HIT", "SL_HIT"):
                self._resolve_exit(trade, state_dict)

            elif oco_state == "STUCK_COUNTERPART":
                update_tokocrypto_by_order_id(
                    entry_oid,
                    {
                        "oco_state": "STUCK_COUNTERPART",
                        "updated_at": now_iso,
                    },
                )
                _send_toko_telegram(
                    f"⚠️ STUCK_COUNTERPART: {sym}  "
                    f"one OCO leg filled but counterpart unresolved — manual check needed"
                )

            elif oco_state in ("CRITICAL_ANOMALY", "BOTH_CANCELED_ANOMALY"):
                raw_meta = (
                    dict(trade.get("raw_entry_order") or {})
                    if isinstance(trade.get("raw_entry_order"), dict)
                    else {}
                )
                raw_meta["requires_manual_review"] = True
                update_tokocrypto_by_order_id(
                    entry_oid,
                    {
                        "oco_state": oco_state,
                        "raw_entry_order": raw_meta,
                        "updated_at": now_iso,
                    },
                )
                raw_tp_s = str(state_dict.get("raw_tp", {}).get("status", "?"))
                raw_sl_s = str(state_dict.get("raw_sl", {}).get("status", "?"))
                _send_toko_telegram(
                    f"🚨 {oco_state}: {sym}  "
                    f"TP_status={raw_tp_s}  SL_status={raw_sl_s}  "
                    f"detected_at={now_iso}  "
                    f"MANUAL INTERVENTION REQUIRED — do NOT auto-resolve"
                )

            elif oco_state in ("TP_EXPIRED_PENDING", "SL_EXPIRED_PENDING"):
                is_recovery_done = bool(
                    trade.get("recovery_attempted")
                    or (
                        isinstance(trade.get("raw_entry_order"), dict)
                        and trade.get("raw_entry_order", {}).get("recovery_attempted")
                    )
                )
                # Only set expired_leg_detected_at on first detection
                if not trade.get("expired_leg_detected_at"):
                    update_tokocrypto_by_order_id(
                        entry_oid,
                        {
                            "oco_state": oco_state,
                            "expired_leg_detected_at": now_iso,
                            "updated_at": now_iso,
                        },
                    )
                    _send_toko_telegram(
                        f"⏰ {oco_state}: {sym}  "
                        f"expired_leg_first_detected={now_iso}  "
                        f"awaiting fill or recovery on next cycle"
                    )
                elif is_recovery_done:
                    # Idempotency guard: Recovery was already attempted.
                    # Do NOT retry recovery repeatedly every cycle — await manual intervention.
                    if verbose:
                        print(
                            f"  [{sym}] Recovery already attempted previously, awaiting manual resolution."
                        )
                else:
                    # Second+ cycle: SL leg is stuck unfilled!
                    # Pre-recovery gate: verify BUY fee evidence & post-entry SELL inventory BEFORE claiming DB recovery!
                    trade_for_recovery = trade
                    if not self._has_verified_net_qty(trade_for_recovery):
                        recon, err_kind = self._reconcile_entry_net_qty(sym, entry_oid)
                        if err_kind == "TRANSIENT_ERROR":
                            if verbose:
                                print(
                                    f"  [{sym}] transient commission reconciliation error; deferring SL recovery this cycle."
                                )
                            return
                        if err_kind != "OK" or recon is None:
                            recon_status = (
                                str(recon.get("status") or "UNVERIFIED_COMMISSION")
                                if isinstance(recon, dict)
                                else "UNVERIFIED_COMMISSION"
                            )
                            recon_reason = (
                                str(recon.get("reason") or "FEE_EVIDENCE_UNAVAILABLE")
                                if isinstance(recon, dict)
                                else "FEE_EVIDENCE_UNAVAILABLE"
                            )
                            self._mark_reconciliation_required(
                                trade,
                                reason=recon_reason,
                                alert_title=f"🚨 SL RECOVERY BLOCKED (FEE EVIDENCE UNVERIFIED): {sym}",
                                alert_body=(
                                    f"Status: {recon_status} ({recon_reason})\n"
                                    "Position preserved in RECONCILIATION_REQUIRED; automatic SELL blocked."
                                ),
                                extra_raw_meta={
                                    "commission_reconciliation": {
                                        "status": recon_status,
                                        "reason": recon_reason,
                                        "checked_at": now_iso,
                                    }
                                },
                                oco_state_cur=oco_state,
                            )
                            return
                        trade_for_recovery = {
                            **trade,
                            "verified_net_qty": str(recon["net_qty"]),
                            "reconciliation_status": recon["status"],
                            "reconciliation_verified": True,
                        }

                    sell_recon = self._run_sell_inventory_gate(
                        trade_for_recovery,
                        sym,
                        oco_state_cur=oco_state,
                        allow_open_order_ids=(tp_oid, sl_oid),
                        block_title=f"🚨 SL RECOVERY BLOCKED (INVENTORY UNVERIFIED): {sym}",
                        blocked_action="automatic SELL blocked",
                        verbose=verbose,
                    )
                    if sell_recon is None:
                        return

                    # 1. In-process concurrency guard (threads within same process)
                    if not claim_recovery_submission(entry_oid):
                        if verbose:
                            print(
                                f"  [{sym}] Recovery already claimed by concurrent thread, skipping."
                            )
                        return

                    # 2. Cross-process atomic claim & persistent DB lock BEFORE any exchange action
                    try:
                        raw_meta = (
                            dict(trade.get("raw_entry_order") or {})
                            if isinstance(trade.get("raw_entry_order"), dict)
                            else {}
                        )
                        raw_meta["recovery_attempted"] = True
                        raw_meta["recovery_claimed_at"] = now_iso
                        try:
                            claimed = claim_tokocrypto_recovery(
                                entry_oid,
                                {
                                    "oco_state": "SL_RECOVERY_IN_PROGRESS",
                                    "raw_entry_order": raw_meta,
                                    "updated_at": now_iso,
                                },
                            )
                        except Exception as exc:
                            print(f"  [{sym}] claim_tokocrypto_recovery exception: {exc}")
                            claimed = False

                        if not claimed:
                            if verbose:
                                print(
                                    f"  [{sym}] Recovery already claimed or resolved by another process in database, skipping."
                                )
                            return

                        # Attempt safe recovery via executor once
                        recovery_dict = self.executor.recover_stuck_sl(trade_for_recovery)
                    finally:
                        release_recovery_submission(entry_oid)

                    if recovery_dict and recovery_dict.get("state") == "MANUAL_CLOSED":
                        self._resolve_manual_close(
                            trade_for_recovery,
                            recovery_dict.get("sell_reconciliation") or sell_recon,
                        )
                    elif recovery_dict and recovery_dict.get("state") in ("SL_HIT", "TP_HIT"):
                        self._resolve_exit(trade_for_recovery, recovery_dict)
                        _send_toko_telegram(
                            f"🚨 STUCK-SL RECOVERED ({recovery_dict.get('state')}): {sym}\n"
                            f"Position closed via verified exit.\n"
                            f"Exit price: Rp {float(recovery_dict.get('exit_price', 0)):,.2f}\n"
                            f"Reason: {recovery_dict.get('exit_reason')}"
                        )
                    else:
                        raw_meta = (
                            dict(trade.get("raw_entry_order") or {})
                            if isinstance(trade.get("raw_entry_order"), dict)
                            else {}
                        )
                        raw_meta["recovery_attempted"] = True
                        raw_meta["requires_manual_review"] = True
                        try:
                            update_tokocrypto_by_order_id(
                                entry_oid,
                                {
                                    "oco_state": "RECONCILIATION_REQUIRED",
                                    "raw_entry_order": raw_meta,
                                    "updated_at": now_iso,
                                },
                            )
                        except RuntimeError as rec_rt:
                            if "CRITICAL PRODUCTION DATABASE WRITE BLOCKED" in str(rec_rt):
                                raise
                        except Exception:
                            pass
                        _send_toko_telegram(
                            f"🚨 STUCK-SL RECOVERY FAILED: {sym}\n"
                            f"Order remains OPEN and UNRESOLVED.\n"
                            f"Manual action required immediately!"
                        )

            elif oco_state == "SL_RECOVERY_IN_PROGRESS":
                # Previous recovery attempt crashed or was interrupted mid-flight.
                # Never retry automatic market sell to prevent duplicate selling!
                raw_meta = (
                    dict(trade.get("raw_entry_order") or {})
                    if isinstance(trade.get("raw_entry_order"), dict)
                    else {}
                )
                raw_meta["requires_manual_review"] = True
                transitioned = transition_tokocrypto_state(
                    entry_oid,
                    from_state="SL_RECOVERY_IN_PROGRESS",
                    to_state="RECONCILIATION_REQUIRED",
                    fields={
                        "raw_entry_order": raw_meta,
                        "updated_at": now_iso,
                    },
                )
                if transitioned:
                    _send_toko_telegram(
                        f"⚠️ RECOVERY_INTERRUPTED: {sym}  "
                        f"Trade was in SL_RECOVERY_IN_PROGRESS from prior run.  "
                        f"Auto-retry blocked to prevent double sell — manual reconciliation required."
                    )

            elif oco_state == "RECONCILIATION_REQUIRED":
                raw_meta = (
                    dict(trade.get("raw_entry_order") or {})
                    if isinstance(trade.get("raw_entry_order"), dict)
                    else {}
                )
                already_alerted = bool(raw_meta.get("reconciliation_alert_sent"))
                raw_meta["requires_manual_review"] = True
                if not already_alerted:
                    raw_meta["reconciliation_alert_sent"] = True
                update_tokocrypto_by_order_id(
                    entry_oid,
                    {
                        "oco_state": "RECONCILIATION_REQUIRED",
                        "raw_entry_order": raw_meta,
                        "updated_at": now_iso,
                    },
                )
                if not already_alerted:
                    _send_toko_telegram(
                        f"⚠️ RECONCILIATION_REQUIRED: {sym}  "
                        f"OCO query failed or unrecognized state  "
                        f"flagged_at={now_iso}  do NOT auto-act"
                    )

    # ------------------------------------------------------------------
    # Internal: safe reconciliation & verified manual closure persistence
    # ------------------------------------------------------------------

    def _run_sell_inventory_gate(
        self,
        trade: dict,
        sym: str,
        *,
        oco_state_cur: str = "",
        allow_open_order_ids: tuple[str, ...] | set[str] = (),
        block_title: str,
        blocked_action: str,
        verbose: bool = False,
    ) -> dict | None:
        """
        Verify post-entry SELL orders and fills before submitting OCO or SL recovery.
        Returns sell_recon dict only when remaining_attributable_qty > 0 is proven.
        """
        verified_qty = _parse_nonneg_decimal(trade.get("verified_net_qty")) or Decimal("0")
        step_size = trade.get("step_size")
        if step_size is None:
            try:
                sym_info = self.client.get_symbol(sym)
                step_size = (
                    getattr(sym_info, "step_size", None)
                    if sym_info is not None
                    else None
                )
            except Exception:
                step_size = None

        sell_recon = reconcile_position_sell_inventory(
            self.client,
            trade,
            sym,
            verified_qty,
            step_size=step_size,
            allow_open_order_ids=allow_open_order_ids,
        )
        if sell_recon.get("transient"):
            if verbose:
                print(
                    f"  [{sym}] transient SELL-history query failure "
                    f"({sell_recon.get('reason')}); skipping submission this cycle."
                )
            return None
        if sell_recon.get("status") == "MANUAL_CLOSED":
            self._resolve_manual_close(trade, sell_recon)
            return None
        rem_attr = _parse_nonneg_decimal(sell_recon.get("remaining_attributable_qty"))
        if (
            not sell_recon.get("verified")
            or rem_attr is None
            or rem_attr <= Decimal("0")
        ):
            self._mark_reconciliation_required(
                trade,
                reason=str(sell_recon.get("reason") or "UNVERIFIED_SELL_INVENTORY"),
                alert_title=block_title,
                alert_body=(
                    f"Status: {sell_recon.get('status')} ({sell_recon.get('reason')})\n"
                    f"Position preserved in RECONCILIATION_REQUIRED; {blocked_action}."
                ),
                extra_raw_meta={
                    "sell_inventory_reconciliation": {
                        "status": str(sell_recon.get("status") or "UNVERIFIED_SELL_HISTORY"),
                        "reason": str(sell_recon.get("reason") or "UNVERIFIED_SELL_INVENTORY"),
                        "checked_at": datetime.now(timezone.utc).isoformat(),
                    }
                },
                oco_state_cur=oco_state_cur,
            )
            return None
        return sell_recon

    def _mark_reconciliation_required(
        self,
        trade: dict,
        *,
        reason: str,
        alert_title: str,
        alert_body: str,
        extra_raw_meta: dict | None = None,
        oco_state_cur: str = "",
    ) -> None:
        """Transition a position to RECONCILIATION_REQUIRED and alert at most once."""
        entry_oid = str(trade.get("entry_order_id", ""))
        now_iso = datetime.now(timezone.utc).isoformat()
        raw_meta = (
            dict(trade.get("raw_entry_order") or {})
            if isinstance(trade.get("raw_entry_order"), dict)
            else {}
        )
        already_alerted = bool(raw_meta.get("reconciliation_alert_sent"))
        raw_meta["requires_manual_review"] = True
        raw_meta["reconciliation_reason"] = reason
        if extra_raw_meta:
            raw_meta.update(extra_raw_meta)

        if oco_state_cur != "RECONCILIATION_REQUIRED" or not already_alerted:
            if str(trade.get("oco_claim_token") or "").strip():
                print(
                    f"  [{trade.get('symbol', '?')}] _mark_reconciliation_required skipped "
                    "(STALE_STATE: active oco_claim_token present on snapshot).",
                    flush=True,
                )
                return
            raw_meta["reconciliation_alert_sent"] = True
            try:
                esc_res = transition_tokocrypto_to_reconciliation_required(
                    entry_oid,
                    expected_oco_state=trade.get("oco_state"),
                    extra_fields={
                        "raw_entry_order": raw_meta,
                        "updated_at": now_iso,
                    },
                    allow_tokenless_pending=False,
                )
            except Exception as esc_exc:
                esc_res = {"status": "ERROR", "reason": str(esc_exc)}
            esc_status = str((esc_res or {}).get("status") or "UNKNOWN").strip().upper()
            if esc_status == "UPDATED":
                if not already_alerted:
                    _send_toko_telegram(f"{alert_title}\n{alert_body}")
            elif esc_status == "STALE_STATE":
                print(
                    f"  [{trade.get('symbol', '?')}] _mark_reconciliation_required skipped "
                    "(STALE_STATE); preserving concurrent state/claim owner.",
                    flush=True,
                )
            else:
                esc_reason = esc_res.get("reason", "") if isinstance(esc_res, dict) else ""
                print(
                    f"  [{trade.get('symbol', '?')}] 🚨 _mark_reconciliation_required failed/ambiguous "
                    f"({esc_status}: {esc_reason}); failing closed without retry.",
                    flush=True,
                )
                _send_toko_telegram(
                    f"🚨 RECONCILIATION ESCALATION AMBIGUOUS: {trade.get('symbol', '?')}\n"
                    f"Status={esc_status} ({str(esc_reason)[:120]})\n"
                    f"Original trigger: {reason}; manual verification required."
                )

    def _resolve_manual_close(self, trade: dict, sell_recon: dict) -> None:
        """
        Persist verified MANUAL_CLOSED outcome ONLY after exchange order + fill
        reconciliation proves remaining attributable quantity is zero with complete
        non-mixed manual exit accounting.
        """
        sym = trade.get("symbol", "?")
        entry_oid = str(trade.get("entry_order_id", ""))
        cur_exit = str(trade.get("exit_status") or "").upper()
        if cur_exit in ("TP_HIT", "SL_HIT", "MANUAL_CLOSED", "CLOSED", "CANCELED", "REJECTED", "EXPIRED"):
            return

        manual_qty_dec = _parse_nonneg_decimal(sell_recon.get("manual_sell_qty")) or Decimal("0")
        bot_qty_dec = _parse_nonneg_decimal(sell_recon.get("bot_sell_qty")) or Decimal("0")
        unrounded_rem = sell_recon.get("unrounded_remaining_qty")
        avg_price_dec = _parse_nonneg_decimal(sell_recon.get("avg_manual_sell_price"))
        exit_time_ms = int(sell_recon.get("last_manual_sell_time_ms") or 0)
        recon_status = str(sell_recon.get("status") or "").upper()

        if (
            not sell_recon.get("verified")
            or recon_status != "MANUAL_CLOSED"
            or manual_qty_dec <= Decimal("0")
            or bot_qty_dec > Decimal("0")
            or (unrounded_rem is not None and unrounded_rem < Decimal("0"))
            or avg_price_dec is None
            or avg_price_dec <= Decimal("0")
            or exit_time_ms <= 0
        ):
            # Fail closed: never mark MANUAL_CLOSED without complete non-mixed SELL proof
            self._mark_reconciliation_required(
                trade,
                reason=str(sell_recon.get("reason") or "MANUAL_CLOSE_PROOF_MISSING"),
                alert_title=f"⚠️ MANUAL CLOSE UNVERIFIED: {sym}",
                alert_body="Refusing MANUAL_CLOSED without complete verified manual SELL order/fill proof.",
                oco_state_cur=str(trade.get("oco_state") or "").upper(),
            )
            return

        now_iso = datetime.now(timezone.utc).isoformat()
        exit_price = float(avg_price_dec)
        exit_qty = float(manual_qty_dec)
        entry_fill_price = float(
            trade.get("entry_fill_price") or trade.get("entry_price") or 0
        )
        exec_quote_mc = _parse_nonneg_decimal(trade.get("entry_executed_quote_idr"))
        entry_notional_idr = float(
            exec_quote_mc
            if exec_quote_mc is not None and exec_quote_mc > Decimal("0")
            else (trade.get("entry_notional_idr") or (entry_fill_price * exit_qty))
        )
        if (
            trade.get("quantity_contract_version") == 1
            and exec_quote_mc is not None
            and exec_quote_mc > Decimal("0")
            and avg_price_dec > Decimal("0")
            and manual_qty_dec > Decimal("0")
        ):
            realized_pnl_idr = float((avg_price_dec * manual_qty_dec) - exec_quote_mc)
        else:
            realized_pnl_idr = (
                (exit_price - entry_fill_price) * exit_qty
                if exit_price > 0 and entry_fill_price > 0
                else 0.0
            )
        realized_pnl_pct = (
            (realized_pnl_idr / entry_notional_idr * 100)
            if entry_notional_idr and exit_price > 0
            else 0.0
        )

        time_to_res = None
        entry_fill_ms = trade.get("entry_fill_time")
        if entry_fill_ms:
            try:
                time_to_res = max(0, (exit_time_ms - int(entry_fill_ms)) // 1000)
            except (TypeError, ValueError):
                time_to_res = None

        raw_exit_detail = {
            "manual_close_evidence": {
                "verified": True,
                "manual_sell_order_ids": list(sell_recon.get("manual_sell_order_ids") or []),
                "manual_sell_trade_ids": list(sell_recon.get("manual_sell_trade_ids") or []),
                "bot_sell_order_ids": list(sell_recon.get("bot_sell_order_ids") or []),
                "verified_net_buy_qty": str(sell_recon.get("verified_net_buy_qty", "0")),
                "manual_sell_qty": str(sell_recon.get("manual_sell_qty", "0")),
                "bot_sell_qty": str(sell_recon.get("bot_sell_qty", "0")),
                "verified_post_entry_sell_qty": str(
                    sell_recon.get("verified_post_entry_sell_qty", "0")
                ),
                "remaining_attributable_qty": str(
                    sell_recon.get("remaining_attributable_qty", "0")
                ),
                "is_residual_dust": bool(sell_recon.get("is_residual_dust", False)),
                "avg_manual_sell_price": (
                    str(avg_price_dec) if avg_price_dec is not None else None
                ),
                "reconciled_at": now_iso,
            }
        }

        update_payload: dict = {
            "exit_status": "MANUAL_CLOSED",
            "oco_state": "MANUAL_CLOSED",
            "exit_reason": "MANUAL_SELL_RECONCILED",
            "exit_time": exit_time_ms,
            "time_to_resolution_sec": time_to_res,
            "raw_exit_detail": raw_exit_detail,
            "updated_at": now_iso,
        }
        if exit_price > 0:
            update_payload["exit_price"] = exit_price
            update_payload["realized_pnl_idr"] = round(realized_pnl_idr, 2)
            update_payload["realized_pnl_pct"] = round(realized_pnl_pct, 4)

        try:
            update_tokocrypto_by_order_id(entry_oid, update_payload)
        except Exception as mc_exc:
            err_txt = str(mc_exc)
            if "CRITICAL PRODUCTION DATABASE WRITE BLOCKED" in err_txt:
                raise
            if "OWNERSHIP_CONTRACT_VIOLATION" in err_txt and "immutable" in err_txt.lower():
                release_entry_submission(sym)
                release_oco_submission(entry_oid)
                return
            raise
        release_entry_submission(sym)
        release_oco_submission(entry_oid)

        manual_oids = ", ".join(sell_recon.get("manual_sell_order_ids") or []) or "?"
        pnl_str = (
            f"  PnL: Rp {realized_pnl_idr:+,.0f}"
            if exit_price > 0 and entry_fill_price > 0
            else ""
        )
        _send_toko_telegram(
            f"ℹ️ MANUAL CLOSE RECONCILED: {sym}\n"
            f"Verified manual SELL qty={manual_qty_dec} (orders: {manual_oids})\n"
            f"Remaining attributable qty=0{pnl_str}"
        )

    # ------------------------------------------------------------------
    # Internal: resolve TP or SL exit
    # ------------------------------------------------------------------

    def _resolve_exit(self, trade: dict, state_dict: dict) -> None:
        """
        Persist exit outcome and send Telegram for a confirmed TP or SL hit.

        exit_price ALWAYS from state_dict["exit_price"], which was populated
        from executedPrice in the order detail — never from get_ticker().
        """
        sym = trade.get("symbol", "?")
        # Idempotency guard: if position is already resolved, do NOT re-process or duplicate alerts
        if str(trade.get("exit_status") or "").upper() in (
            "TP_HIT",
            "SL_HIT",
            "MANUAL_CLOSED",
            "CLOSED",
            "CANCELED",
            "REJECTED",
            "EXPIRED",
        ):
            print(
                f"  [{sym}] Position already resolved as {trade.get('exit_status')}. Skipping redundant exit resolution."
            )
            return

        is_tp = state_dict["state"] == "TP_HIT"
        exit_price = float(state_dict["exit_price"] or 0)
        entry_oid = str(trade.get("entry_order_id", ""))
        now_iso = datetime.now(timezone.utc).isoformat()
        raw_exit_key = "raw_tp" if is_tp else "raw_sl"
        raw_exit_detail = state_dict.get(raw_exit_key, {})
        if not isinstance(raw_exit_detail, dict):
            raw_exit_detail = {}

        entry_fill_price = float(
            trade.get("entry_fill_price") or trade.get("entry_price") or 0
        )
        exec_qty_exit = _parse_nonneg_decimal(trade.get("entry_executed_qty"))
        exec_quote_exit = _parse_nonneg_decimal(trade.get("entry_executed_quote_idr"))
        raw_detail_exit_qty = _parse_nonneg_decimal(raw_exit_detail.get("executedQty"))
        state_exit_qty_dec = _parse_nonneg_decimal(state_dict.get("exit_qty"))
        fallback_entry_qty = (
            float(exec_qty_exit)
            if exec_qty_exit is not None and exec_qty_exit > Decimal("0")
            else float(trade.get("entry_qty") or 0)
        )
        exit_qty = float(state_dict.get("exit_qty") or fallback_entry_qty or 0)
        entry_notional_idr = float(
            exec_quote_exit
            if exec_quote_exit is not None and exec_quote_exit > Decimal("0")
            else (trade.get("entry_notional_idr") or (entry_fill_price * exit_qty))
        )

        actual_exit_qty_dec = (
            state_exit_qty_dec
            if state_exit_qty_dec is not None and state_exit_qty_dec > Decimal("0")
            else (
                raw_detail_exit_qty
                if raw_detail_exit_qty is not None and raw_detail_exit_qty > Decimal("0")
                else exec_qty_exit
            )
        )
        if (
            trade.get("quantity_contract_version") == 1
            and exec_quote_exit is not None
            and exec_quote_exit > Decimal("0")
            and exit_price > 0
            and actual_exit_qty_dec is not None
            and actual_exit_qty_dec > Decimal("0")
        ):
            explicit_exit_quote: Decimal | None = None
            for eqk in ("executedQuoteQty", "cummulativeQuoteQty", "cumQuote"):
                cand_eq = _parse_nonneg_decimal(raw_exit_detail.get(eqk))
                if cand_eq is not None and cand_eq > Decimal("0"):
                    explicit_exit_quote = cand_eq
                    break
            exit_px_dec = _parse_nonneg_decimal(state_dict.get("exit_price")) or Decimal(str(exit_price))
            implied_exit_quote = exit_px_dec * actual_exit_qty_dec
            if (
                explicit_exit_quote is not None
                and abs(explicit_exit_quote - implied_exit_quote) <= max(Decimal("2"), implied_exit_quote * Decimal("0.005"))
            ):
                exit_proceeds_dec = explicit_exit_quote
            else:
                exit_proceeds_dec = implied_exit_quote
            realized_pnl_idr = float(exit_proceeds_dec - exec_quote_exit)
        else:
            realized_pnl_idr = (exit_price - entry_fill_price) * exit_qty
        realized_pnl_pct = (
            (realized_pnl_idr / entry_notional_idr * 100) if entry_notional_idr else 0.0
        )

        ref_price = float(
            trade.get("tp_price") if is_tp else trade.get("sl_price") or 0
        )
        slippage_pct = (
            ((exit_price - ref_price) / ref_price * 100) if ref_price else 0.0
        )
        slip_flagged = state_dict.get("slippage_flagged", False)

        # exit_time is bigint (epoch ms) in Supabase — match entry_fill_time pattern
        exit_time_ms = int(
            raw_exit_detail.get("createTime") or raw_exit_detail.get("time") or 0
        )
        if exit_time_ms == 0:
            import time as _time

            exit_time_ms = int(_time.time() * 1000)

        time_to_res = None
        entry_fill_ms = trade.get("entry_fill_time")
        if entry_fill_ms:
            try:
                time_to_res = max(0, (exit_time_ms - int(entry_fill_ms)) // 1000)
            except (TypeError, ValueError):
                time_to_res = None

        exit_reason = state_dict.get("exit_reason") or "OCO_TRIGGERED"
        try:
            update_tokocrypto_by_order_id(
                entry_oid,
                {
                    "exit_status": "TP_HIT" if is_tp else "SL_HIT",
                    "exit_reason": exit_reason,
                    "exit_price": exit_price,
                    "exit_time": exit_time_ms,
                    "time_to_resolution_sec": time_to_res,
                    "realized_pnl_idr": round(realized_pnl_idr, 2),
                    "realized_pnl_pct": round(realized_pnl_pct, 4),
                    "exit_fill_slippage_pct": round(slippage_pct, 4),
                    "exit_fill_slippage_flagged": slip_flagged,
                    "raw_exit_detail": raw_exit_detail,
                    "oco_state": "TP_HIT" if is_tp else "SL_HIT",
                    "updated_at": now_iso,
                },
            )
        except Exception as ex_upd_err:
            err_txt = str(ex_upd_err)
            if "CRITICAL PRODUCTION DATABASE WRITE BLOCKED" in err_txt:
                raise
            if "OWNERSHIP_CONTRACT_VIOLATION" in err_txt and "immutable" in err_txt.lower():
                release_entry_submission(sym)
                return
            raise
        release_entry_submission(sym)

        if is_tp:
            label = "✅ TP"
        elif exit_reason == "EMERGENCY_SL_MARKET":
            label = "🚨 EMERGENCY SL"
        else:
            label = "🔴 SL"
        slip_label = "slippage flagged" if slip_flagged else "clean"

        _send_toko_telegram(
            f"{label} HIT: {sym}  "
            f"exit={exit_price:,.0f}  PnL: Rp {realized_pnl_idr:+,.0f}  "
            f"({slip_label})"
        )

        if slip_flagged:
            _send_toko_telegram(
                f"⚠️ Slippage flag: {sym}  "
                f"exit={exit_price:,.0f}  ref={ref_price:,.0f}  "
                f"slip={slippage_pct:.4f}%  "
                f"threshold={'0.1%' if is_tp else '0.3%'}"
            )
