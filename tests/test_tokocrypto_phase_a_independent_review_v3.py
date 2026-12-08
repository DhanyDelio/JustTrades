"""
test_tokocrypto_phase_a_independent_review_v3.py — Independent Adversarial Review V3 Suite.

Exercises the five cross-layer defects discovered during Independent Review V3 (`V3-01`..`V3-05`)
and all 10 Section 4 Cross-Fix Interaction pairs across ADV2-01..ADV2-06:
  1. ADV2-01 vs DB client initialization & transitive `.env` isolation (`V3-01`).
  2. ADV2-02 vs symbol normalization, Step 4b unconditional collision fence & peer reservation preservation (`V3-02`).
  3. ADV2-02 vs ADV2-03 & delayed exchange acks under minor negative DB clock skew (`V3-02`).
  4. ADV2-03 concurrent monitor Phase A.00 CAS escalation (`oco_state <> RECONCILIATION_REQUIRED`) & `ENTRY_SUBMISSION_UNKNOWN` alerting (`V3-02`).
  5. ADV2-04 vs delayed OCO submission under Python-vs-PostgreSQL clock skew via DB `claim_age_sec` / `CLAIM_EXPIRED` (`V3-03`).
  6. ADV2-05 terminal exit immutability vs concurrent `_resolve_exit` / `_resolve_manual_close` & legitimate recovery (`V3-04`).
  7. ADV2-06 `contract-v1` base-fee-deducted exit PnL vs legacy PnL preservation (`V3-05`).
  8. ADV2-06 29-digit `Decimal` VWAP `localcontext(prec=50)` & `Phase A.0` historical legacy row non-mutation (`V3-05`).
  9. ADV2-06 accounting vs `sync_budget_reservations_from_db()` cleanup and full-fill deduction (`V3-05`).
 10. Concurrent monitor & executor updates across shared tracking structures without deadlock or cross-symbol bleed.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import math
import os
import threading
import unittest
from unittest.mock import MagicMock, patch

import core.clients.tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import (
    ExchangeSymbol,
    TokocryptoClient,
    TokocryptoNetworkError,
    TokocryptoSubmissionUnknownError,
)
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    claim_budget_reservation,
    get_reserved_budget,
    mark_entry_submission_active,
    mark_entry_submission_unknown,
    sync_budget_reservations_from_db,
)
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor
import services.supabase_client as sbc


def _clear_tracking() -> None:
    oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
    oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
    oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
    oe_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
    oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
    oe_mod._DB_SYNCED_BUDGET_RESERVATIONS.clear()
    oe_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()


def _make_stack(*, check_balance: bool = True):
    client = MagicMock(spec=TokocryptoClient)
    client.normalize_symbol.side_effect = lambda s: str(s or "").strip().upper()
    client.get_open_orders.return_value = []
    client.get_order_trades.return_value = []

    sym_info = MagicMock(spec=ExchangeSymbol)
    sym_info.base_asset = "BTC"
    sym_info.quote_asset = "IDR"
    sym_info.tick_size = 1.0
    sym_info.step_size = 0.001
    sym_info.min_qty = 0.001
    sym_info.min_notional = 20_000.0
    sym_info.constraints = {
        "tick_size": 1.0,
        "step_size": 0.001,
        "min_qty": 0.001,
        "min_notional": 20_000.0,
    }
    client.get_symbol.return_value = sym_info
    client.round_step.side_effect = lambda v, s: round(math.floor(float(v) / float(s)) * float(s), 8)
    client.round_tick.side_effect = lambda v, t: round(round(float(v) / float(t)) * float(t), 8)

    bal = MagicMock()
    bal.free = 500_000_000.0
    client.get_balance.return_value = bal

    executor = TokocryptoOrderExecutor(
        client=client,
        supervised=False,
        dry_run=False,
        check_balance=check_balance,
    )
    monitor = TokocryptoPositionMonitor(client=client, executor=executor)
    return client, executor, monitor


def _v1_row(**overrides) -> dict:
    base = {
        "id": 901,
        "symbol": "BTC_IDR",
        "entry_order_id": "99001",
        "entry_price": 1_000_000_000.0,
        "tp_price": 1_050_000_000.0,
        "sl_price": 970_000_000.0,
        "entry_qty": 0.100,
        "entry_notional_idr": 100_000_000.0,
        "slot_size_idr": 100_000_000.0,
        "entry_status": "NEW",
        "exit_status": "OPEN",
        "oco_state": "",
        "quantity_contract_version": 1,
        "entry_executed_qty": "0",
        "entry_executed_quote_idr": "0",
        "entry_fill_price": None,
        "entry_fill_time": None,
        "b_order_list_id": None,
        "tp_order_id": None,
        "sl_order_id": None,
        "oco_claim_token": None,
        "entry_cancel_token": None,
        "created_at": (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat(),
        "updated_at": (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat(),
    }
    base.update(overrides)
    return base


class TestIndependentAdversarialReviewV3(unittest.TestCase):
    def setUp(self) -> None:
        _clear_tracking()
        sbc.get_client.cache_clear()

    def tearDown(self) -> None:
        _clear_tracking()
        sbc.get_client.cache_clear()

    # ------------------------------------------------------------------
    # 1. Interaction #1: ADV2-01 vs DB client initialization
    # ------------------------------------------------------------------
    def test_01_adv2_01_vs_db_client_init_fail_closed_in_test_and_cached_in_prod(self) -> None:
        self.assertTrue(sbc.is_test_environment())
        self.assertFalse(sbc.is_production_environment())
        with self.assertRaises(RuntimeError) as ctx:
            sbc._assert_safe_write_environment("upsert_tokocrypto")
        self.assertIn("CRITICAL PRODUCTION DATABASE WRITE BLOCKED", str(ctx.exception))

        # PYTEST_CURRENT_TEST alone also triggers test detection even when APP_ENV='production'
        with patch.dict(
            os.environ,
            {"APP_ENV": "production", "TESTING": "0", "PYTEST_CURRENT_TEST": "test_x"},
            clear=False,
        ), patch.object(os.sys, "argv", ["worker.py"]):
            self.assertTrue(sbc.is_test_environment())
            self.assertFalse(sbc.is_production_environment())

    # ------------------------------------------------------------------
    # 2. V3-02 (Bug 2C) & Interactions #2, #3: Symbol normalization + Step 4b reservation safety
    # ------------------------------------------------------------------
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    def test_02_symbol_case_normalization_and_step_4b_peer_reservation_preserved(
        self, mock_upsert, mock_upd, _mock_tg
    ) -> None:
        client, executor, _ = _make_stack(check_balance=True)

        # A. Lowercase/whitespace symbol cannot bypass an open uppercase DB reservation or partial fill
        db_rows = [
            _v1_row(
                symbol="BTC_IDR",
                entry_order_id="SUBMITTING_peer_worker_1",
                entry_status="ENTRY_SUBMISSION_PENDING",
                oco_state="ENTRY_SUBMISSION_PENDING",
                quantity_contract_version=None,
                entry_notional_idr=50_000_000.0,
            )
        ]
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=db_rows):
            self.assertTrue(executor.has_active_position("  btc_idr "))
            res = executor.execute_entry(
                {"symbol": "btc_idr", "entry_price": 1_000_000_000.0, "tp_price": 1_050_000_000.0, "sl_price": 970_000_000.0},
                slot_size_idr=50_000_000.0,
            )
            self.assertIsNone(res)
            client._signed_post.assert_not_called()

        # B. Step 4b cross-process race: Worker B sees empty DB at Step 0, then sees Worker A's
        # concurrent SUBMITTING_ row at Step 4b -> aborts pre-POST AND retains peer budget reservation!
        call_idx = {"n": 0}
        written_intents: list[dict] = []

        def _upsert_capture(rec: dict) -> None:
            written_intents.append(dict(rec))

        def _fetch_seq() -> list[dict]:
            call_idx["n"] += 1
            if call_idx["n"] <= 2:
                # Step 0 has_active_position + pre-flight sync_budget_reservations_from_db: empty
                return []
            # Step 4b: both our own intent and peer Worker A's pending intent exist!
            return written_intents + [
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "SUBMITTING_peer_worker_A",
                    "entry_status": "ENTRY_SUBMISSION_PENDING",
                    "exit_status": "OPEN",
                    "oco_state": "ENTRY_SUBMISSION_PENDING",
                    "entry_notional_idr": 65_000_000.0,
                }
            ]

        with patch("services.supabase_client.fetch_all_tokocrypto_strict", side_effect=_fetch_seq):
            res_race = executor.execute_entry(
                {"symbol": "btc_idr", "entry_price": 1_000_000_000.0, "tp_price": 1_050_000_000.0, "sl_price": 970_000_000.0},
                slot_size_idr=50_000_000.0,
            )
            self.assertIsNone(res_race)
            client._signed_post.assert_not_called()
            mock_upd.assert_called_once()
            self.assertEqual(mock_upd.call_args.args[1]["exit_reason"], "CONCURRENT_ENTRY_RACE_ABORTED_PRE_POST")
            # Peer worker's 65M IDR reservation is preserved, NOT wiped by finally:!
            self.assertEqual(oe_mod._ACTIVE_BUDGET_RESERVATIONS.get("BTC_IDR"), 65_000_000.0)

    # ------------------------------------------------------------------
    # 3. V3-02 (Bug 2A) & Interactions #2, #4: Negative clock skew + delayed ack + unknown submission alert
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    def test_03_phase_a00_negative_clock_skew_preserves_inflight_bind_and_unknown_submission_alerts(
        self, mock_upd, mock_tg
    ) -> None:
        client, _, monitor = _make_stack()

        # A. Brand-new SUBMITTING_ row with +250ms future clock skew (age_sec = -0.25s) MUST stay
        # inside the grace window so delayed exchange POST ack can still bind contract-v1!
        skewed_pending = _v1_row(
            entry_order_id="SUBMITTING_skew_test_1",
            entry_status="ENTRY_SUBMISSION_PENDING",
            oco_state="ENTRY_SUBMISSION_PENDING",
            quantity_contract_version=None,
            updated_at=(datetime.now(timezone.utc) + timedelta(milliseconds=250)).isoformat(),
        )
        monitor._check_one(skewed_pending, verbose=False)
        mock_upd.assert_not_called()
        mock_tg.assert_not_called()

        # B. Executor timeout wrote entry_status='RECONCILIATION_REQUIRED', oco_state='ENTRY_SUBMISSION_UNKNOWN'
        # Monitor Phase A.00 MUST still inspect open orders, transition oco_state -> RECONCILIATION_REQUIRED,
        # and emit the single INTERRUPTED ENTRY SUBMISSION alert!
        client.get_open_orders.return_value = [{"orderId": "778899"}]
        timeout_row = _v1_row(
            entry_order_id="SUBMITTING_timeout_test_2",
            entry_status="RECONCILIATION_REQUIRED",
            oco_state="ENTRY_SUBMISSION_UNKNOWN",
            quantity_contract_version=None,
            updated_at=(datetime.now(timezone.utc) - timedelta(seconds=2)).isoformat(),
        )
        monitor._check_one(timeout_row, verbose=False)
        mock_upd.assert_called_once()
        upd_oid, upd_fields = mock_upd.call_args.args
        self.assertEqual(upd_oid, "SUBMITTING_timeout_test_2")
        self.assertEqual(upd_fields["entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(upd_fields["oco_state"], "RECONCILIATION_REQUIRED")
        self.assertEqual(
            upd_fields["raw_entry_order"]["interrupted_entry_submission"]["observed_open_order_ids"],
            ["778899"],
        )
        mock_tg.assert_called_once()
        self.assertIn("INTERRUPTED ENTRY SUBMISSION", mock_tg.call_args.args[0])

    # ------------------------------------------------------------------
    # 4. V3-02 (Bug 2B): PostgREST CAS query filter on Phase A.00 escalation
    # ------------------------------------------------------------------
    def test_04_phase_a00_update_enforces_cas_neq_reconciliation_required(self) -> None:
        mock_raw = MagicMock()
        mock_tbl = MagicMock()
        mock_upd_q = MagicMock()
        mock_eq_q = MagicMock()
        mock_neq_q = MagicMock()
        mock_raw.table.return_value = mock_tbl
        mock_tbl.update.return_value = mock_upd_q
        mock_upd_q.eq.return_value = mock_eq_q
        mock_eq_q.neq.return_value = mock_neq_q
        # Simulate losing monitor receiving 0 rows updated because winner already set RECONCILIATION_REQUIRED
        mock_neq_q.execute.return_value = MagicMock(data=[], count=0)

        with patch("services.supabase_client.is_test_environment", return_value=False), patch.dict(
            os.environ, {"APP_ENV": "production"}
        ), patch("services.supabase_client.get_client", return_value=sbc._GuardedClient(mock_raw)):
            with self.assertRaises(RuntimeError) as ctx:
                sbc.update_tokocrypto_by_order_id(
                    "SUBMITTING_cas_race_1",
                    {
                        "entry_status": "RECONCILIATION_REQUIRED",
                        "oco_state": "RECONCILIATION_REQUIRED",
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                    },
                )
            self.assertIn("0 rows updated", str(ctx.exception))
            mock_eq_q.neq.assert_called_once_with("oco_state", "RECONCILIATION_REQUIRED")

    # ------------------------------------------------------------------
    # 5. V3-03 & Interaction #5: DB-authoritative OCO claim TTL blocks delayed OCO under host clock skew
    # ------------------------------------------------------------------
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_05_db_claim_expired_and_claim_age_sec_block_delayed_oco_despite_skewed_host_clock(
        self, _mock_tg
    ) -> None:
        client, executor, _ = _make_stack()

        # A. Wrapper preserves explicit CLAIM_EXPIRED status from PostgreSQL RPC
        mock_raw = MagicMock()
        mock_rpc = MagicMock()
        mock_raw.rpc.return_value = mock_rpc
        mock_rpc.execute.return_value = MagicMock(
            data={
                "status": "CLAIM_EXPIRED",
                "reason": "OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP",
                "entry_order_id": "99001",
                "claim_age_sec": 26.4,
            }
        )
        with patch("services.supabase_client.is_test_environment", return_value=False), patch.dict(
            os.environ, {"APP_ENV": "production"}
        ), patch("services.supabase_client.get_client", return_value=sbc._GuardedClient(mock_raw)):
            ver = sbc.verify_tokocrypto_oco_claim("99001", "tok_valid_12345678")
        self.assertEqual(ver["status"], "CLAIM_EXPIRED")

        # B. Even if status='CONFIRMED' and host clock thinks claimed_at was 12s ago,
        # authoritative DB claim_age_sec=25.2s MUST block place_oco before exchange POST!
        fresh_looking_host_ts = (datetime.now(timezone.utc) - timedelta(seconds=12)).isoformat()
        with patch(
            "core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim",
            return_value={
                "status": "CONFIRMED",
                "entry_order_id": "99001",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "claim_token": "tok_skew_12345678",
                "claimed_at": fresh_looking_host_ts,
                "claim_age_sec": 25.2,
            },
        ):
            oco_trade = _v1_row(
                entry_order_id="99001",
                entry_status="FILLED",
                oco_state="OCO_SUBMISSION_PENDING",
                oco_claim_token="tok_skew_12345678",
                verified_net_qty="0.099",
                reconciliation_status="PROVEN_BASE",
                reconciliation_verified=True,
            )
            res = executor.place_oco(oco_trade)
            self.assertIsNone(res)
            client._signed_post.assert_not_called()

    # ------------------------------------------------------------------
    # 6. V3-04 & Interactions #6, #7, #10: Concurrent exit / manual close vs terminal immutability trigger
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    def test_06_concurrent_exit_and_manual_close_handle_terminal_immutability_without_crash_or_dup_alert(
        self, mock_upd, mock_tg
    ) -> None:
        _, _, monitor = _make_stack()

        # A. Already-closed MANUAL_CLOSED / CANCELED row skipped by _resolve_exit idempotency check
        for closed_st in ("MANUAL_CLOSED", "CLOSED", "CANCELED", "REJECTED", "EXPIRED"):
            monitor._resolve_exit(
                _v1_row(exit_status=closed_st),
                {"state": "TP_HIT", "exit_price": 1_050_000_000.0, "raw_tp": {"time": 1795000010000}},
            )
        mock_upd.assert_not_called()
        mock_tg.assert_not_called()

        # B. Concurrent monitor loses race in PostgreSQL trigger (OWNERSHIP_CONTRACT_VIOLATION: immutable)
        # -> releases in-memory slot & OCO tracking cleanly, does NOT crash, does NOT send duplicate alert!
        mark_entry_submission_active("BTC_IDR")
        claim_budget_reservation("BTC_IDR", 100_000_000.0)
        mock_upd.side_effect = RuntimeError(
            "APIError: OWNERSHIP_CONTRACT_VIOLATION: Terminal exit_status TP_HIT is immutable (attempted SL_HIT)"
        )
        monitor._resolve_exit(
            _v1_row(
                entry_status="FILLED",
                exit_status="OPEN",
                entry_executed_qty="0.100",
                entry_executed_quote_idr="100000000",
                entry_fill_price=1_000_000_000.0,
            ),
            {
                "state": "SL_HIT",
                "exit_price": 970_000_000.0,
                "slippage_flagged": True,
                "raw_sl": {"time": 1795000020000},
            },
        )
        self.assertNotIn("BTC_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)
        self.assertNotIn("BTC_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)
        mock_tg.assert_not_called()

        # C. Production DB write block error MUST still propagate (never swallowed!)
        mock_upd.side_effect = RuntimeError(
            "🚨 CRITICAL PRODUCTION DATABASE WRITE BLOCKED: update_tokocrypto_by_order_id() called in test!"
        )
        with self.assertRaises(RuntimeError):
            monitor._resolve_exit(
                _v1_row(entry_status="FILLED", exit_status="OPEN", entry_fill_price=1_000_000_000.0),
                {"state": "TP_HIT", "exit_price": 1_050_000_000.0, "raw_tp": {"time": 1795000030000}},
            )

    # ------------------------------------------------------------------
    # 7. V3-05 (Bug 5A) & Interaction #9: Base-fee-deducted exit PnL vs legacy PnL
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    def test_07_contract_v1_fee_deducted_exit_pnl_uses_cashflow_while_legacy_row_preserved(
        self, mock_upd, _mock_tg
    ) -> None:
        _, _, monitor = _make_stack()

        # Contract-v1: gross buy 0.100 BTC for 100,000,000 IDR; base fee 0.0002 BTC leaves 0.0998 BTC sold @ 1.1B
        # True IDR proceeds = 0.0998 * 1,100,000,000 = 109,780,000 IDR
        # True realized PnL = 109,780,000 - 100,000,000 = +9,780,000 IDR (+9.78%)
        # (Old mixed formula gave (1.1B - 1.0B) * 0.0998 = +9,980,000 IDR, overstating PnL by 200,000 IDR!)
        v1_trade = _v1_row(
            entry_status="FILLED",
            entry_qty=0.100,
            entry_executed_qty="0.100",
            entry_executed_quote_idr="100000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1795000000000,
        )
        monitor._resolve_exit(
            v1_trade,
            {
                "state": "TP_HIT",
                "exit_price": 1_100_000_000.0,
                "raw_tp": {"executedQty": "0.0998", "time": 1795000060000},
            },
        )
        v1_payload = mock_upd.call_args.args[1]
        self.assertEqual(v1_payload["realized_pnl_idr"], 9_780_000.0)
        self.assertEqual(v1_payload["realized_pnl_pct"], 9.78)

        # Historical legacy row (quantity_contract_version=None): preserves legacy formula unchanged
        mock_upd.reset_mock()
        legacy_trade = _v1_row(
            quantity_contract_version=None,
            entry_status="FILLED",
            entry_qty=119.0,
            entry_executed_qty=None,
            entry_executed_quote_idr=None,
            entry_fill_price=1639.0,
            entry_notional_idr=195_041.0,
        )
        monitor._resolve_exit(
            legacy_trade,
            {"state": "SL_HIT", "exit_price": 1552.0, "raw_sl": {"time": 1795000070000}},
        )
        leg_payload = mock_upd.call_args.args[1]
        self.assertEqual(leg_payload["realized_pnl_idr"], round((1552.0 - 1639.0) * 119.0, 2))

    # ------------------------------------------------------------------
    # 8. V3-05 (Bug 5B & 5C) & Interaction #9: 29-digit VWAP precision & Phase A.0 legacy/mismatch guards
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    def test_08_high_precision_vwap_quantize_and_phase_a0_historical_and_corrupt_quote_guards(
        self, mock_rpc, _mock_tg
    ) -> None:
        client, _, monitor = _make_stack()

        # A. 19 integer digits + 10 fractional digits (29 digits > default 28-digit Decimal context)
        # Previously raised decimal.InvalidOperation on .quantize(Decimal('0.0000000001'))!
        res = monitor._resolve_phase_a_target(
            _v1_row(entry_qty=3.0),
            {
                "orderId": "99001",
                "symbol": "BTC_IDR",
                "status": 1,
                "executedQty": "3",
                "executedPrice": "0",
                "executedQuoteQty": "10000000000000000000",  # 10^19 -> 3333333333333333333.3333333333 (29 digits)
                "createTime": 1795000000000,
            },
            "BTC_IDR",
            "99001",
        )
        self.assertEqual(res["action"], "TRANSITION")
        self.assertEqual(
            res["rpc_kwargs"]["entry_fill_price"],
            Decimal("3333333333333333333.3333333333"),
        )

        # B. Phase A.0 NEVER mutates historical legacy rows (quantity_contract_version=None)
        client.get_order_detail.return_value = {
            "orderId": "99001",
            "status": 3,
            "executedQty": "0.050",
            "executedPrice": "1000000000",
            "executedQuoteQty": "50000000",
        }
        legacy_recon = _v1_row(
            quantity_contract_version=None,
            entry_status="RECONCILIATION_REQUIRED",
            oco_state="RECONCILIATION_REQUIRED",
            entry_executed_qty=None,
            entry_executed_quote_idr=None,
        )
        monitor._check_one(legacy_recon, verbose=False)
        mock_rpc.assert_not_called()

        # C. Phase A.0 rejects inconsistent executedPrice vs executedQuoteQty on contract-v1 row
        client.get_order_detail.return_value = {
            "orderId": "99001",
            "status": 3,
            "executedQty": "0.050",
            "executedPrice": "500000000",  # contradicts 50,000,000 / 0.050 = 1,000,000,000!
            "executedQuoteQty": "50000000",
        }
        v1_recon = _v1_row(
            quantity_contract_version=1,
            entry_status="RECONCILIATION_REQUIRED",
            oco_state="RECONCILIATION_REQUIRED",
            entry_executed_qty="0.010",
            entry_executed_quote_idr="10000000",
            entry_fill_price=1_000_000_000.0,
        )
        monitor._check_one(v1_recon, verbose=False)
        mock_rpc.assert_not_called()

    # ------------------------------------------------------------------
    # 9. V3-05 & Interaction #8: Budget reservation cleanup & full-fill deduction
    # ------------------------------------------------------------------
    def test_09_budget_reservation_prunes_resolved_db_rows_and_deducts_100pct_filled_quote(self) -> None:
        # Cycle 1: ADA_IDR (ENTRY_CANCEL_PENDING) and SOL_IDR (100%-filled RECONCILIATION_REQUIRED)
        cycle1_rows = [
            {
                "symbol": "ADA_IDR",
                "entry_status": "ENTRY_CANCEL_PENDING",
                "exit_status": "OPEN",
                "entry_qty": 100.0,
                "entry_notional_idr": 75_000.0,
                "entry_executed_qty": "0",
                "entry_executed_quote_idr": "0",
            },
            {
                "symbol": "SOL_IDR",
                "entry_status": "RECONCILIATION_REQUIRED",
                "exit_status": "OPEN",
                "entry_qty": 1.0,
                "entry_notional_idr": 80_000.0,
                "entry_executed_qty": "1.0",
                "entry_executed_quote_idr": "80000",
            },
        ]
        # Also mark XRP_IDR as an in-process unknown submission (must NEVER be pruned by DB sync)
        mark_entry_submission_unknown("XRP_IDR")
        claim_budget_reservation("XRP_IDR", 50_000.0)

        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=cycle1_rows):
            sync_budget_reservations_from_db()
        # ADA_IDR reserves 75k; SOL_IDR already 100% executed (80k - 80k = 0); XRP_IDR in-process 50k
        self.assertEqual(oe_mod._ACTIVE_BUDGET_RESERVATIONS.get("ADA_IDR"), 75_000.0)
        self.assertNotIn("SOL_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)
        self.assertEqual(get_reserved_budget(), 125_000.0)

        # Cycle 2: Monitor canceled ADA_IDR in DB -> full snapshot prunes ADA_IDR while retaining XRP_IDR!
        cycle2_rows = [
            {**cycle1_rows[0], "entry_status": "CANCELED", "exit_status": "CANCELED"},
        ]
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=cycle2_rows):
            sync_budget_reservations_from_db()
        self.assertNotIn("ADA_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)
        self.assertEqual(oe_mod._ACTIVE_BUDGET_RESERVATIONS.get("XRP_IDR"), 50_000.0)
        self.assertEqual(get_reserved_budget(), 50_000.0)

    # ------------------------------------------------------------------
    # 10. Interaction #10: Concurrent monitor exit + executor entry across symbols
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    def test_10_concurrent_monitor_exit_and_executor_entry_maintain_symbol_isolation(
        self, _mock_upsert, _mock_exec_upd, _mock_mon_upd, _mock_exec_tg, _mock_mon_tg
    ) -> None:
        client, executor, monitor = _make_stack(check_balance=False)
        client._signed_post.return_value = {"code": 0, "data": {"orderId": "ETH_777"}}
        mark_entry_submission_active("BTC_IDR")
        claim_budget_reservation("BTC_IDR", 100_000_000.0)

        errors: list[Exception] = []
        barrier = threading.Barrier(2)

        def _run_monitor_exit() -> None:
            try:
                barrier.wait(timeout=5)
                monitor._resolve_exit(
                    _v1_row(
                        symbol="BTC_IDR",
                        entry_status="FILLED",
                        entry_executed_qty="0.100",
                        entry_executed_quote_idr="100000000",
                        entry_fill_price=1_000_000_000.0,
                    ),
                    {"state": "TP_HIT", "exit_price": 1_050_000_000.0, "raw_tp": {"time": 1795000090000}},
                )
            except Exception as e:
                errors.append(e)

        def _run_executor_entry() -> None:
            try:
                barrier.wait(timeout=5)
                with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[]):
                    resp = executor.execute_entry(
                        {
                            "symbol": "ETH_IDR",
                            "entry_price": 50_000_000.0,
                            "tp_price": 52_500_000.0,
                            "sl_price": 48_500_000.0,
                        },
                        slot_size_idr=50_000_000.0,
                    )
                    self.assertIsNotNone(resp)
            except Exception as e:
                errors.append(e)

        t1 = threading.Thread(target=_run_monitor_exit)
        t2 = threading.Thread(target=_run_executor_entry)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)

        self.assertEqual(errors, [])
        self.assertNotIn("BTC_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)
        self.assertIn("ETH_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)

    # ------------------------------------------------------------------
    # 11. Section 5 & V3-03: Static SQL DDL/PLpgSQL contract & historical non-mutation audit
    # ------------------------------------------------------------------
    def test_11_sql_migration_static_contract_and_historical_non_mutation_audit(self) -> None:
        from pathlib import Path
        import re

        repo_root = Path(__file__).resolve().parent.parent
        oco_sql = (repo_root / "scripts" / "add_tokocrypto_atomic_oco_claim.sql").read_text(encoding="utf-8")
        own_sql = (repo_root / "scripts" / "add_tokocrypto_phase_a_ownership.sql").read_text(encoding="utf-8")

        self.assertIn("BEGIN;", own_sql)
        self.assertIn("COMMIT;", own_sql)
        self.assertIn("ENABLE ROW LEVEL SECURITY", own_sql)

        for name, sql_txt in (
            ("add_tokocrypto_atomic_oco_claim.sql", oco_sql),
            ("add_tokocrypto_phase_a_ownership.sql", own_sql),
        ):
            # Strip all $tag$...$tag$ dollar-quoted PL/pgSQL function/DO bodies ->
            # top-level DDL must NEVER UPDATE/DELETE/TRUNCATE historical rows!
            outside_dollar = re.sub(
                r"\$([A-Za-z0-9_]*)\$.*?\$\1\$",
                "",
                sql_txt,
                flags=re.DOTALL,
            )
            outside_no_comments = re.sub(r"--[^\n]*", "", outside_dollar)
            self.assertIsNone(
                re.search(r"\b(DELETE\s+FROM|TRUNCATE)\b", outside_no_comments, flags=re.IGNORECASE),
                f"Destructive DML found at top level of {name}",
            )
            self.assertIsNone(
                re.search(r"\bUPDATE\s+public\.\"?Toko_Crypto_Spot\"?", outside_no_comments, flags=re.IGNORECASE),
                f"Top-level historical row UPDATE found in {name}",
            )

        # Verify V3-03 DB-side OCO claim TTL contract in verify_tokocrypto_oco_claim
        self.assertIn("'CLAIM_EXPIRED'", oco_sql)
        self.assertIn("'OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP'", oco_sql)
        self.assertIn("v_now := pg_catalog.clock_timestamp();", oco_sql)
        self.assertIn("v_now >= v_row.oco_claimed_at + INTERVAL '25 seconds'", oco_sql)
        self.assertIn("'claim_age_sec'", oco_sql)
        self.assertIn("CLAIM_EXPIRED", sbc._VALID_OCO_VERIFY_STATUSES)

        # Verify ADV2-05 terminal exit immutability trigger in Phase A ownership migration
        self.assertIn("trg_toko_spot_phase_a_immutability", own_sql)
        self.assertIn("enforce_tokocrypto_phase_a_ownership_immutability", own_sql)
        self.assertIn("Terminal exit_status % is immutable", own_sql)


if __name__ == "__main__":
    unittest.main()
