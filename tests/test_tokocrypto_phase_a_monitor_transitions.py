"""
test_tokocrypto_phase_a_monitor_transitions.py — Component 3 unit & contract tests.

Verifies Position Monitor Phase A Transition RPC Wiring (`transition_tokocrypto_phase_a_entry`):
  1. Confirmed fill -> FILLED + OCO_NOT_ATTEMPTED (fee_verified=True, entry_qty immutable,
     exact Decimal executed_qty & executed_quote_idr, hands off cleanly to Phase B OCO).
  2. Partial fill -> PARTIALLY_FILLED + OPEN + '' (entry_qty untouched, no OCO placed).
  3. Zero fill working order -> no DB write; zero-qty regression on partial row -> STALE_OBSERVATION.
  4. Canceled / rejected / expired entry (0 fill -> terminal zero-fill + slot released;
     partial fill remainder canceled -> RECONCILIATION_REQUIRED + OPEN, slot retained).
  5. Ambiguous exchange result (-2013 not found, missing executedPrice/quote, status=2 with 0 qty,
     missing timestamp, unverified commission -> never infers fill from limit price or origQty).
  6. Stale observation (executedQty or executedQuoteQty regression -> ignored fail-closed).
  7. Conflicting OCO / claim / cancel-lease state -> never overwritten by Phase A transition.
  8. Reconciliation-required state -> never downgraded; advances paired execution evidence monotonically.
  9. Duplicate monitor cycle -> ALREADY_APPLIED suppresses duplicate Telegram notifications.
  10. RPC UNKNOWN and deterministic ERROR / INVALID_STATE -> fail-closed, no retry, no slot release, no OCO.
  11. Excluded Trade #35 (926294631 / 884072419 / id=35 VIRTUAL_IDR) & SUBMITTING_% placeholders untouched.

NOTE: Local unit/mocked tests (NOT real PostgreSQL integration tests).
"""

from __future__ import annotations

import sys
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import (
    ExchangeSymbol,
    TokocryptoAPIError,
    TokocryptoClient,
    TokocryptoNetworkError,
)
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    mark_entry_submission_active,
)
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor


def _make_monitor_stack() -> tuple[MagicMock, TokocryptoOrderExecutor, TokocryptoPositionMonitor]:
    client = MagicMock(spec=TokocryptoClient)
    client.normalize_symbol = TokocryptoClient.normalize_symbol
    client.round_step = TokocryptoClient.round_step
    client.round_tick = TokocryptoClient.round_tick
    sym = MagicMock(spec=ExchangeSymbol)
    sym.step_size = 0.001
    sym.tick_size = 100.0
    sym.min_qty = 0.001
    sym.min_notional = 10_000.0
    sym.oco_enabled = True
    client.get_symbol.return_value = sym
    client.get_open_orders.return_value = []
    client.get_order_history.return_value = []
    client.get_order_trades.return_value = []
    client.get_symbols.return_value = [
        {"symbol": "BTC_IDR", "base_asset": "BTC", "quote_asset": "IDR"},
        {"symbol": "ETH_IDR", "base_asset": "ETH", "quote_asset": "IDR"},
        {"symbol": "VIRTUAL_IDR", "base_asset": "VIRTUAL", "quote_asset": "IDR"},
    ]
    executor = TokocryptoOrderExecutor(
        client, supervised=False, trading_phase="PHASE_3", dry_run=False
    )
    monitor = TokocryptoPositionMonitor(client, executor)
    return client, executor, monitor


def _contract_v1_trade(**overrides) -> dict:
    base = {
        "id": 501,
        "symbol": "BTC_IDR",
        "entry_order_id": "77001",
        "entry_status": "NEW",
        "exit_status": "OPEN",
        "oco_state": "",
        "quantity_contract_version": 1,
        "entry_qty": 0.100,
        "entry_price": 1_000_000_000.0,
        "entry_notional_idr": 100_000_000.0,
        "entry_executed_qty": "0",
        "entry_executed_quote_idr": "0",
        "tp_price": 1_040_000_000.0,
        "sl_price": 970_000_000.0,
        "b_order_list_id": "",
        "tp_order_id": "",
        "sl_order_id": "",
    }
    base.update(overrides)
    return base


class TestComponent3MonitorTransitions(unittest.TestCase):
    def setUp(self) -> None:
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()

    def tearDown(self) -> None:
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()

    # ------------------------------------------------------------------
    # 1. Confirmed fill -> FILLED + OCO_NOT_ATTEMPTED, entry_qty immutable
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission")
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_01_confirmed_fill_uses_phase_a_rpc_preserves_entry_qty_and_hands_off_to_oco(
        self, mock_tg, mock_direct_upd, mock_rpc, mock_oco_claim
    ) -> None:
        client, executor, monitor = _make_monitor_stack()
        # Fill is 0.0996 out of 0.100 (within step_size=0.001 -> full fill!), entry_qty MUST stay 0.100
        trade = _contract_v1_trade(entry_qty=0.100)
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "symbol": "BTC_IDR",
            "status": 2,
            "executedQty": "0.0996",
            "executedPrice": "999500000",
            "executedQuoteQty": "99550200",
            "cfxFee": "0",
            "taxFee": "0",
            "taxFeeAsset": "IDR",
            "createTime": 1791000000000,
            "time": 1791000001000,
        }
        client.get_order_trades.return_value = [
            {
                "tradeId": 9001,
                "orderId": "77001",
                "symbol": "BTC_IDR",
                "qty": "0.0996",
                "price": "999500000",
                "commission": "0",
                "commissionAsset": "IDR",
                "isBuyer": True,
            }
        ]
        mock_rpc.return_value = {
            "status": "UPDATED",
            "entry_order_id": "77001",
            "current_entry_status": "FILLED",
            "current_exit_status": "OPEN",
            "current_oco_state": "OCO_NOT_ATTEMPTED",
        }
        mock_oco_claim.side_effect = lambda oid, claim_token, **kw: {
            "status": "CLAIMED",
            "entry_order_id": oid,
            "claim_token": claim_token,
        }

        with patch.object(executor, "place_oco", return_value={"bOrderListId": "555"}) as mock_oco:
            monitor._check_one(trade, verbose=False)

        mock_direct_upd.assert_not_called()
        mock_rpc.assert_called_once()
        kw = mock_rpc.call_args.kwargs
        self.assertEqual(kw["expected_entry_statuses"], ["NEW"])
        self.assertEqual(kw["target_entry_status"], "FILLED")
        self.assertEqual(kw["target_exit_status"], "OPEN")
        self.assertEqual(kw["target_oco_state"], "OCO_NOT_ATTEMPTED")
        self.assertEqual(kw["executed_qty"], Decimal("0.0996"))
        self.assertEqual(kw["executed_quote_idr"], Decimal("99550200"))
        self.assertEqual(kw["entry_fill_price"], Decimal("999500000"))
        self.assertEqual(kw["entry_fill_time"], 1791000000000)
        self.assertEqual(kw["step_size"], Decimal("0.001"))
        self.assertTrue(kw["fee_verified"])

        # Phase B receives immutable entry_qty=0.100 AND verified_net_qty='0.0996'
        mock_oco.assert_called_once()
        passed_trade = mock_oco.call_args.args[0]
        self.assertEqual(passed_trade["entry_qty"], 0.100)
        self.assertEqual(passed_trade["entry_executed_qty"], "0.0996")
        self.assertEqual(passed_trade["verified_net_qty"], "0.0996")
        mock_tg.assert_called()

    # ------------------------------------------------------------------
    # 2 & 3. Partial fill + working zero-fill
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_02_partial_fill_and_zero_fill_working(self, mock_tg, mock_rpc) -> None:
        client, executor, monitor = _make_monitor_stack()
        trade = _contract_v1_trade()

        # Case A: Zero fill working (status=0, executedQty=0) -> zero RPC call
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 0,
            "executedQty": "0",
            "price": "1000000000",
        }
        monitor._check_one(trade, verbose=False)
        mock_rpc.assert_not_called()

        # Case B: Active partial fill (0.040 < 0.100) -> PARTIALLY_FILLED, no OCO
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 1,
            "executedQty": "0.040",
            "executedPrice": "1000000000",
            "executedQuoteQty": "40000000",
            "createTime": 1791000000000,
        }
        mock_rpc.return_value = {"status": "UPDATED", "entry_order_id": "77001"}
        with patch.object(executor, "place_oco") as mock_oco:
            monitor._check_one(trade, verbose=False)
            mock_oco.assert_not_called()

        mock_rpc.assert_called_once()
        kw = mock_rpc.call_args.kwargs
        self.assertEqual(kw["target_entry_status"], "PARTIALLY_FILLED")
        self.assertEqual(kw["target_exit_status"], "OPEN")
        self.assertEqual(kw["target_oco_state"], "")
        self.assertEqual(kw["executed_qty"], Decimal("0.040"))
        self.assertEqual(kw["executed_quote_idr"], Decimal("40000000"))
        mock_tg.assert_called_once()

    # ------------------------------------------------------------------
    # 4. Canceled / Rejected / Expired (zero fill vs partial fill)
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_03_terminal_canceled_rejected_expired_zero_and_partial_fill(
        self, _mock_tg, mock_rpc
    ) -> None:
        client, _, monitor = _make_monitor_stack()
        mock_rpc.return_value = {"status": "UPDATED", "entry_order_id": "77001"}

        for code, term_name in ((3, "CANCELED"), (5, "REJECTED"), (6, "EXPIRED")):
            mock_rpc.reset_mock()
            mark_entry_submission_active("BTC_IDR")
            client.get_order_detail.return_value = {
                "orderId": "77001",
                "status": code,
                "executedQty": "0",
                "executedQuoteQty": "0",
            }
            monitor._check_one(_contract_v1_trade(), verbose=False)
            kw = mock_rpc.call_args.kwargs
            self.assertEqual(kw["target_entry_status"], term_name)
            self.assertEqual(kw["target_exit_status"], term_name)
            self.assertTrue(kw["exchange_verified_zero_fill"])
            self.assertEqual(kw["executed_qty"], Decimal("0"))
            self.assertEqual(kw["executed_quote_idr"], Decimal("0"))
            self.assertNotIn("BTC_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)

        # Partial fill followed by CANCELED -> RECONCILIATION_REQUIRED, slot NOT released
        mock_rpc.reset_mock()
        mark_entry_submission_active("BTC_IDR")
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 3,
            "executedQty": "0.025",
            "executedPrice": "1000000000",
            "executedQuoteQty": "25000000",
            "createTime": 1791000000000,
        }
        monitor._check_one(_contract_v1_trade(), verbose=False)
        kw = mock_rpc.call_args.kwargs
        self.assertEqual(kw["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(kw["target_exit_status"], "OPEN")
        self.assertEqual(kw["target_oco_state"], "RECONCILIATION_REQUIRED")
        self.assertEqual(kw["executed_qty"], Decimal("0.025"))
        self.assertIn("BTC_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)

    # ------------------------------------------------------------------
    # 5. Ambiguous exchange results (-2013, status=2 with 0 qty, limit-only price)
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_04_ambiguous_exchange_results_never_infer_fill(
        self, _mock_tg, mock_rpc
    ) -> None:
        client, executor, monitor = _make_monitor_stack()
        mock_rpc.return_value = {"status": "UPDATED", "entry_order_id": "77001"}

        # A. -2013 Order does not exist -> entry_status=RECONCILIATION_REQUIRED, exit_status=OPEN
        client.get_order_detail.side_effect = TokocryptoAPIError(-2013, "Order does not exist")
        monitor._check_one(_contract_v1_trade(), verbose=False)
        kw = mock_rpc.call_args.kwargs
        self.assertEqual(kw["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(kw["target_exit_status"], "OPEN")
        self.assertEqual(kw["target_oco_state"], "RECONCILIATION_REQUIRED")

        # B. Transient network error on get_order_detail -> NO RPC call (retries next cycle)
        mock_rpc.reset_mock()
        client.get_order_detail.side_effect = TokocryptoNetworkError("Read timed out")
        monitor._check_one(_contract_v1_trade(), verbose=False)
        mock_rpc.assert_not_called()

        # C. status=2 FILLED with executedQty=0 and origQty=0.100 -> MUST NOT infer origQty!
        mock_rpc.reset_mock()
        client.get_order_detail.side_effect = None
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 2,
            "executedQty": "0",
            "origQty": "0.100",
            "price": "1000000000",
            "createTime": 1791000000000,
        }
        with patch.object(executor, "place_oco") as mock_oco:
            monitor._check_one(_contract_v1_trade(), verbose=False)
            mock_oco.assert_not_called()
        kw = mock_rpc.call_args.kwargs
        self.assertEqual(kw["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertIsNone(kw["executed_qty"])

        # D. status=2 FILLED with limit price ONLY (executedPrice=0, no quote, no trades) -> never guesses limit price!
        mock_rpc.reset_mock()
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 2,
            "executedQty": "0.100",
            "executedPrice": "0",
            "price": "1000000000",
            "createTime": 1791000000000,
        }
        client.get_order_trades.return_value = []
        with patch.object(executor, "place_oco") as mock_oco:
            monitor._check_one(_contract_v1_trade(), verbose=False)
            mock_oco.assert_not_called()
        kw = mock_rpc.call_args.kwargs
        self.assertEqual(kw["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertIsNone(kw["entry_fill_price"])

    # ------------------------------------------------------------------
    # 6. Stale exchange observation (qty or quote regression)
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_05_stale_exchange_observation_ignored_fail_closed(
        self, _mock_tg, mock_rpc
    ) -> None:
        client, _, monitor = _make_monitor_stack()
        partial_row = _contract_v1_trade(
            entry_status="PARTIALLY_FILLED",
            entry_executed_qty="0.050",
            entry_executed_quote_idr="50000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1791000000000,
        )

        # Regressed executedQty (0.030 < 0.050)
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 1,
            "executedQty": "0.030",
            "executedPrice": "1000000000",
            "executedQuoteQty": "30000000",
            "createTime": 1791000000000,
        }
        monitor._check_one(partial_row, verbose=False)
        mock_rpc.assert_not_called()

        # Regressed executedQuoteQty (45M < 50M)
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 1,
            "executedQty": "0.050",
            "executedPrice": "900000000",
            "executedQuoteQty": "45000000",
            "createTime": 1791000000000,
        }
        monitor._check_one(partial_row, verbose=False)
        mock_rpc.assert_not_called()

    # ------------------------------------------------------------------
    # 7. Conflicting OCO / claim / cancel-lease state not overwritten
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_06_conflicting_oco_or_lease_state_never_overwritten(
        self, _mock_tg, mock_upd, mock_rpc
    ) -> None:
        client, _, monitor = _make_monitor_stack()
        for conflict in (
            {"tp_order_id": "TP_1", "sl_order_id": "SL_1"},
            {"b_order_list_id": "LIST_1"},
            {"oco_state": "EXECUTING"},
            {"oco_claim_token": "claim-tok-12345678"},
            {"entry_cancel_token": "cancel-tok-12345678"},
        ):
            monitor._check_one(_contract_v1_trade(**conflict), verbose=False)

        client.get_order_detail.assert_not_called()
        mock_rpc.assert_not_called()
        mock_upd.assert_not_called()

    # ------------------------------------------------------------------
    # 8. RECONCILIATION_REQUIRED never downgraded + monotonic evidence update
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_07_reconciliation_required_never_downgraded_and_monotonic_evidence_preserved(
        self, _mock_tg, mock_rpc
    ) -> None:
        client, executor, monitor = _make_monitor_stack()
        recon_row = _contract_v1_trade(
            entry_status="RECONCILIATION_REQUIRED",
            oco_state="RECONCILIATION_REQUIRED",
            entry_executed_qty="0.040",
            entry_executed_quote_idr="40000000",
            entry_fill_price=1_000_000_000.0,
        )

        # Exchange now shows full fill (0.100), row MUST stay RECONCILIATION_REQUIRED (never downgraded to FILLED!)
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 2,
            "executedQty": "0.100",
            "executedPrice": "1000000000",
            "executedQuoteQty": "100000000",
            "createTime": 1791000000000,
        }
        mock_rpc.return_value = {
            "status": "RECONCILIATION_EVIDENCE_UPDATED",
            "entry_order_id": "77001",
        }
        with patch.object(executor, "place_oco") as mock_oco:
            monitor._check_one(recon_row, verbose=False)
            mock_oco.assert_not_called()

        mock_rpc.assert_called_once()
        kw = mock_rpc.call_args.kwargs
        self.assertEqual(kw["expected_entry_statuses"], ["RECONCILIATION_REQUIRED"])
        self.assertEqual(kw["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(kw["target_oco_state"], "RECONCILIATION_REQUIRED")
        self.assertEqual(kw["executed_qty"], Decimal("0.100"))
        self.assertEqual(kw["executed_quote_idr"], Decimal("100000000"))

    # ------------------------------------------------------------------
    # 9 & 10. Duplicate cycle (ALREADY_APPLIED) & RPC UNKNOWN / ERROR
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_08_duplicate_cycle_already_applied_and_rpc_unknown_or_error_fail_closed(
        self, mock_tg, mock_rpc
    ) -> None:
        client, executor, monitor = _make_monitor_stack()
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 1,
            "executedQty": "0.040",
            "executedPrice": "1000000000",
            "executedQuoteQty": "40000000",
            "createTime": 1791000000000,
        }

        # Duplicate monitor cycle returning ALREADY_APPLIED -> suppresses duplicate Telegram alert
        mock_rpc.return_value = {"status": "ALREADY_APPLIED", "entry_order_id": "77001"}
        monitor._check_one(_contract_v1_trade(entry_status="PARTIALLY_FILLED"), verbose=False)
        mock_tg.assert_not_called()

        # RPC UNKNOWN and deterministic ERROR on FILLED -> NO retry, NO slot release, NO OCO!
        client.get_order_detail.return_value = {
            "orderId": "77001",
            "status": 2,
            "executedQty": "0.100",
            "executedPrice": "1000000000",
            "executedQuoteQty": "100000000",
            "cfxFee": "0",
            "taxFee": "0",
            "taxFeeAsset": "IDR",
            "createTime": 1791000000000,
        }
        client.get_order_trades.return_value = [
            {
                "tradeId": 1,
                "orderId": "77001",
                "symbol": "BTC_IDR",
                "qty": "0.100",
                "price": "1000000000",
                "commission": "0",
                "commissionAsset": "IDR",
                "isBuyer": True,
            }
        ]
        for bad_status in ("UNKNOWN", "ERROR", "INVALID_STATE", "STATE_MISMATCH"):
            mock_rpc.reset_mock()
            mock_rpc.return_value = {"status": bad_status, "reason": f"simulated_{bad_status}"}
            mark_entry_submission_active("BTC_IDR")
            with patch.object(executor, "place_oco") as mock_oco:
                monitor._check_one(_contract_v1_trade(), verbose=False)
                mock_oco.assert_not_called()
            self.assertEqual(mock_rpc.call_count, 1)
            self.assertIn("BTC_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)

    # ------------------------------------------------------------------
    # 11. Excluded Trade #35 & SUBMITTING_% placeholders untouched
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_09_excluded_ids_and_placeholders_untouched(self, _mock_tg, mock_rpc) -> None:
        client, _, monitor = _make_monitor_stack()
        for row in (
            _contract_v1_trade(symbol="VIRTUAL_IDR", entry_order_id="926294631"),
            _contract_v1_trade(symbol="VIRTUAL_IDR", entry_order_id="884072419"),
            _contract_v1_trade(id=35, symbol="VIRTUAL_IDR", entry_order_id="77001"),
            _contract_v1_trade(entry_order_id="SUBMITTING_abcdef123456"),
        ):
            monitor._check_one(row, verbose=False)

        client.get_order_detail.assert_not_called()
        mock_rpc.assert_not_called()


if __name__ == "__main__":
    unittest.main()
