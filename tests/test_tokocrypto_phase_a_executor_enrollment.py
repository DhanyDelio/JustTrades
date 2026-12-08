"""
test_tokocrypto_phase_a_executor_enrollment.py — Component 2 unit & protocol tests.

Verifies Executor Contract-v1 Enrollment & Direct-Write Ownership Guards:
  1. Normal entry path: SUBMITTING_<uuid> placeholder with quantity_contract_version=None,
     followed by conditional CAS enrollment into contract-v1 (quantity_contract_version=1,
     entry_executed_qty='0', entry_executed_quote_idr='0', entry_status='NEW',
     exit_status='OPEN', oco_state='').
  2. Duplicate invocation blocked across working/pending/placeholder/cancel-pending states.
  3. Ambiguous POST response: marks UNKNOWN, retains IDR reservation, blocks retry.
  4. DB/RPC enrollment failure after POST: marks UNKNOWN, retains IDR reservation
     without transient release, alerts Telegram, raises TokocryptoSubmissionUnknownError,
     never retries _signed_post.
  5. Invalid state & stale owner / already-transitioned placeholder (0-row CAS mismatch).
  6. Missing or malformed exchange orderId (None, bool, '', 'None', 'null', '0',
     SUBMITTING_*, PLACEHOLDER*, DRY_*, excluded 926294631/884072419).
  7. Forbidden direct database writes & _GuardedClient.rpc role-impersonation blocks.
  8. Existing regression behavior: recover_stuck_sl entry_executed_qty preference,
     excluded Trade #35 IDs, dry_run and supervised gates.

NOTE: These are local unit/mocked tests (NOT real PostgreSQL integration tests).
"""

from __future__ import annotations

import sys
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import services.supabase_client as sbc
from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import (
    ExchangeSymbol,
    TokocryptoAPIError,
    TokocryptoClient,
    TokocryptoNetworkError,
)
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    TokocryptoSubmissionUnknownError,
    _is_excluded_trade,
    entry_submission_unknown,
    get_reserved_budget,
    release_budget_reservation,
    release_entry_submission,
)


def _build_mock_client() -> tuple[MagicMock, MagicMock]:
    client = MagicMock(spec=TokocryptoClient)
    sym = MagicMock(spec=ExchangeSymbol)
    sym.tick_size = 100.0
    sym.step_size = 0.001
    sym.min_qty = 0.001
    sym.min_notional = 10_000.0
    sym.oco_enabled = True
    sym.constraints = {
        "tick_size": 100.0,
        "step_size": 0.001,
        "min_qty": 0.001,
        "min_notional": 10_000.0,
    }
    client.get_symbol.return_value = sym
    client.round_tick = TokocryptoClient.round_tick
    client.round_step = TokocryptoClient.round_step
    client.normalize_symbol = TokocryptoClient.normalize_symbol

    idr_bal = MagicMock()
    idr_bal.free = 5_000_000.0
    client.get_balance.return_value = idr_bal
    client.get_open_orders.return_value = []
    client.get_order_history.return_value = []
    client.get_order_trades.return_value = []
    client.get_symbols.return_value = [
        {"symbol": "BTC_IDR", "base_asset": "BTC", "quote_asset": "IDR"},
        {"symbol": "ETH_IDR", "base_asset": "ETH", "quote_asset": "IDR"},
        {"symbol": "VIRTUAL_IDR", "base_asset": "VIRTUAL", "quote_asset": "IDR"},
    ]
    return client, sym


def _candidate(symbol: str = "BTC_IDR") -> dict:
    return {
        "symbol": symbol,
        "entry_price": 1_000_000.0,
        "tp_price": 1_040_000.0,
        "tp1": 1_040_000.0,
        "sl_price": 970_000.0,
        "sl": 970_000.0,
        "sl_stop_price": 970_000.0,
        "sl_limit_price": 968_000.0,
        "rr": 1.33,
        "risk_pct": 3.0,
    }


class TestComponent2ExecutorEnrollment(unittest.TestCase):
    def setUp(self) -> None:
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()

    def tearDown(self) -> None:
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()

    # ------------------------------------------------------------------
    # 1. Normal entry path + conditional CAS contract-v1 enrollment
    # ------------------------------------------------------------------
    @patch("services.supabase_client._assert_safe_write_environment")
    @patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[])
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_01_normal_entry_enrolls_contract_v1_with_conditional_cas(
        self, mock_tg, _mock_fetch, _mock_env
    ) -> None:
        client, _ = _build_mock_client()
        client._signed_post.return_value = {
            "code": 0,
            "data": {"orderId": 77112233, "status": 0, "origQty": "0.100"},
        }
        executor = TokocryptoOrderExecutor(
            client, supervised=False, trading_phase="PHASE_3", dry_run=False
        )

        raw_sb = MagicMock()
        guarded = sbc._GuardedClient(raw_sb)

        upsert_exec = MagicMock()
        upsert_exec.return_value.data = [{"entry_order_id": "SUBMITTING_x"}]
        raw_sb.table.return_value.upsert.return_value.execute = upsert_exec

        update_chain = MagicMock()
        update_chain.eq.return_value = update_chain
        update_chain.is_.return_value = update_chain
        update_chain.execute.return_value.data = [{"entry_order_id": "77112233"}]
        raw_sb.table.return_value.update.return_value = update_chain

        with patch("services.supabase_client.get_client", return_value=guarded):
            resp = executor.execute_entry(_candidate("BTC_IDR"), slot_size_idr=100_000.0)

        self.assertIsNotNone(resp)
        client._signed_post.assert_called_once()

        # Verify pre-POST placeholder upsert has quantity_contract_version=None
        upserted_row = raw_sb.table.return_value.upsert.call_args[0][0]
        reservation_id = upserted_row["entry_order_id"]
        self.assertTrue(reservation_id.startswith("SUBMITTING_"))
        self.assertIsNone(upserted_row["quantity_contract_version"])
        self.assertEqual(upserted_row["entry_status"], "ENTRY_SUBMISSION_PENDING")
        self.assertEqual(upserted_row["oco_state"], "ENTRY_SUBMISSION_PENDING")

        # Verify post-POST contract-v1 enrollment update & CAS predicates
        updated_fields = raw_sb.table.return_value.update.call_args[0][0]
        self.assertEqual(updated_fields["entry_order_id"], "77112233")
        self.assertEqual(updated_fields["entry_status"], "NEW")
        self.assertEqual(updated_fields["exit_status"], "OPEN")
        self.assertEqual(updated_fields["oco_state"], "")
        self.assertEqual(updated_fields["quantity_contract_version"], 1)
        self.assertEqual(updated_fields["entry_executed_qty"], "0")
        self.assertEqual(updated_fields["entry_executed_quote_idr"], "0")
        self.assertIsInstance(updated_fields["raw_entry_order"], dict)

        eq_calls = [c.args for c in update_chain.eq.call_args_list]
        is_calls = [c.args for c in update_chain.is_.call_args_list]
        self.assertIn(("entry_order_id", reservation_id), eq_calls)
        self.assertIn(("entry_status", "ENTRY_SUBMISSION_PENDING"), eq_calls)
        self.assertIn(("quantity_contract_version", "null"), is_calls)

        # Budget reservation released on clean success; symbol marked active in-memory
        self.assertEqual(get_reserved_budget(), 0.0)
        self.assertTrue(entry_submission_unknown("BTC_IDR"))
        mock_tg.assert_called_once()

    # ------------------------------------------------------------------
    # 2. Duplicate invocation & active-state / placeholder guards
    # ------------------------------------------------------------------
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_02_duplicate_invocation_and_placeholder_pending_cancel_guards(
        self, _mock_tg, mock_up, _mock_upd
    ) -> None:
        client, _ = _build_mock_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        # Case A: Exchange open order in status "4" / "PENDING_CANCEL" blocks new entry
        client.get_open_orders.return_value = [{"orderId": "5001", "status": "4"}]
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[]):
            self.assertIsNone(executor.execute_entry(_candidate("BTC_IDR"), 100_000.0))
        client._signed_post.assert_not_called()
        mock_up.assert_not_called()

        # Case B: DB row with SUBMITTING_% placeholder (even if entry_status was corrupted to NEW)
        # must fail closed WITHOUT querying get_order_detail (which would return -2013)
        client.get_open_orders.return_value = []
        client.get_order_detail.side_effect = TokocryptoAPIError(-2013, "Order does not exist")
        placeholder_rows = [
            {
                "symbol": "BTC_IDR",
                "entry_order_id": "SUBMITTING_deadbeef",
                "entry_status": "NEW",
                "exit_status": "OPEN",
            }
        ]
        with patch(
            "services.supabase_client.fetch_all_tokocrypto_strict",
            return_value=placeholder_rows,
        ):
            self.assertTrue(executor.has_active_position("BTC_IDR"))
            self.assertIsNone(executor.execute_entry(_candidate("BTC_IDR"), 100_000.0))
        client.get_order_detail.assert_not_called()

        # Case C: ENTRY_CANCEL_PENDING row in DB blocks duplicate entry
        cancel_pending_rows = [
            {
                "symbol": "BTC_IDR",
                "entry_order_id": "991122",
                "entry_status": "ENTRY_CANCEL_PENDING",
                "exit_status": "OPEN",
            }
        ]
        with patch(
            "services.supabase_client.fetch_all_tokocrypto_strict",
            return_value=cancel_pending_rows,
        ):
            self.assertTrue(executor.has_active_position("BTC_IDR"))
            self.assertIsNone(executor.execute_entry(_candidate("BTC_IDR"), 100_000.0))
        client._signed_post.assert_not_called()

    # ------------------------------------------------------------------
    # 3. Ambiguous POST response (timeout / network error)
    # ------------------------------------------------------------------
    @patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[])
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_03_ambiguous_post_retains_reservation_and_blocks_retry(
        self, _mock_tg, _mock_up, mock_upd, _mock_fetch
    ) -> None:
        client, _ = _build_mock_client()
        client._signed_post.side_effect = TokocryptoNetworkError("ReadTimeout on /open/v1/orders")
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        with self.assertRaises(TokocryptoSubmissionUnknownError):
            executor.execute_entry(_candidate("BTC_IDR"), slot_size_idr=100_000.0)

        self.assertEqual(client._signed_post.call_count, 1)
        self.assertGreater(get_reserved_budget(), 0.0)
        self.assertTrue(entry_submission_unknown("BTC_IDR"))

        # Placeholder transitioned to RECONCILIATION_REQUIRED / ENTRY_SUBMISSION_UNKNOWN (not contract-v1)
        upd_fields = mock_upd.call_args[0][1]
        self.assertEqual(upd_fields["entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(upd_fields["oco_state"], "ENTRY_SUBMISSION_UNKNOWN")
        self.assertNotIn("quantity_contract_version", upd_fields)

        # Second invocation immediately rejected by in-memory unknown submission guard
        self.assertIsNone(executor.execute_entry(_candidate("BTC_IDR"), slot_size_idr=100_000.0))
        self.assertEqual(client._signed_post.call_count, 1)

    # ------------------------------------------------------------------
    # 4 & 5. DB failure / Stale owner (0-row CAS) after successful POST
    # ------------------------------------------------------------------
    @patch("services.supabase_client._assert_safe_write_environment")
    @patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[])
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_04_db_bind_failure_and_stale_owner_cas_fail_closed_without_retry(
        self, mock_tg, _mock_fetch, _mock_env
    ) -> None:
        for case_name, db_mode in (("stale_cas_zero_rows", "zero_rows"), ("rpc_timeout", "timeout")):
            with self.subTest(case=case_name):
                self.setUp()
                mock_tg.reset_mock()
                client, _ = _build_mock_client()
                client._signed_post.return_value = {"data": {"orderId": "88001122", "status": 0}}
                executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

                raw_sb = MagicMock()
                guarded = sbc._GuardedClient(raw_sb)
                raw_sb.table.return_value.upsert.return_value.execute.return_value.data = [
                    {"entry_order_id": "SUBMITTING_1"}
                ]
                update_chain = MagicMock()
                update_chain.eq.return_value = update_chain
                update_chain.is_.return_value = update_chain
                if db_mode == "zero_rows":
                    # Simulates stale owner / placeholder already transitioned (CAS matched 0 rows)
                    update_chain.execute.return_value.data = []
                    update_chain.execute.return_value.count = 0
                else:
                    update_chain.execute.side_effect = TimeoutError("PostgREST read timed out")
                raw_sb.table.return_value.update.return_value = update_chain

                release_spy_calls: list[str] = []
                orig_release = oe_mod.release_budget_reservation

                def _spy_release(sym: str) -> None:
                    release_spy_calls.append(sym)
                    orig_release(sym)

                with patch("services.supabase_client.get_client", return_value=guarded):
                    with patch(
                        "core.clients.tokocrypto_order_executor.release_budget_reservation",
                        side_effect=_spy_release,
                    ):
                        with self.assertRaises(TokocryptoSubmissionUnknownError):
                            executor.execute_entry(_candidate("ETH_IDR"), slot_size_idr=100_000.0)

                # Never released budget reservation (zero transient release window)
                self.assertEqual(release_spy_calls, [])
                self.assertGreater(get_reserved_budget(), 0.0)
                self.assertTrue(entry_submission_unknown("ETH_IDR"))
                self.assertEqual(client._signed_post.call_count, 1)
                self.assertTrue(
                    any("ENTRY_BIND_UNKNOWN" in str(c.args[0]) for c in mock_tg.call_args_list)
                )

                # Retry attempt is blocked fail-closed
                self.assertIsNone(
                    executor.execute_entry(_candidate("ETH_IDR"), slot_size_idr=100_000.0)
                )
                self.assertEqual(client._signed_post.call_count, 1)

    # ------------------------------------------------------------------
    # 6. Missing or malformed exchange response orderId
    # ------------------------------------------------------------------
    @patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[])
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_05_malformed_or_excluded_order_ids_rejected_fail_closed(
        self, _mock_tg, _mock_up, mock_upd, _mock_fetch
    ) -> None:
        bad_responses = [
            {"data": {"orderId": None, "status": 0}},
            {"data": {"orderId": True, "status": 0}},
            {"data": {"orderId": False, "status": 0}},
            {"data": {"orderId": "", "status": 0}},
            {"data": {"orderId": "   ", "status": 0}},
            {"data": {"orderId": "None", "status": 0}},
            {"data": {"orderId": "null", "status": 0}},
            {"data": {"orderId": "0", "status": 0}},
            {"data": {"orderId": "SUBMITTING_fake", "status": 0}},
            {"data": {"orderId": "PLACEHOLDER_99", "status": 0}},
            {"data": {"orderId": "DRY_12345", "status": 0}},
            {"data": {"orderId": "926294631", "status": 0}},
            {"data": {"orderId": "884072419", "status": 0}},
            {"data": None},
        ]

        for bad_resp in bad_responses:
            with self.subTest(resp=bad_resp):
                self.setUp()
                mock_upd.reset_mock()
                client, _ = _build_mock_client()
                client._signed_post.return_value = bad_resp
                executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

                with self.assertRaises(TokocryptoSubmissionUnknownError):
                    executor.execute_entry(_candidate("BTC_IDR"), slot_size_idr=100_000.0)

                self.assertGreater(get_reserved_budget(), 0.0)
                self.assertTrue(entry_submission_unknown("BTC_IDR"))
                upd_fields = mock_upd.call_args[0][1]
                self.assertEqual(upd_fields["entry_status"], "RECONCILIATION_REQUIRED")
                self.assertNotIn("quantity_contract_version", upd_fields)

    # ------------------------------------------------------------------
    # 7. Forbidden direct DB writes & writer-role impersonation blocks
    # ------------------------------------------------------------------
    @patch("services.supabase_client._assert_safe_write_environment")
    def test_06_forbidden_direct_db_writes_and_role_impersonation_blocked(
        self, _mock_env
    ) -> None:
        raw_sb = MagicMock()
        guarded = sbc._GuardedClient(raw_sb)

        # A. _GuardedClient.rpc blocks writer-role impersonation & set_config / set_role
        with patch("services.supabase_client.is_test_environment", return_value=False):
            for bad_rpc in (
                "set_config",
                "pg_catalog.set_config",
                "set_role",
                "impersonate_tokocrypto_phase_a_writer",
            ):
                with self.assertRaisesRegex(RuntimeError, "OWNERSHIP_PROTOCOL_VIOLATION"):
                    guarded.rpc(bad_rpc, {})
        raw_sb.rpc.assert_not_called()

        with patch("services.supabase_client.get_client", return_value=guarded):
            # B. upsert_tokocrypto blocks Trade #35, lease metadata, pending lease states,
            #    and enrolling placeholders in contract-v1
            for bad_upsert in (
                {"symbol": "VIRTUAL_IDR", "entry_order_id": "926294631", "entry_status": "NEW"},
                {"symbol": "VIRTUAL_IDR", "entry_order_id": "884072419", "entry_status": "NEW"},
                {"symbol": "VIRTUAL_IDR", "id": 35, "entry_order_id": "12345", "entry_status": "NEW"},
                {"symbol": "BTC_IDR", "entry_order_id": "12345", "entry_cancel_token": "tok"},
                {"symbol": "BTC_IDR", "entry_order_id": "12345", "oco_claim_token": "tok"},
                {"symbol": "BTC_IDR", "entry_order_id": "12345", "entry_status": "ENTRY_CANCEL_PENDING"},
                {"symbol": "BTC_IDR", "entry_order_id": "12345", "oco_state": "OCO_SUBMISSION_PENDING"},
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "SUBMITTING_abc",
                    "entry_status": "ENTRY_SUBMISSION_PENDING",
                    "quantity_contract_version": 1,
                },
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "12345",
                    "entry_status": "NEW",
                    "quantity_contract_version": 2,
                },
            ):
                with self.assertRaisesRegex(ValueError, "OWNERSHIP_PROTOCOL_VIOLATION"):
                    sbc.upsert_tokocrypto(bad_upsert)

            # C. update_tokocrypto_by_order_id blocks protocol bypasses
            for oid, bad_fields in (
                ("926294631", {"updated_at": "2026-11-27T00:00:00Z"}),
                ("884072419", {"updated_at": "2026-11-27T00:00:00Z"}),
                ("55555", {"entry_cancel_token": "secret"}),
                ("55555", {"oco_claim_owner": "worker-1"}),
                ("55555", {"entry_status": "ENTRY_CANCEL_PENDING"}),
                ("55555", {"oco_state": "OCO_SUBMISSION_PENDING"}),
                ("55555", {"entry_order_id": "66666"}),
                ("SUBMITTING_abc", {"entry_order_id": "SUBMITTING_def"}),
                ("55555", {"quantity_contract_version": 1, "entry_status": "NEW"}),
                ("55555", {"quantity_contract_version": None}),
                ("55555", {"entry_executed_qty": "0.5", "entry_executed_quote_idr": "500000"}),
                (
                    "SUBMITTING_abc",
                    {
                        "entry_order_id": "55555",
                        "entry_status": "NEW",
                        "exit_status": "OPEN",
                        "oco_state": "",
                        "quantity_contract_version": 1,
                        "entry_qty": 99.0,  # illegal sizing mutation on enrollment
                    },
                ),
                (
                    "SUBMITTING_abc",
                    {
                        "entry_order_id": "55555",
                        "entry_status": "NEW",
                        "exit_status": "OPEN",
                        "oco_state": "",
                        "quantity_contract_version": 1,
                        "entry_executed_qty": "0.5",  # illegal non-zero exec qty on enrollment
                        "entry_executed_quote_idr": "500000",
                    },
                ),
            ):
                with self.assertRaisesRegex(ValueError, "OWNERSHIP_PROTOCOL_VIOLATION"):
                    sbc.update_tokocrypto_by_order_id(oid, bad_fields)

            # D. claim_tokocrypto_recovery & transition_tokocrypto_state block bypasses
            with self.assertRaisesRegex(ValueError, "OWNERSHIP_PROTOCOL_VIOLATION"):
                sbc.claim_tokocrypto_recovery("884072419", {"oco_state": "SL_RECOVERY_IN_PROGRESS"})
            with self.assertRaisesRegex(ValueError, "OWNERSHIP_PROTOCOL_VIOLATION"):
                sbc.claim_tokocrypto_recovery("55555", {"entry_cancel_token": "secret"})
            with self.assertRaisesRegex(ValueError, "OWNERSHIP_PROTOCOL_VIOLATION"):
                sbc.transition_tokocrypto_state("55555", "OCO_NOT_ATTEMPTED", "OCO_SUBMISSION_PENDING")
            with self.assertRaisesRegex(ValueError, "OWNERSHIP_PROTOCOL_VIOLATION"):
                sbc.transition_tokocrypto_state(
                    "55555", "SL_RECOVERY_IN_PROGRESS", "RECONCILIATION_REQUIRED", {"entry_qty": 1.0}
                )

        raw_sb.table.assert_not_called()

    # ------------------------------------------------------------------
    # 8. Regression: recover_stuck_sl entry_executed_qty & excluded IDs
    # ------------------------------------------------------------------
    def test_07_recover_stuck_sl_prefers_entry_executed_qty_and_excludes_both_ids(self) -> None:
        self.assertTrue(_is_excluded_trade({"entry_order_id": "926294631", "symbol": "BTC_IDR"}))
        self.assertTrue(_is_excluded_trade({"entry_order_id": "884072419", "symbol": "VIRTUAL_IDR"}))
        self.assertTrue(_is_excluded_trade({"id": 35, "symbol": "VIRTUAL_IDR", "entry_order_id": "1"}))
        self.assertFalse(_is_excluded_trade({"id": 35, "symbol": "BTC_IDR", "entry_order_id": "1"}))

        client, _ = _build_mock_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        captured_qty: list[float] = []

        def _capture_locked(_trade, _sym, _sl, _tp, eqty):
            captured_qty.append(eqty)
            return None

        with patch.object(executor, "_recover_stuck_sl_locked", side_effect=_capture_locked):
            # Prefers positive entry_executed_qty (0.375) over original entry_qty (1.000)
            executor.recover_stuck_sl(
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "55501",
                    "sl_order_id": "55502",
                    "tp_order_id": "55503",
                    "entry_qty": 1.0,
                    "entry_executed_qty": "0.375",
                }
            )
            # Falls back to entry_qty when entry_executed_qty is None or 0
            executor.recover_stuck_sl(
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "55504",
                    "sl_order_id": "55505",
                    "tp_order_id": "55506",
                    "entry_qty": Decimal("0.850"),
                    "entry_executed_qty": None,
                }
            )

        self.assertEqual(captured_qty, [0.375, 0.85])


if __name__ == "__main__":
    unittest.main()
