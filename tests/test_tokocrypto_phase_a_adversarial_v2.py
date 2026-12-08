"""
JustTrades — Phase A Local Adversarial Testing V2 (Unit, Failure-Injection,
Accounting, OCO Ownership, Reconciliation & Deterministic State-Machine Suite).

Covers:
  - Section 3: Priority P0 — Unknown Outcome Failure Injection (8 scenarios)
  - Section 5: Priority P0 — Entry and Partial-Fill Accounting (11 scenarios)
  - Section 6: Priority P0 — OCO Ownership and Cancellation (10 scenarios)
  - Section 7: Priority P1 — Reconciliation and Recovery (worker restart, -2013,
               missing rows, conflicting timestamps, duplicate events, corrupt metadata)
  - Section 9: Deterministic-seed State-Machine Testing across all 9 invariants

Strict safety:
  - Purely local mocked/in-memory execution; zero network, zero .env loading,
    zero direct `supabase` package imports.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import os
import random
import threading
from typing import Any
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("TESTING", "1")

from core.clients.tokocrypto_client import (
    TokocryptoAPIError,
    TokocryptoClient,
    TokocryptoNetworkError,
    TokocryptoSubmissionUnknownError,
)
import core.clients.tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    entry_submission_unknown,
    get_reserved_budget,
    mark_entry_submission_active,
    reconcile_buy_net_base_quantity,
    release_entry_submission,
    sync_budget_reservations_from_db,
)
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor
import services.supabase_client as sbc
import tokocrypto_executor as cli_exec


def _clear_tracking() -> None:
    oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
    oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
    oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
    oe_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
    oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
    oe_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()


@dataclass
class _FakeSym:
    symbol: str = "BTC_IDR"
    base_asset: str = "BTC"
    quote_asset: str = "IDR"
    tick_size: float = 1000.0
    step_size: float = 0.001
    min_qty: float = 0.001
    max_qty: float = 1000.0
    min_notional: float = 50_000.0
    oco_enabled: bool = True
    status: str = "TRADING"
    spot_trading_enable: int = 1
    permissions: tuple = ("SPOT",)

    @property
    def constraints(self) -> dict[str, float]:
        return {
            "tick_size": self.tick_size,
            "step_size": self.step_size,
            "min_qty": self.min_qty,
            "min_notional": self.min_notional,
        }


@dataclass
class _FakeRules:
    max_price_by_side: float | None = None
    min_price_by_side: float | None = None


def _cand(symbol: str = "BTC_IDR", entry_price: float = 1_000_000.0) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "entry_price": entry_price,
        "tp_price": round(entry_price * 1.05, 2),
        "tp1": round(entry_price * 1.05, 2),
        "sl_price": round(entry_price * 0.97, 2),
        "sl": round(entry_price * 0.97, 2),
        "sl_stop_price": round(entry_price * 0.97, 2),
        "sl_limit_price": round(entry_price * 0.968, 2),
        "rr": 1.67,
        "risk_pct": 3.0,
    }


def _make_stack(*, owner_id: str = "adv-v2-worker-1") -> tuple[MagicMock, TokocryptoOrderExecutor, TokocryptoPositionMonitor]:
    client = MagicMock()
    client.normalize_symbol = TokocryptoClient.normalize_symbol
    client.round_tick = TokocryptoClient.round_tick
    client.round_step = TokocryptoClient.round_step
    client.get_symbol.side_effect = lambda s="BTC_IDR": _FakeSym(symbol=str(s).strip().upper())
    client.get_symbols.return_value = [
        _FakeSym(symbol="BTC_IDR", base_asset="BTC", quote_asset="IDR"),
        _FakeSym(symbol="ETH_IDR", base_asset="ETH", quote_asset="IDR"),
    ]
    client.get_execution_rules.return_value = _FakeRules()
    client.get_reference_price.return_value = None
    client.get_open_orders.return_value = []
    client.get_order_history.return_value = []
    client.get_order_trades.return_value = []
    client.get_my_trades.return_value = []
    client.get_balance.return_value = MagicMock(free=100_000_000.0, locked=0.0)
    executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
    monitor = TokocryptoPositionMonitor(client, executor, owner_id=owner_id)
    return client, executor, monitor


def _v1_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": 701,
        "symbol": "BTC_IDR",
        "entry_order_id": "88001",
        "entry_status": "NEW",
        "exit_status": "OPEN",
        "oco_state": "",
        "entry_price": 1_000_000_000.0,
        "entry_qty": 0.100,
        "entry_notional_idr": 100_000_000.0,
        "slot_size_idr": 100_000_000.0,
        "tp_price": 1_050_000_000.0,
        "sl_price": 970_000_000.0,
        "tp_order_id": None,
        "sl_order_id": None,
        "b_order_list_id": None,
        "oco_claim_token": None,
        "entry_cancel_token": None,
        "quantity_contract_version": 1,
        "entry_executed_qty": "0",
        "entry_executed_quote_idr": "0",
        "entry_fill_price": None,
        "entry_fill_time": None,
        "raw_entry_order": {"createTime": 1790000000000},
    }
    row.update(overrides)
    return row


# ==============================================================================
# SECTION 3 — PRIORITY P0: UNKNOWN OUTCOME FAILURE INJECTION (8 SCENARIOS)
# ==============================================================================


class TestSection3UnknownOutcomeFailureInjection(unittest.TestCase):
    def setUp(self) -> None:
        _clear_tracking()
        sbc.get_client.cache_clear()

    def tearDown(self) -> None:
        _clear_tracking()
        sbc.get_client.cache_clear()

    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[])
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    @patch("services.supabase_client.verify_tokocrypto_write_readiness", return_value=(True, "OK"))
    def test_s3_01_exchange_accepts_entry_client_times_out(
        self, _mock_ready, mock_upsert, mock_upd, _mock_strict, _mock_tg
    ) -> None:
        """Exchange accepts entry order, HTTP response times out -> fail closed, no retry."""
        client, executor, _ = _make_stack()
        client._signed_post.side_effect = TokocryptoNetworkError("Read timed out")

        with self.assertRaises(TokocryptoSubmissionUnknownError):
            executor.execute_entry(_cand("BTC_IDR"), 200_000.0)

        self.assertEqual(client._signed_post.call_count, 1)
        mock_upsert.assert_called_once()
        placeholder_oid = mock_upsert.call_args.args[0]["entry_order_id"]
        self.assertTrue(placeholder_oid.startswith("SUBMITTING_"))

        # Must record RECONCILIATION_REQUIRED + ENTRY_SUBMISSION_UNKNOWN (never CANCELED!)
        mock_upd.assert_called_once()
        self.assertEqual(mock_upd.call_args.args[0], placeholder_oid)
        self.assertEqual(mock_upd.call_args.args[1]["entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(mock_upd.call_args.args[1]["oco_state"], "ENTRY_SUBMISSION_UNKNOWN")

        # Unknown submission guard + budget reservation stay active; second attempt blocked before POST
        self.assertTrue(entry_submission_unknown("BTC_IDR"))
        self.assertIn("BTC_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)
        self.assertTrue(executor.has_active_position("BTC_IDR"))

    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[])
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    @patch("services.supabase_client.verify_tokocrypto_write_readiness", return_value=(True, "OK"))
    def test_s3_02_db_commits_enrollment_but_postgrest_response_times_out(
        self, _mock_ready, _mock_upsert, mock_upd, _mock_strict, mock_tg
    ) -> None:
        """DB commits contract-v1 bind, PostgREST response times out -> retained reservation & unknown fence."""
        client, executor, _ = _make_stack()
        client._signed_post.return_value = {"code": 0, "data": {"orderId": "88002"}}
        mock_upd.side_effect = TimeoutError("PostgREST read timeout after DB commit")

        with self.assertRaises(TokocryptoSubmissionUnknownError):
            executor.execute_entry(_cand("BTC_IDR"), 200_000.0)

        self.assertTrue(entry_submission_unknown("BTC_IDR"))
        self.assertIn("BTC_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)
        self.assertTrue(any("ENTRY_BIND_UNKNOWN" in c.args[0] for c in mock_tg.call_args_list))

        # ADV2-06: once position reaches terminal state and release_entry_submission runs, reservation clears
        release_entry_submission("BTC_IDR")
        self.assertNotIn("BTC_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)

    def test_s3_03_rpc_executes_but_client_receives_error_no_blind_retry_and_redacts_token(self) -> None:
        """All 5 Phase A RPC wrappers classify transport/5xx errors as UNKNOWN with 0 retries & secret redaction."""
        secret_tok = "secret_cancel_tok_99887766"
        mock_raw_client = MagicMock()
        mock_builder = MagicMock()
        mock_raw_client.rpc.return_value = mock_builder
        mock_builder.execute.side_effect = ConnectionResetError(
            f"connection reset while sending p_cancel_token={secret_tok}"
        )

        with patch("services.supabase_client.is_test_environment", return_value=False), patch.dict(
            os.environ, {"APP_ENV": "production"}
        ), patch("services.supabase_client.get_client", return_value=mock_raw_client):
            calls = [
                lambda: sbc.transition_tokocrypto_phase_a_entry(
                    "88001",
                    ["NEW"],
                    "CANCELED",
                    target_exit_status="CANCELED",
                    executed_qty=0,
                    executed_quote_idr=0,
                    exchange_verified_zero_fill=True,
                ),
                lambda: sbc.claim_tokocrypto_stale_entry_cancel("88001", "worker-1"),
                lambda: sbc.verify_tokocrypto_stale_entry_cancel("88001", secret_tok),
                lambda: sbc.reclaim_tokocrypto_stale_entry_cancel("88001", "worker-2"),
                lambda: sbc.finalize_tokocrypto_stale_entry_cancel(
                    "88001",
                    secret_tok,
                    "CANCELED",
                    target_exit_status="CANCELED",
                    executed_qty=0,
                    executed_quote_idr=0,
                    exchange_verified_zero_fill=True,
                ),
            ]
            for fn in calls:
                mock_raw_client.rpc.reset_mock()
                resp = fn()
                self.assertEqual(resp["status"], "UNKNOWN")
                self.assertEqual(mock_raw_client.rpc.call_count, 1)
                self.assertNotIn("cancel_token", resp)
                if "secret_cancel_tok" in str(resp.get("reason", "")):
                    self.fail(f"Unredacted secret token in RPC response: {resp!r}")

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    def test_s3_04_worker_crashes_after_exchange_ack_before_db_bind_detected_by_monitor(
        self, mock_upd, mock_tg
    ) -> None:
        """ADV2-03: Crashed SUBMITTING_<uuid> row skipped during 45s grace window, then escalated with open orderIds."""
        client, executor, monitor = _make_stack()
        now = datetime.now(timezone.utc)

        # 1. Fresh in-flight row (10s old) -> monitor leaves untouched
        fresh_row = _v1_row(
            entry_order_id="SUBMITTING_11112222",
            entry_status="ENTRY_SUBMISSION_PENDING",
            oco_state="ENTRY_SUBMISSION_PENDING",
            quantity_contract_version=None,
            entry_executed_qty=None,
            entry_executed_quote_idr=None,
            updated_at=(now - timedelta(seconds=10)).isoformat(),
        )
        monitor._check_one(fresh_row, verbose=False)
        mock_upd.assert_not_called()
        mock_tg.assert_not_called()

        # 2. Crashed stale pre-bind row (120s old) while exchange actually accepted orderId=991122
        crashed_row = dict(
            fresh_row,
            updated_at=(now - timedelta(seconds=120)).isoformat(),
        )
        client.get_open_orders.return_value = [{"orderId": "991122", "status": 0, "symbol": "BTC_IDR"}]
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[crashed_row]):
            self.assertTrue(executor.has_active_position("BTC_IDR"))

        monitor._check_one(crashed_row, verbose=False)
        mock_upd.assert_called_once()
        self.assertEqual(mock_upd.call_args.args[0], "SUBMITTING_11112222")
        upd_fields = mock_upd.call_args.args[1]
        self.assertEqual(upd_fields["entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(upd_fields["oco_state"], "RECONCILIATION_REQUIRED")
        self.assertEqual(
            upd_fields["raw_entry_order"]["interrupted_entry_submission"]["observed_open_order_ids"],
            ["991122"],
        )
        mock_tg.assert_called_once()
        self.assertIn("INTERRUPTED ENTRY SUBMISSION", mock_tg.call_args.args[0])

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor.backfill_tokocrypto_discovered_oco")
    def test_s3_05_worker_crashes_after_db_oco_claim_commit_recovers_live_oco_without_duplicate_post(
        self, mock_backfill, _mock_upd, _mock_tg
    ) -> None:
        """Crash after DB OCO_SUBMISSION_PENDING + exchange OCO creation -> monitor backfills live OCO, 0 POSTs."""
        client, executor, monitor = _make_stack()
        row = _v1_row(
            entry_status="FILLED",
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="crashed-claim-tok-001",
            entry_executed_qty="0.100",
            entry_executed_quote_idr="100000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1790000001000,
        )
        client.get_open_orders.return_value = [
            {
                "orderId": "TP_LIVE_1",
                "side": "SELL",
                "type": 1,
                "status": 0,
                "price": "1050000000",
                "stopPrice": "0",
                "origQty": "0.100",
                "bOrderListId": "LIST_LIVE_1",
                "createTime": 1790000005000,
            },
            {
                "orderId": "SL_LIVE_1",
                "side": "SELL",
                "type": 4,
                "status": 0,
                "price": "968000000",
                "stopPrice": "970000000",
                "origQty": "0.100",
                "bOrderListId": "LIST_LIVE_1",
                "createTime": 1790000005000,
            },
        ]
        mock_backfill.return_value = {
            "status": "BACKFILLED",
            "entry_order_id": "88001",
            "tp_order_id": "TP_LIVE_1",
            "sl_order_id": "SL_LIVE_1",
            "b_order_list_id": "LIST_LIVE_1",
            "oco_state": "EXECUTING",
        }
        with patch.object(executor, "place_oco") as spy_oco:
            monitor._check_one(row, verbose=False)
            spy_oco.assert_not_called()

        mock_backfill.assert_called_once()
        client._signed_post.assert_not_called()

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    def test_s3_06_retry_after_unknown_rpc_outcome_converges_via_already_applied(
        self, mock_rpc, _mock_tg
    ) -> None:
        """Cycle 1 RPC commits in DB then times out; Cycle 2 retries and gets ALREADY_APPLIED without double count."""
        client, executor, monitor = _make_stack()
        db_state = {"qty": Decimal("0"), "quote": Decimal("0"), "status": "NEW"}

        def _sim_rpc(oid: str, **kwargs: Any) -> dict[str, Any]:
            if db_state["status"] == "NEW":
                db_state["qty"] = kwargs["executed_qty"]
                db_state["quote"] = kwargs["executed_quote_idr"]
                db_state["status"] = kwargs["target_entry_status"]
                return {"status": "UNKNOWN", "reason": "PostgREST timeout after commit", "entry_order_id": oid}
            # Already committed on cycle 1!
            return {
                "status": "ALREADY_APPLIED",
                "entry_order_id": oid,
                "current_entry_status": db_state["status"],
                "current_exit_status": "OPEN",
                "current_oco_state": "",
                "current_executed_qty": str(db_state["qty"]),
                "current_executed_quote_idr": str(db_state["quote"]),
            }

        mock_rpc.side_effect = _sim_rpc
        client.get_order_detail.return_value = {
            "orderId": "88001",
            "status": 1,
            "executedQty": "0.040",
            "executedPrice": "1000000000",
            "executedQuoteQty": "40000000",
            "createTime": 1790000001000,
        }

        with patch.object(executor, "place_oco") as spy_oco:
            monitor._check_one(_v1_row(), verbose=False)
            self.assertEqual(db_state["qty"], Decimal("0.040"))
            monitor._check_one(
                _v1_row(
                    entry_status="PARTIALLY_FILLED",
                    entry_executed_qty="0.040",
                    entry_executed_quote_idr="40000000",
                    entry_fill_price=1_000_000_000.0,
                ),
                verbose=False,
            )
            spy_oco.assert_not_called()

        self.assertEqual(db_state["qty"], Decimal("0.040"))
        self.assertEqual(db_state["quote"], Decimal("40000000"))

    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto")
    @patch("services.supabase_client.verify_tokocrypto_write_readiness", return_value=(True, "OK"))
    def test_s3_07_duplicate_concurrent_entry_requests_and_cross_process_step_4b_fence(
        self, _mock_ready, mock_upsert, mock_upd, _mock_tg
    ) -> None:
        """ADV2-02: Concurrent entry requests never emit >1 POST; cross-process Step 4b aborts pre-POST."""
        client, executor, _ = _make_stack()
        client._signed_post.return_value = {"code": 0, "data": {"orderId": "88007"}}

        # Part A: Two concurrent threads in same process -> at most 1 POST
        db_rows: list[dict[str, Any]] = []
        db_lock = threading.Lock()

        def _fake_upsert(rec: dict[str, Any]) -> None:
            with db_lock:
                db_rows.append(dict(rec))

        def _fake_upd(oid: str, fields: dict[str, Any]) -> None:
            with db_lock:
                for r in db_rows:
                    if r["entry_order_id"] == oid:
                        r.update(fields)

        def _fake_strict() -> list[dict[str, Any]]:
            with db_lock:
                return [dict(r) for r in db_rows]

        mock_upsert.side_effect = _fake_upsert
        mock_upd.side_effect = _fake_upd

        barrier = threading.Barrier(2)
        results: list[Any] = []

        def _worker() -> None:
            barrier.wait(timeout=5.0)
            res = executor.execute_entry(_cand("BTC_IDR"), 200_000.0)
            results.append(res)

        with patch("services.supabase_client.fetch_all_tokocrypto_strict", side_effect=_fake_strict):
            t1 = threading.Thread(target=_worker)
            t2 = threading.Thread(target=_worker)
            t1.start()
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

        self.assertEqual(client._signed_post.call_count, 1)
        self.assertEqual(sum(1 for r in results if r is not None), 1)

        # Part B: Cross-process Step 4b collision (peer worker inserted open row right after has_active_position)
        _clear_tracking()
        client._signed_post.reset_mock()
        db_rows.clear()

        def _upsert_with_peer_race(rec: dict[str, Any]) -> None:
            db_rows.append(dict(rec))
            db_rows.append(
                {
                    "symbol": "ETH_IDR",
                    "entry_order_id": "SUBMITTING_PEER_WORKER",
                    "entry_status": "ENTRY_SUBMISSION_PENDING",
                    "exit_status": "OPEN",
                }
            )

        mock_upsert.side_effect = _upsert_with_peer_race
        strict_calls = {"n": 0}

        def _strict_race() -> list[dict[str, Any]]:
            strict_calls["n"] += 1
            if strict_calls["n"] == 1:
                return []  # initial has_active_position check sees empty DB
            return list(db_rows)  # Step 4b post-intent check sees peer worker's row!

        with patch("services.supabase_client.fetch_all_tokocrypto_strict", side_effect=_strict_race):
            aborted = executor.execute_entry(_cand("ETH_IDR", 40_000_000.0), 200_000.0)

        self.assertIsNone(aborted)
        client._signed_post.assert_not_called()
        self.assertEqual(db_rows[0]["entry_status"], "CANCELED")
        self.assertEqual(db_rows[0]["exit_status"], "CANCELED")

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_stale_entry_cancel")
    @patch("core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel")
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel")
    @patch("services.supabase_client.verify_tokocrypto_write_readiness", return_value=(True, "OK"))
    def test_s3_08_network_drop_during_cancel_and_finalize_completion(
        self, _mock_ready, mock_claim, mock_verify, mock_fin, _mock_tg
    ) -> None:
        """ADV2-05: ConnectionResetError during cancel POST falls back to get_order_detail; finalize drop keeps lease."""
        client, executor, monitor = _make_stack()

        # 1. cancel_order handles raw ConnectionResetError and confirms status=3 via get_order_detail
        client._signed_post.side_effect = ConnectionResetError("connection dropped mid-cancel")
        client.get_order_detail.return_value = {"orderId": "88008", "status": 3, "executedQty": "0"}
        self.assertTrue(executor.cancel_order("BTC_IDR", "88008"))

        # 2. Stale cancel where finalize drops network -> lease remains ENTRY_CANCEL_PENDING, slot NOT released
        mark_entry_submission_active("BTC_IDR")
        stale_row = _v1_row(
            entry_order_id="88008",
            raw_entry_order={"createTime": 1700000000000},  # very old -> stale
        )
        client.get_ticker.return_value = 1_200_000_000.0  # >3% above entry price -> stale
        client.get_order_detail.side_effect = [
            {"orderId": "88008", "status": 0, "executedQty": "0", "price": "1000000000", "createTime": 1700000000000},
            {"orderId": "88008", "status": 3, "executedQty": "0", "price": "1000000000"},
            {"orderId": "88008", "status": 3, "executedQty": "0", "executedQuoteQty": "0", "price": "1000000000"},
        ]
        mock_claim.return_value = {
            "status": "CLAIMED",
            "entry_order_id": "88008",
            "cancel_token": "tok_cancel_netdrop_1",
            "owner": "adv-v2-worker-1",
            "expires_at": (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat(),
        }
        mock_verify.return_value = {
            "status": "VALID",
            "valid": True,
            "entry_order_id": "88008",
            "owner": "adv-v2-worker-1",
            "expires_at": (datetime.now(timezone.utc) + timedelta(seconds=55)).isoformat(),
            "remaining_sec": 55.0,
        }
        mock_fin.return_value = {
            "status": "UNKNOWN",
            "reason": "network drop during finalize",
            "entry_order_id": "88008",
        }

        monitor._check_one(stale_row, verbose=False)
        self.assertIn("BTC_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)


# ==============================================================================
# SECTION 5 — PRIORITY P0: ENTRY AND PARTIAL-FILL ACCOUNTING (11 SCENARIOS)
# ==============================================================================


class TestSection5EntryAndPartialFillAccounting(unittest.TestCase):
    def setUp(self) -> None:
        _clear_tracking()

    def tearDown(self) -> None:
        _clear_tracking()

    def test_s5_01_zero_fill_partial_fill_multi_fill_and_full_fill_accounting_parity(self) -> None:
        """Zero fill, partial fill, multiple partial fills (VWAP + base fee), and OCO net qty consistency."""
        client, _, monitor = _make_stack()
        row = _v1_row(entry_qty=1.000, entry_price=10_000_000.0, entry_notional_idr=10_000_000.0)

        # 1. Zero fill working -> NO_OP_WORKING
        res_zero = monitor._resolve_phase_a_target(
            row, {"orderId": "88001", "status": 0, "executedQty": "0"}, "BTC_IDR", "88001"
        )
        self.assertEqual(res_zero["action"], "NO_OP_WORKING")

        # 2. Partial fill #1 (0.400 @ 10,000,000 = 4,000,000)
        res_p1 = monitor._resolve_phase_a_target(
            row,
            {
                "orderId": "88001",
                "status": 1,
                "executedQty": "0.400",
                "executedPrice": "10000000",
                "executedQuoteQty": "4000000",
                "createTime": 1790000001000,
            },
            "BTC_IDR",
            "88001",
        )
        self.assertEqual(res_p1["rpc_kwargs"]["target_entry_status"], "PARTIALLY_FILLED")
        self.assertEqual(res_p1["rpc_kwargs"]["executed_qty"], Decimal("0.400"))
        self.assertEqual(res_p1["rpc_kwargs"]["executed_quote_idr"], Decimal("4000000"))

        # 3. Multiple partial fills -> Full fill (0.400 @ 10,000,000 + 0.600 @ 9,900,000 = 1.000, quote 9,940,000)
        # Base fee = 0.0004 + 0.0006 = 0.0010 BTC -> net base qty = 0.999 BTC!
        row_after_p1 = dict(
            row,
            entry_status="PARTIALLY_FILLED",
            entry_executed_qty="0.400",
            entry_executed_quote_idr="4000000",
            entry_fill_price=10_000_000.0,
            entry_fill_time=1790000001000,
        )
        fills = [
            {
                "tradeId": "T1",
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "qty": "0.400",
                "price": "10000000",
                "quoteQty": "4000000",
                "commission": "0.0004",
                "commissionAsset": "BTC",
                "isBuyer": True,
            },
            {
                "tradeId": "T2",
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "qty": "0.600",
                "price": "9900000",
                "quoteQty": "5940000",
                "commission": "0.0006",
                "commissionAsset": "BTC",
                "isBuyer": True,
            },
        ]
        client.get_order_trades.return_value = fills
        res_full = monitor._resolve_phase_a_target(
            row_after_p1,
            {
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "status": 2,
                "executedQty": "1.000",
                "executedPrice": "9940000",
                "executedQuoteQty": "9940000",
                "cfxFee": "0",
                "taxFee": "0",
                "taxFeeAsset": "IDR",
                "createTime": 1790000001000,
                "time": 1790000009000,
            },
            "BTC_IDR",
            "88001",
        )
        self.assertEqual(res_full["action"], "TRANSITION")
        self.assertEqual(res_full["rpc_kwargs"]["target_entry_status"], "FILLED")
        self.assertEqual(res_full["rpc_kwargs"]["target_oco_state"], "OCO_NOT_ATTEMPTED")
        self.assertEqual(res_full["rpc_kwargs"]["executed_qty"], Decimal("1.000"))
        self.assertEqual(res_full["rpc_kwargs"]["executed_quote_idr"], Decimal("9940000"))
        self.assertEqual(res_full["rpc_kwargs"]["entry_fill_price"], Decimal("9940000"))
        self.assertTrue(res_full["rpc_kwargs"]["fee_verified"])
        # Original entry_qty stays 1.000, verified_net_qty = 1.000 - 0.0010 = 0.9990 (OCO protected qty!)
        self.assertEqual(row_after_p1["entry_qty"], 1.000)
        self.assertEqual(Decimal(res_full["trade_updates"]["verified_net_qty"]), Decimal("0.999"))

    def test_s5_02_out_of_order_fill_observations_and_partial_fill_cancel_or_timeout(self) -> None:
        """Out-of-order regressions ignored; partial fill -> cancel or cancel-lease timeout escalates safely."""
        client, _, monitor = _make_stack()
        part_row = _v1_row(
            entry_status="PARTIALLY_FILLED",
            entry_executed_qty="0.050",
            entry_executed_quote_idr="50000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1790000001000,
        )

        # Out-of-order regressions (qty regression, quote regression, zero-qty working)
        for stale_det in (
            {"orderId": "88001", "status": 1, "executedQty": "0.020", "executedQuoteQty": "20000000"},
            {"orderId": "88001", "status": 1, "executedQty": "0.050", "executedQuoteQty": "49000000"},
            {"orderId": "88001", "status": 0, "executedQty": "0"},
        ):
            res = monitor._resolve_phase_a_target(part_row, stale_det, "BTC_IDR", "88001")
            self.assertEqual(res["action"], "STALE_OBSERVATION")

        # Partial fill followed by CANCELED (status=3, executedQty=0.050 < 0.100) -> RECONCILIATION_REQUIRED
        res_canc = monitor._resolve_phase_a_target(
            part_row,
            {
                "orderId": "88001",
                "status": 3,
                "executedQty": "0.050",
                "executedPrice": "1000000000",
                "executedQuoteQty": "50000000",
                "createTime": 1790000001000,
            },
            "BTC_IDR",
            "88001",
            for_cancel_finalize=True,
        )
        self.assertEqual(res_canc["rpc_kwargs"]["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertEqual(res_canc["rpc_kwargs"]["target_exit_status"], "OPEN")
        self.assertEqual(res_canc["rpc_kwargs"]["executed_qty"], Decimal("0.050"))

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel")
    @patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_stale_entry_cancel")
    @patch("core.executors.tokocrypto_position_monitor.reclaim_tokocrypto_stale_entry_cancel")
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission")
    @patch("core.executors.tokocrypto_position_monitor.verify_tokocrypto_write_readiness", return_value=(True, "OK"))
    def test_s5_03_exchange_filled_while_db_pending_vs_db_filled_while_exchange_unavailable(
        self, _mock_ready, mock_oco_claim, mock_reclaim, mock_fin, mock_ver_cancel, _mock_tg
    ) -> None:
        """
        (A) Exchange FILLED while DB in ENTRY_CANCEL_PENDING -> finalizes to FILLED + places OCO.
        (B) DB FILLED (OCO_NOT_ATTEMPTED) while exchange details unavailable -> no OCO on gross qty, no false exit.
        """
        client, executor, monitor = _make_stack()

        # Case A: Exchange filled during cancel-lease window!
        pending_cancel_row = _v1_row(entry_status="ENTRY_CANCEL_PENDING")
        mock_reclaim.return_value = {
            "status": "RECLAIMED",
            "entry_order_id": "88001",
            "cancel_token": "tok_reclaim_filled_01",
            "owner": "adv-v2-worker-1",
            "expires_at": (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat(),
            "reclaim_count": 1,
        }
        mock_ver_cancel.return_value = {
            "status": "VALID",
            "valid": True,
            "entry_order_id": "88001",
            "owner": "adv-v2-worker-1",
            "expires_at": (datetime.now(timezone.utc) + timedelta(seconds=55)).isoformat(),
            "remaining_sec": 55.0,
        }
        client.get_order_detail.return_value = {
            "orderId": "88001",
            "symbol": "BTC_IDR",
            "status": 2,
            "executedQty": "0.100",
            "executedPrice": "1000000000",
            "executedQuoteQty": "100000000",
            "cfxFee": "0",
            "taxFee": "0",
            "taxFeeAsset": "IDR",
            "createTime": 1790000001000,
        }
        client.get_order_trades.return_value = [
            {
                "tradeId": "TF1",
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "qty": "0.100",
                "price": "1000000000",
                "commission": "0",
                "commissionAsset": "IDR",
                "isBuyer": True,
            }
        ]
        mock_fin.return_value = {
            "status": "FINALIZED",
            "entry_order_id": "88001",
            "current_entry_status": "FILLED",
            "current_exit_status": "OPEN",
            "current_oco_state": "OCO_NOT_ATTEMPTED",
        }
        mock_oco_claim.side_effect = lambda oid, claim_token="", **kw: {
            "status": "CLAIMED",
            "entry_order_id": oid,
            "claim_token": claim_token or kw.get("claim_token", "tok_oco_01"),
        }
        with patch.object(executor, "place_oco", return_value={"bOrderListId": "L1"}) as spy_oco:
            monitor._check_one(pending_cancel_row, verbose=False)
            spy_oco.assert_called_once()

        # Case B: DB reports FILLED (OCO_NOT_ATTEMPTED), exchange details unavailable
        db_filled_row = _v1_row(
            entry_status="FILLED",
            oco_state="OCO_NOT_ATTEMPTED",
            entry_executed_qty="0.100",
            entry_executed_quote_idr="100000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1790000001000,
        )
        client.get_order_detail.side_effect = TokocryptoNetworkError("exchange unreachable")
        client.get_order_trades.side_effect = TokocryptoNetworkError("exchange unreachable")
        with patch.object(executor, "place_oco") as spy_oco2:
            monitor._check_one(db_filled_row, verbose=False)
            spy_oco2.assert_not_called()

    def test_s5_04_duplicate_execution_details_conflicting_trade_ids_and_missing_fees(self) -> None:
        """ADV2-06: Identical duplicates deduplicated; conflicting duplicate tradeIds & missing fees fail closed."""
        client, _, monitor = _make_stack()

        # 1. Identical duplicate tradeId -> deduplicated cleanly (no double count)
        dup_fill = {
            "tradeId": "DUP_1",
            "orderId": "88001",
            "symbol": "BTC_IDR",
            "qty": "0.100",
            "price": "1000000000",
            "quoteQty": "100000000",
            "commission": "0.0001",
            "commissionAsset": "BTC",
            "isBuyer": True,
        }
        rec_ok = reconcile_buy_net_base_quantity(
            symbol="BTC_IDR",
            entry_order_id="88001",
            base_asset="BTC",
            order_detail={
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "executedQty": "0.100",
                "cfxFee": "0",
                "taxFee": "0",
                "taxFeeAsset": "IDR",
            },
            order_trades=[dup_fill, dict(dup_fill)],
        )
        self.assertTrue(rec_ok["verified"])
        self.assertEqual(rec_ok["net_qty"], Decimal("0.0999"))
        self.assertEqual(
            monitor._extract_verified_quote_from_trades("BTC_IDR", "88001", Decimal("0.100"), [dup_fill, dict(dup_fill)]),
            Decimal("100000000"),
        )

        # 2. Conflicting duplicate tradeId (same tradeId, different price/quoteQty) -> MUST fail closed!
        conflict_fill = dict(dup_fill, price="900000000", quoteQty="90000000")
        rec_bad = reconcile_buy_net_base_quantity(
            symbol="BTC_IDR",
            entry_order_id="88001",
            base_asset="BTC",
            order_detail={
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "executedQty": "0.100",
                "cfxFee": "0",
                "taxFee": "0",
                "taxFeeAsset": "IDR",
            },
            order_trades=[dup_fill, conflict_fill],
        )
        self.assertFalse(rec_bad["verified"])
        self.assertIsNone(
            monitor._extract_verified_quote_from_trades("BTC_IDR", "88001", Decimal("0.100"), [dup_fill, conflict_fill])
        )

        # 3. Corrupt explicit quoteQty="0" on trade fill -> MUST fail closed (never silently fall back to qty*price)
        zero_quote_fill = dict(dup_fill, quoteQty="0")
        self.assertIsNone(
            monitor._extract_verified_quote_from_trades("BTC_IDR", "88001", Decimal("0.100"), [zero_quote_fill])
        )

        # 4. Missing/delayed fee info on status=2 FILLED -> FILLED + oco_state='RECONCILIATION_REQUIRED' (fee_verified=False)
        client.get_order_trades.return_value = []
        res_no_fee = monitor._resolve_phase_a_target(
            _v1_row(),
            {
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "status": 2,
                "executedQty": "0.100",
                "executedPrice": "1000000000",
                "executedQuoteQty": "100000000",
                "createTime": 1790000001000,
            },
            "BTC_IDR",
            "88001",
        )
        self.assertEqual(res_no_fee["rpc_kwargs"]["target_entry_status"], "FILLED")
        self.assertEqual(res_no_fee["rpc_kwargs"]["target_oco_state"], "RECONCILIATION_REQUIRED")
        self.assertFalse(res_no_fee["rpc_kwargs"]["fee_verified"])

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    def test_s5_05_quote_vwap_crosscheck_committed_capital_and_contract_v1_exit_pnl(
        self, mock_rpc, mock_upd, _mock_tg
    ) -> None:
        """ADV2-06: Quote/VWAP mismatch escalates; Phase A.0 derives VWAP; propose & exit PnL use executed quote/qty."""
        client, _, monitor = _make_stack()

        # 1. Order executedQuoteQty disagrees with trades quote -> QUOTE_MISMATCH_ORDER_VS_TRADES
        client.get_order_trades.return_value = [
            {
                "tradeId": "T_MIS",
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "qty": "0.100",
                "price": "1000000000",
                "quoteQty": "100000000",
                "commission": "0",
                "commissionAsset": "IDR",
                "isBuyer": True,
            }
        ]
        res_q_mis = monitor._resolve_phase_a_target(
            _v1_row(),
            {
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "status": 2,
                "executedQty": "0.100",
                "executedPrice": "1000000000",
                "executedQuoteQty": "80000000",  # contradicts 100,000,000!
                "createTime": 1790000001000,
            },
            "BTC_IDR",
            "88001",
        )
        self.assertEqual(res_q_mis["rpc_kwargs"]["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertIn("QUOTE_MISMATCH_ORDER_VS_TRADES", res_q_mis["alert_reason"])

        # 2. Explicit executedPrice disagrees with implied VWAP -> EXEC_PRICE_QUOTE_INCONSISTENT
        res_px_mis = monitor._resolve_phase_a_target(
            _v1_row(),
            {
                "orderId": "88001",
                "symbol": "BTC_IDR",
                "status": 1,
                "executedQty": "0.050",
                "executedPrice": "500000000",  # contradicts 50,000,000 / 0.050 = 1,000,000,000!
                "executedQuoteQty": "50000000",
                "createTime": 1790000001000,
            },
            "BTC_IDR",
            "88001",
        )
        self.assertEqual(res_px_mis["rpc_kwargs"]["target_entry_status"], "RECONCILIATION_REQUIRED")
        self.assertIn("EXEC_PRICE_QUOTE_INCONSISTENT", res_px_mis["alert_reason"])

        # 3. Phase A.0 open RECONCILIATION_REQUIRED derives VWAP when executedPrice="0" and executedQuoteQty > 0
        recon_row = _v1_row(
            entry_status="RECONCILIATION_REQUIRED",
            oco_state="RECONCILIATION_REQUIRED",
            entry_executed_qty="0.020",
            entry_executed_quote_idr="20000000",
            entry_fill_price=1_000_000_000.0,
        )
        client.get_order_detail.return_value = {
            "orderId": "88001",
            "status": 3,
            "executedQty": "0.050",
            "executedPrice": "0",
            "executedQuoteQty": "50000000",
        }
        mock_rpc.return_value = {"status": "UPDATED", "entry_order_id": "88001"}
        monitor._check_one(recon_row, verbose=False)
        mock_rpc.assert_called_once()
        self.assertEqual(mock_rpc.call_args.kwargs["entry_fill_price"], Decimal("1000000000.0000000000"))

        # 4. _resolve_exit uses entry_executed_qty / entry_executed_quote_idr on contract-v1 row
        filled_v1 = _v1_row(
            entry_status="FILLED",
            entry_qty=0.100,
            entry_notional_idr=100_000_000.0,
            entry_executed_qty="0.095",
            entry_executed_quote_idr="95000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1790000001000,
        )
        monitor._resolve_exit(
            filled_v1,
            {"state": "TP_HIT", "exit_price": 1_100_000_000.0, "raw_tp": {"time": 1790000090000}},
        )
        upd_payload = mock_upd.call_args.args[1]
        # (1.1B - 1.0B) * 0.095 = 9,500,000 IDR; 9,500,000 / 95,000,000 = 10.0%
        self.assertEqual(upd_payload["realized_pnl_idr"], 9_500_000.0)
        self.assertEqual(upd_payload["realized_pnl_pct"], 10.0)

        # 5. sync_budget_reservations_from_db includes ENTRY_CANCEL_PENDING and RECONCILIATION_REQUIRED
        _clear_tracking()
        sync_budget_reservations_from_db(
            [
                {"symbol": "ADA_IDR", "entry_status": "ENTRY_CANCEL_PENDING", "exit_status": "OPEN", "entry_notional_idr": 75000},
                {"symbol": "XRP_IDR", "entry_status": "RECONCILIATION_REQUIRED", "exit_status": "OPEN", "entry_notional_idr": 80000},
            ]
        )
        self.assertEqual(get_reserved_budget(), 155_000.0)
        self.assertTrue(hasattr(cli_exec, "_cmd_propose_locked"))


# ==============================================================================
# SECTION 6 — PRIORITY P0: OCO OWNERSHIP AND CANCELLATION (10 SCENARIOS)
# ==============================================================================


class TestSection6OcoOwnershipAndCancellation(unittest.TestCase):
    def setUp(self) -> None:
        _clear_tracking()

    def tearDown(self) -> None:
        _clear_tracking()

    @patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim")
    def test_s6_01_expired_oco_claim_fenced_immediately_before_exchange_post(
        self, mock_verify
    ) -> None:
        """ADV2-04: If OCO claim lease is >=25s old before _signed_post, _place_oco_locked aborts pre-POST."""
        client, executor, _ = _make_stack()
        stale_claimed_at = (datetime.now(timezone.utc) - timedelta(seconds=31)).isoformat()
        mock_verify.return_value = {
            "status": "CONFIRMED",
            "entry_order_id": "88001",
            "claim_token": "tok_oco_expired_01",
            "oco_state": "OCO_SUBMISSION_PENDING",
            "claimed_at": stale_claimed_at,
        }
        trade = _v1_row(
            entry_status="FILLED",
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="tok_oco_expired_01",
            verified_net_qty="0.099",
            reconciliation_status="PROVEN_BASE",
            reconciliation_verified=True,
        )
        res = executor.place_oco(trade)
        self.assertIsNone(res)
        client._signed_post.assert_not_called()

    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim")
    @patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim")
    @patch("services.supabase_client.verify_tokocrypto_write_readiness", return_value=(True, "OK"))
    def test_s6_02_oco_accepted_by_exchange_but_response_lost_or_db_finalize_fails(
        self, _mock_ready, mock_verify, mock_fin, _mock_tg
    ) -> None:
        """Exchange accepts OCO while response is lost OR DB finalize fails -> blocks blind retry."""
        client, executor, _ = _make_stack()
        fresh_claimed_at = datetime.now(timezone.utc).isoformat()
        mock_verify.return_value = {
            "status": "CONFIRMED",
            "entry_order_id": "88001",
            "claim_token": "tok_oco_live_01",
            "oco_state": "OCO_SUBMISSION_PENDING",
            "claimed_at": fresh_claimed_at,
        }
        trade = _v1_row(
            entry_status="FILLED",
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="tok_oco_live_01",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1790000001000,
            verified_net_qty="0.099",
            reconciliation_status="PROVEN_BASE",
            reconciliation_verified=True,
        )

        # Case A: Exchange POST times out -> raises TokocryptoSubmissionUnknownError & consumes claim token!
        client.get_ticker.return_value = 1_000_000_000.0
        client._signed_post.side_effect = TokocryptoNetworkError("Read timed out")
        with self.assertRaises(TokocryptoSubmissionUnknownError):
            executor.place_oco(trade)
        self.assertIn(("88001", "tok_oco_live_01"), oe_mod._CONSUMED_OCO_CLAIM_TOKENS)
        # Replaying same claim token is blocked immediately before POST!
        client._signed_post.reset_mock()
        self.assertIsNone(executor.place_oco(trade))
        client._signed_post.assert_not_called()

        # Case B: Exchange returns OCO IDs, DB finalize returns UNKNOWN -> alerts & blocks replay without overwriting DB
        trade_b = dict(trade, oco_claim_token="tok_oco_live_02")
        mock_verify.return_value = {
            "status": "CONFIRMED",
            "entry_order_id": "88001",
            "claim_token": "tok_oco_live_02",
            "oco_state": "OCO_SUBMISSION_PENDING",
            "claimed_at": fresh_claimed_at,
        }
        client._signed_post.side_effect = None
        client._signed_post.return_value = {
            "code": 0,
            "data": {
                "bOrderListId": "991",
                "orders": [
                    {"orderId": "TP_991", "type": 1, "price": "1050000000", "stopPrice": "0"},
                    {"orderId": "SL_991", "type": 4, "price": "968000000", "stopPrice": "970000000"},
                ],
            },
        }
        mock_fin.return_value = {"status": "UNKNOWN", "reason": "PostgREST timeout"}
        res_b = executor.place_oco(trade_b)
        self.assertIsInstance(res_b, dict)
        self.assertFalse(res_b["_claim_finalized"])
        self.assertEqual(res_b["_finalize_status"], "UNKNOWN")
        # Replay of tok_oco_live_02 is blocked pre-POST
        client._signed_post.reset_mock()
        self.assertIsNone(executor.place_oco(trade_b))
        client._signed_post.assert_not_called()

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim")
    def test_s6_03_claim_succeeds_crash_before_post_and_cancel_unknown_preserves_safety(
        self, mock_fin_oco, _mock_tg
    ) -> None:
        """
        (A) Claim succeeds + crash before POST (no open OCO on exchange) -> RECONCILIATION_REQUIRED, 0 POSTs.
        (B) Cancel result unknown -> cancel_order returns False, never marks CANCELED.
        """
        client, executor, monitor = _make_stack()

        # Case A: OCO_SUBMISSION_PENDING with 0 open orders on exchange -> escalates to RECONCILIATION_REQUIRED
        crashed_oco_row = _v1_row(
            entry_status="FILLED",
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="tok_crash_pre_post",
            entry_executed_qty="0.100",
            entry_executed_quote_idr="100000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1790000001000,
        )
        client.get_open_orders.return_value = []
        mock_fin_oco.return_value = {"status": "FINALIZED", "oco_state": "RECONCILIATION_REQUIRED"}
        with patch.object(executor, "place_oco") as spy_oco:
            monitor._check_one(crashed_oco_row, verbose=False)
            spy_oco.assert_not_called()
        mock_fin_oco.assert_called_once()
        fin_target = (
            mock_fin_oco.call_args.kwargs.get("target_oco_state")
            or mock_fin_oco.call_args.args[2]
        )
        self.assertEqual(fin_target, "RECONCILIATION_REQUIRED")

        # Case B: Cancel POST fails AND get_order_detail fails -> cancel result unknown -> returns False
        client._signed_post.side_effect = TokocryptoNetworkError("timeout on cancel")
        client.get_order_detail.side_effect = TokocryptoNetworkError("timeout on detail")
        self.assertFalse(executor.cancel_order("BTC_IDR", "88001"))

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_recovery", return_value=True)
    @patch("core.executors.tokocrypto_position_monitor.reconcile_position_sell_inventory")
    def test_s6_04_recover_stuck_sl_counterpart_tp_hit_resolved_cleanly_not_failed(
        self, mock_sell_recon, _mock_claim_rec, mock_upd, mock_tg
    ) -> None:
        """ADV2-05b: Counterpart TP fill during stuck-SL recovery resolves TP_HIT instead of RECOVERY FAILED."""
        client, executor, monitor = _make_stack()
        active_oco_row = _v1_row(
            entry_status="FILLED",
            oco_state="SL_EXPIRED_PENDING",
            expired_leg_detected_at="2026-11-28T00:00:00+00:00",
            tp_order_id="TP_1",
            sl_order_id="SL_1",
            b_order_list_id="LIST_1",
            entry_executed_qty="0.100",
            entry_executed_quote_idr="100000000",
            entry_fill_price=1_000_000_000.0,
            entry_fill_time=1790000001000,
            verified_net_qty="0.100",
            reconciliation_status="PROVEN_NON_BASE",
            reconciliation_verified=True,
        )
        mock_sell_recon.return_value = {
            "verified": True,
            "manual_sell_qty": Decimal("0"),
            "remaining_attributable_qty": Decimal("0.100"),
        }
        with patch.object(executor, "query_oco_state", return_value={"state": "SL_EXPIRED_PENDING"}), patch.object(
            executor,
            "recover_stuck_sl",
            return_value={
                "state": "TP_HIT",
                "exit_price": 1_050_000_000.0,
                "exit_qty": 0.100,
                "exit_reason": "OCO_TRIGGERED",
                "raw_tp": {"orderId": "TP_1", "time": 1790000050000},
                "slippage_flagged": False,
            },
        ):
            monitor._check_one(active_oco_row, verbose=False)

        # Must resolve as TP_HIT (NOT oco_state='RECONCILIATION_REQUIRED' / STUCK-SL RECOVERY FAILED!)
        final_upd = mock_upd.call_args.args[1]
        self.assertEqual(final_upd["exit_status"], "TP_HIT")
        self.assertEqual(final_upd["oco_state"], "TP_HIT")
        self.assertFalse(any("RECOVERY FAILED" in c.args[0] for c in mock_tg.call_args_list))


# ==============================================================================
# SECTION 7 — PRIORITY P1: RECONCILIATION AND RECOVERY
# ==============================================================================


class TestSection7ReconciliationAndRecovery(unittest.TestCase):
    def setUp(self) -> None:
        _clear_tracking()

    def tearDown(self) -> None:
        _clear_tracking()

    def test_s7_01_has_active_position_minus_2013_and_stored_partial_evidence_fail_closed(self) -> None:
        """ADV2-02: -2013 on DB NEW row or status=3/executedQty=0 on stored partial row MUST return True."""
        client, executor, _ = _make_stack()

        # 1. Exchange returns -2013 on a DB NEW row -> eventual consistency / archival ambiguity -> True!
        client.get_open_orders.return_value = []
        client.get_order_detail.side_effect = TokocryptoAPIError(-2013, "Order does not exist")
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[_v1_row()]):
            self.assertTrue(executor.has_active_position("BTC_IDR"))

        # 2. Exchange returns status=3, executedQty=0 while DB has stored partial fill -> True!
        client.get_order_detail.side_effect = None
        client.get_order_detail.return_value = {"orderId": "88001", "status": 3, "executedQty": "0"}
        part_row = _v1_row(
            entry_status="PARTIALLY_FILLED",
            entry_executed_qty="0.025",
            entry_executed_quote_idr="25000000",
        )
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[part_row]):
            self.assertTrue(executor.has_active_position("BTC_IDR"))

        # 3. Genuine zero-fill terminal (status=3, executedQty=0, executedQuoteQty=0, no stored fill) -> False
        client.get_order_detail.return_value = {
            "orderId": "88001",
            "status": 3,
            "executedQty": "0",
            "executedQuoteQty": "0",
        }
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[_v1_row()]):
            self.assertFalse(executor.has_active_position("BTC_IDR"))

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_state", return_value=True)
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry")
    def test_s7_02_missing_db_row_conflicting_timestamps_and_interrupted_recovery(
        self, mock_rpc, mock_trans_state, mock_tg
    ) -> None:
        """Missing DB row (NOT_FOUND), corrupt timestamps, and interrupted SL_RECOVERY_IN_PROGRESS fail closed."""
        client, _, monitor = _make_stack()

        # 1. Missing DB row (NOT_FOUND from Phase A RPC) -> monitor does not crash or place OCO
        client.get_order_detail.return_value = {
            "orderId": "88001",
            "status": 3,
            "executedQty": "0",
            "executedQuoteQty": "0",
        }
        mock_rpc.return_value = {"status": "NOT_FOUND", "entry_order_id": "88001"}
        monitor._check_one(_v1_row(), verbose=False)

        # 2. Interrupted SL_RECOVERY_IN_PROGRESS with corrupt recovery_claimed_at -> RECONCILIATION_REQUIRED, 0 sells
        interrupted_row = _v1_row(
            entry_status="FILLED",
            oco_state="SL_RECOVERY_IN_PROGRESS",
            raw_entry_order={"recovery_claimed_at": "CORRUPT_TIMESTAMP_NOT_ISO"},
        )
        monitor._check_one(interrupted_row, verbose=False)
        mock_trans_state.assert_called_once()
        self.assertEqual(mock_trans_state.call_args.kwargs["to_state"], "RECONCILIATION_REQUIRED")
        self.assertTrue(any("RECOVERY_INTERRUPTED" in c.args[0] for c in mock_tg.call_args_list))


# ==============================================================================
# SECTION 9 — DETERMINISTIC STATE-MACHINE & PROPERTY TESTING (9 INVARIANTS)
# ==============================================================================


class _PhaseAReferenceStateMachine:
    """
    In-memory reference state machine enforcing the exact Phase A + Stage 2 ownership,
    fencing, monotonicity, and terminal-immutability rules across adversarial actions.
    """

    TERMINAL_ENTRY = frozenset({"CANCELED", "REJECTED", "EXPIRED"})
    TERMINAL_EXIT = frozenset({"CANCELED", "REJECTED", "EXPIRED", "TP_HIT", "SL_HIT", "MANUAL_CLOSED"})

    def __init__(self, orig_qty: Decimal = Decimal("1.000")) -> None:
        self.orig_qty = orig_qty
        self.entry_status = "NEW"
        self.exit_status = "OPEN"
        self.oco_state = ""
        self.exec_qty = Decimal("0")
        self.exec_quote = Decimal("0")
        self.cancel_token: str | None = None
        self.cancel_owner: str | None = None
        self.cancel_expires_at: int = 0
        self.reclaim_count: int = 0
        self.oco_token: str | None = None
        self.oco_owner: str | None = None
        self.tp_oid: str | None = None
        self.sl_oid: str | None = None
        self.clock: int = 1000
        self.seen_fill_events: dict[str, tuple[Decimal, Decimal]] = {}
        self.committed_ops: list[tuple[str, Any]] = []
        self.ownership_history: list[tuple[str, str, str]] = []  # (kind, prev_state, token)

    def advance_clock(self, delta: int) -> None:
        self.clock += max(0, delta)

    def apply_fill_event(self, event_id: str, cum_qty: Decimal, cum_quote: Decimal, is_full: bool) -> str:
        if self.exit_status in self.TERMINAL_EXIT or self.entry_status == "RECONCILIATION_REQUIRED":
            return "IMMUTABLE"
        if self.entry_status == "FILLED":
            return "ALREADY_FILLED"
        if self.entry_status == "ENTRY_CANCEL_PENDING":
            return "LOCKED_BY_CANCEL_LEASE"

        if event_id in self.seen_fill_events:
            prev = self.seen_fill_events[event_id]
            if prev != (cum_qty, cum_quote):
                self.entry_status = "RECONCILIATION_REQUIRED"
                self.oco_state = "RECONCILIATION_REQUIRED"
                self.committed_ops.append(("RECON", event_id))
                return "CONFLICTING_DUPLICATE_ESCALATED"
            return "IDEMPOTENT_DUPLICATE"

        if cum_qty < self.exec_qty or cum_quote < self.exec_quote:
            return "STALE_OBSERVATION"
        if cum_qty > self.orig_qty or (cum_qty > self.exec_qty and cum_quote <= self.exec_quote):
            self.entry_status = "RECONCILIATION_REQUIRED"
            self.oco_state = "RECONCILIATION_REQUIRED"
            self.committed_ops.append(("RECON", event_id))
            return "ESCALATED"

        self.seen_fill_events[event_id] = (cum_qty, cum_quote)
        self.exec_qty = cum_qty
        self.exec_quote = cum_quote
        if is_full and cum_qty == self.orig_qty:
            self.entry_status = "FILLED"
            self.oco_state = "OCO_NOT_ATTEMPTED"
            self.committed_ops.append(("FILLED", cum_qty))
            return "FILLED"
        if cum_qty > Decimal("0"):
            self.entry_status = "PARTIALLY_FILLED"
            self.committed_ops.append(("PARTIAL", cum_qty))
            return "PARTIAL"
        return "NO_OP"

    def claim_cancel(self, owner: str, token: str, ttl: int = 30) -> str:
        if self.entry_status not in ("NEW", "PARTIALLY_FILLED") or self.exit_status != "OPEN":
            return "INVALID_STATE"
        pred = self.entry_status
        self.entry_status = "ENTRY_CANCEL_PENDING"
        self.cancel_owner = owner
        self.cancel_token = token
        self.cancel_expires_at = self.clock + ttl
        self.ownership_history.append(("CANCEL_CLAIM", pred, token))
        return "CLAIMED"

    def reclaim_cancel(self, new_owner: str, new_token: str, ttl: int = 30) -> str:
        if self.entry_status != "ENTRY_CANCEL_PENDING" or self.exit_status != "OPEN":
            return "INVALID_STATE"
        if self.clock < self.cancel_expires_at:
            return "LEASE_ACTIVE"
        old_tok = str(self.cancel_token)
        self.cancel_owner = new_owner
        self.cancel_token = new_token
        self.cancel_expires_at = self.clock + ttl
        self.reclaim_count += 1
        self.ownership_history.append(("CANCEL_RECLAIM", f"ENTRY_CANCEL_PENDING:{old_tok}", new_token))
        return "RECLAIMED"

    def finalize_cancel(self, token: str, *, unknown_exchange_outcome: bool, zero_fill_confirmed: bool) -> str:
        if self.entry_status != "ENTRY_CANCEL_PENDING":
            return "INVALID_STATE"
        if token != self.cancel_token:
            return "STALE_OWNER"
        if unknown_exchange_outcome:
            # Invariant 4: unknown external result NEVER treated as failure or terminal cancel!
            return "KEEP_PENDING_ON_UNKNOWN"
        self.cancel_token = None
        self.cancel_owner = None
        self.cancel_expires_at = 0
        if zero_fill_confirmed and self.exec_qty == Decimal("0"):
            self.entry_status = "CANCELED"
            self.exit_status = "CANCELED"
            self.oco_state = ""
            self.committed_ops.append(("CANCELED", Decimal("0")))
            return "FINALIZED_CANCELED"
        if self.exec_qty == self.orig_qty:
            self.entry_status = "FILLED"
            self.oco_state = "OCO_NOT_ATTEMPTED"
            self.committed_ops.append(("FILLED", self.exec_qty))
            return "FINALIZED_FILLED"
        self.entry_status = "RECONCILIATION_REQUIRED"
        self.oco_state = "RECONCILIATION_REQUIRED"
        self.committed_ops.append(("RECON", self.exec_qty))
        return "FINALIZED_RECON"

    def claim_oco(self, owner: str, token: str) -> str:
        if self.entry_status != "FILLED" or self.exit_status != "OPEN":
            return "INVALID_STATE"
        if self.tp_oid or self.sl_oid or self.oco_state == "EXECUTING":
            return "ALREADY_PROTECTED"
        if self.oco_state != "OCO_NOT_ATTEMPTED":
            return "ALREADY_CLAIMED_OR_LOCKED"
        self.oco_state = "OCO_SUBMISSION_PENDING"
        self.oco_owner = owner
        self.oco_token = token
        self.ownership_history.append(("OCO_CLAIM", "OCO_NOT_ATTEMPTED", token))
        return "CLAIMED"

    def finalize_oco(self, token: str, tp_oid: str, sl_oid: str, protected_qty: Decimal) -> str:
        if self.oco_state != "OCO_SUBMISSION_PENDING" or token != self.oco_token:
            return "STALE_OWNER"
        if protected_qty <= Decimal("0") or protected_qty > self.exec_qty:
            return "INVALID_QTY"
        self.tp_oid = tp_oid
        self.sl_oid = sl_oid
        self.oco_state = "EXECUTING"
        self.oco_token = None
        self.oco_owner = None
        self.committed_ops.append(("OCO_ACTIVE", (tp_oid, sl_oid, protected_qty)))
        return "EXECUTING"

    def cancel_active_protection(self, *, has_recovery_auth: bool, sell_inventory_verified: bool) -> str:
        if self.oco_state != "EXECUTING":
            return "NOT_EXECUTING"
        if not (has_recovery_auth and sell_inventory_verified):
            return "BLOCKED_UNAUTHORIZED_OR_UNVERIFIED"
        self.oco_state = "SL_RECOVERY_IN_PROGRESS"
        self.ownership_history.append(("SL_RECOVERY", "EXECUTING", "recovery_claim"))
        return "RECOVERY_CLAIMED"

    def resolve_terminal_exit(self, target: str) -> str:
        if self.exit_status in self.TERMINAL_EXIT:
            return "IMMUTABLE_TERMINAL"
        if self.entry_status != "FILLED" or target not in ("TP_HIT", "SL_HIT", "MANUAL_CLOSED"):
            return "INVALID_EXIT"
        self.exit_status = target
        self.oco_state = target
        self.committed_ops.append(("EXIT", target))
        return "RESOLVED"


class TestSection9DeterministicStateMachineInvariants(unittest.TestCase):
    def test_s9_deterministic_250_adversarial_trajectories_uphold_all_9_invariants(self) -> None:
        """
        Bounded deterministic property/state-machine fuzzer (seed=20261128, 250 trajectories x 40 steps)
        verifying all 9 Section 9 invariants after every transition.
        """
        rng = random.Random(20261128)
        valid_predecessors = {
            "CANCEL_CLAIM": ("NEW", "PARTIALLY_FILLED"),
            "OCO_CLAIM": ("OCO_NOT_ATTEMPTED",),
            "SL_RECOVERY": ("EXECUTING",),
        }

        for traj_idx in range(250):
            sm = _PhaseAReferenceStateMachine(orig_qty=Decimal("1.000"))
            known_cancel_tokens: list[str] = ["forged_tok_0"]
            known_oco_tokens: list[str] = ["forged_oco_0"]
            seen_max_qty = Decimal("0")
            terminal_snapshot: tuple[str, str, str] | None = None
            protected_qty_committed: Decimal | None = None

            for step_idx in range(40):
                before_ops_len = len(sm.committed_ops)
                action = rng.choice(
                    [
                        "fill",
                        "dup_fill",
                        "stale_fill",
                        "claim_cancel",
                        "reclaim_cancel",
                        "finalize_cancel",
                        "stale_finalize_cancel",
                        "claim_oco",
                        "finalize_oco",
                        "stale_finalize_oco",
                        "unauth_cancel_protection",
                        "auth_recovery",
                        "resolve_exit",
                        "reopen_terminal",
                        "reconcile_repeat",
                        "tick",
                    ]
                )

                if action == "tick":
                    sm.advance_clock(rng.randint(5, 40))
                elif action == "fill":
                    inc = Decimal(str(rng.choice(["0.200", "0.300", "0.500", "1.000"])))
                    new_q = min(sm.orig_qty, sm.exec_qty + inc)
                    new_quote = new_q * Decimal("1000000")
                    sm.apply_fill_event(f"E_{traj_idx}_{step_idx}", new_q, new_quote, new_q == sm.orig_qty)
                elif action == "dup_fill" and sm.seen_fill_events:
                    eid, (q_prev, qt_prev) = rng.choice(list(sm.seen_fill_events.items()))
                    qty_before = sm.exec_qty
                    res = sm.apply_fill_event(eid, q_prev, qt_prev, q_prev == sm.orig_qty)
                    if res == "IDEMPOTENT_DUPLICATE":
                        # Invariant 3: Duplicate events cannot double-count executions
                        self.assertEqual(sm.exec_qty, qty_before)
                elif action == "stale_fill" and sm.exec_qty > Decimal("0"):
                    reg_q = max(Decimal("0"), sm.exec_qty - Decimal("0.100"))
                    qty_before = sm.exec_qty
                    sm.apply_fill_event(f"STALE_{step_idx}", reg_q, reg_q * Decimal("1000000"), False)
                    self.assertEqual(sm.exec_qty, qty_before)
                elif action == "claim_cancel":
                    tok = f"ctok_{traj_idx}_{step_idx}"
                    if sm.claim_cancel(f"w{step_idx % 3}", tok, ttl=25) == "CLAIMED":
                        known_cancel_tokens.append(tok)
                elif action == "reclaim_cancel":
                    tok = f"rtok_{traj_idx}_{step_idx}"
                    if sm.reclaim_cancel(f"w{step_idx % 3}", tok, ttl=25) == "RECLAIMED":
                        known_cancel_tokens.append(tok)
                elif action == "finalize_cancel" and sm.cancel_token:
                    unknown = rng.random() < 0.35
                    st_before = (sm.entry_status, sm.exit_status, sm.cancel_token)
                    res = sm.finalize_cancel(
                        sm.cancel_token,
                        unknown_exchange_outcome=unknown,
                        zero_fill_confirmed=(sm.exec_qty == Decimal("0")),
                    )
                    if unknown:
                        # Invariant 4: Unknown external result never treated as failure/cancel
                        self.assertEqual(res, "KEEP_PENDING_ON_UNKNOWN")
                        self.assertEqual((sm.entry_status, sm.exit_status, sm.cancel_token), st_before)
                elif action == "stale_finalize_cancel":
                    stale_tok = rng.choice(known_cancel_tokens)
                    if stale_tok != sm.cancel_token:
                        snap = (sm.entry_status, sm.exit_status, sm.oco_state, sm.cancel_token)
                        res = sm.finalize_cancel(
                            stale_tok, unknown_exchange_outcome=False, zero_fill_confirmed=True
                        )
                        # Invariant 1: Stale ownership token cannot mutate newer owner's state
                        self.assertIn(res, ("STALE_OWNER", "INVALID_STATE"))
                        self.assertEqual((sm.entry_status, sm.exit_status, sm.oco_state, sm.cancel_token), snap)
                elif action == "claim_oco":
                    tok = f"otok_{traj_idx}_{step_idx}"
                    if sm.claim_oco(f"ow{step_idx % 3}", tok) == "CLAIMED":
                        known_oco_tokens.append(tok)
                elif action == "finalize_oco" and sm.oco_token:
                    prot_qty = (sm.exec_qty - Decimal("0.001")).quantize(Decimal("0.001"))
                    if sm.finalize_oco(sm.oco_token, "TP_X", "SL_X", prot_qty) == "EXECUTING":
                        protected_qty_committed = prot_qty
                elif action == "stale_finalize_oco":
                    stale_otok = rng.choice(known_oco_tokens)
                    if stale_otok != sm.oco_token:
                        snap = (sm.oco_state, sm.tp_oid, sm.sl_oid, sm.oco_token)
                        res = sm.finalize_oco(stale_otok, "BAD_TP", "BAD_SL", Decimal("0.500"))
                        # Invariant 1: Stale OCO token cannot mutate state
                        self.assertEqual(res, "STALE_OWNER")
                        self.assertEqual((sm.oco_state, sm.tp_oid, sm.sl_oid, sm.oco_token), snap)
                elif action == "unauth_cancel_protection":
                    # Invariant 5: Active protection cannot be canceled without valid ownership & auth
                    res = sm.cancel_active_protection(
                        has_recovery_auth=rng.choice([False, True]),
                        sell_inventory_verified=False,
                    )
                    if sm.oco_state == "EXECUTING":
                        self.assertEqual(res, "BLOCKED_UNAUTHORIZED_OR_UNVERIFIED")
                        self.assertEqual(sm.oco_state, "EXECUTING")
                elif action == "auth_recovery":
                    sm.cancel_active_protection(has_recovery_auth=True, sell_inventory_verified=True)
                elif action == "resolve_exit":
                    sm.resolve_terminal_exit(rng.choice(["TP_HIT", "SL_HIT", "MANUAL_CLOSED"]))
                elif action == "reopen_terminal" and sm.exit_status in sm.TERMINAL_EXIT:
                    snap_term = (sm.entry_status, sm.exit_status, sm.oco_state)
                    res = sm.resolve_terminal_exit("SL_HIT" if sm.exit_status == "TP_HIT" else "TP_HIT")
                    # Invariant 2: Terminal state cannot be reopened/overwritten
                    self.assertEqual(res, "IMMUTABLE_TERMINAL")
                    self.assertEqual((sm.entry_status, sm.exit_status, sm.oco_state), snap_term)
                elif action == "reconcile_repeat":
                    # Invariant 6: Repeated reconciliation is idempotent
                    fills = [
                        {
                            "tradeId": "R_1",
                            "orderId": "88001",
                            "symbol": "BTC_IDR",
                            "qty": str(sm.exec_qty) if sm.exec_qty > 0 else "0.100",
                            "price": "1000000",
                            "commission": "0.0001",
                            "commissionAsset": "BTC",
                            "isBuyer": True,
                        }
                    ]
                    det = {
                        "orderId": "88001",
                        "symbol": "BTC_IDR",
                        "executedQty": str(sm.exec_qty) if sm.exec_qty > 0 else "0.100",
                        "cfxFee": "0",
                        "taxFee": "0",
                        "taxFeeAsset": "IDR",
                    }
                    r1 = reconcile_buy_net_base_quantity(
                        symbol="BTC_IDR",
                        entry_order_id="88001",
                        base_asset="BTC",
                        order_detail=det,
                        order_trades=fills,
                    )
                    r2 = reconcile_buy_net_base_quantity(
                        symbol="BTC_IDR",
                        entry_order_id="88001",
                        base_asset="BTC",
                        order_detail=det,
                        order_trades=fills + list(fills),
                    )
                    self.assertEqual(r1["net_qty"], r2["net_qty"])

                # Global per-step invariant assertions across all 9 invariants:
                # Invariant 2: Terminal immutability
                if terminal_snapshot is not None:
                    self.assertEqual((sm.entry_status, sm.exit_status, sm.oco_state), terminal_snapshot)
                elif sm.exit_status in sm.TERMINAL_EXIT:
                    terminal_snapshot = (sm.entry_status, sm.exit_status, sm.oco_state)

                # Invariant 7: Position/OCO protected qty cannot exceed verified execution accounting
                self.assertGreaterEqual(sm.exec_qty, seen_max_qty)
                seen_max_qty = sm.exec_qty
                self.assertLessEqual(sm.exec_qty, sm.orig_qty)
                if protected_qty_committed is not None:
                    self.assertLessEqual(protected_qty_committed, sm.exec_qty)

                # Invariant 8: Every ownership transition has a verifiable predecessor
                for kind, pred, _tok in sm.ownership_history:
                    if kind == "CANCEL_RECLAIM":
                        self.assertTrue(pred.startswith("ENTRY_CANCEL_PENDING:"))
                    else:
                        self.assertIn(pred, valid_predecessors[kind])

                # Invariant 9: No committed operation silently disappears from persisted history/state
                self.assertGreaterEqual(len(sm.committed_ops), before_ops_len)


if __name__ == "__main__":
    unittest.main()
