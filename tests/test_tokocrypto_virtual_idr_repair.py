"""
test_tokocrypto_virtual_idr_repair.py — Regression suite for Tokocrypto VIRTUAL_IDR focused repairs.

Covers:
  1. Fail-closed fee field normalization (None != "0" in normalize_order_detail & normalize_trade_fill)
  2. get_order_trades pagination/filtering/validation
  3. Decimal net base quantity reconciliation (VIRTUAL_IDR 3.1 -> 3.09, overlap guard, non-base fees, partial fills, dedup)
  4. Locked/free & multi-position base balance reconciliation
  5. Decimal _place_oco_locked sizing, get_balance fail-closed, price-hierarchy rejection, base_asset_lock serialization
"""

from __future__ import annotations

import sys
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.clients.tokocrypto_client import (
    ExchangeBalance,
    ExchangeSymbol,
    TokocryptoClient,
    TokocryptoError,
    TokocryptoMalformedResponseError,
)
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    _extract_base_asset,
    base_asset_lock,
    calculate_unallocated_base_balance,
    reconcile_buy_net_base_quantity,
)
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor


def _virtual_symbol() -> ExchangeSymbol:
    return ExchangeSymbol(
        symbol="VIRTUAL_IDR",
        base_asset="VIRTUAL",
        quote_asset="IDR",
        status="TRADING",
        tick_size=1.0,
        step_size=0.01,
        min_qty=0.01,
        min_notional=20000.0,
        spot_enabled=True,
        oco_enabled=True,
    )


class TestVirtualIdrClientNormalization(unittest.TestCase):
    def test_normalize_order_detail_missing_fee_fields_stay_none(self):
        raw = {
            "orderId": "926294631",
            "symbol": "VIRTUAL_IDR",
            "status": 2,
            "executedQty": "3.1",
            # cfxFee, taxFee, taxFeeAsset intentionally absent
        }
        norm = TokocryptoClient.normalize_order_detail(raw)
        self.assertIsNone(norm["cfx_fee_str"])
        self.assertIsNone(norm["tax_fee_str"])
        self.assertIsNone(norm["tax_fee_asset"])
        self.assertIsNone(norm["price_str"])
        self.assertEqual(norm["executed_qty_str"], "3.1")

    def test_normalize_order_detail_preserves_explicit_zero_fee(self):
        raw = {
            "orderId": "926294631",
            "symbol": "VIRTUAL_IDR",
            "executedQty": "3.1",
            "cfxFee": "0.0006882",
            "taxFee": "0",
            "taxFeeAsset": "VIRTUAL",
        }
        norm = TokocryptoClient.normalize_order_detail(raw)
        self.assertEqual(norm["cfx_fee_str"], "0.0006882")
        self.assertEqual(norm["tax_fee_str"], "0")
        self.assertEqual(norm["tax_fee_asset"], "VIRTUAL")

    def test_normalize_trade_fill_missing_commission_stays_none(self):
        raw = {
            "tradeId": 1001,
            "orderId": "926294631",
            "symbol": "VIRTUAL_IDR",
            "qty": "3.1",
            "price": "9501",
            "isBuyer": True,
        }
        norm = TokocryptoClient.normalize_trade_fill(raw)
        self.assertIsNone(norm["commission_str"])
        self.assertIsNone(norm["commission_asset"])
        self.assertIsNone(norm["tax_amount_str"])
        self.assertTrue(norm["is_buyer"])

    def test_get_order_trades_filtering_and_validation(self):
        client = TokocryptoClient(api_key="k", api_secret="s")
        with patch.object(
            client,
            "_signed_get",
            return_value={
                "code": 0,
                "msg": "success",
                "data": [
                    {"tradeId": 1, "orderId": "999", "qty": "1.0"},
                    {"tradeId": 2, "orderId": "926294631", "qty": "3.1"},
                ],
            },
        ) as mock_get:
            res = client.get_order_trades("VIRTUAL_IDR", order_id="926294631", limit=2000)
            self.assertEqual(len(res), 1)
            self.assertEqual(res[0]["tradeId"], 2)
            called_params = mock_get.call_args[0][1]
            self.assertEqual(called_params["limit"], 1000)
            self.assertEqual(called_params["orderId"], "926294631")

        with self.assertRaises(ValueError):
            client.get_order_trades("VIRTUAL_IDR", from_id="10")  # missing direct

        with patch.object(
            client,
            "_signed_get",
            return_value={"code": 0, "data": [{"tradeId": 1, "qty": "1.0"}]},
        ):
            with self.assertRaises(TokocryptoMalformedResponseError):
                client.get_order_trades("VIRTUAL_IDR", order_id="926294631")


class TestBuyNetBaseQuantityReconciliation(unittest.TestCase):
    def test_virtual_idr_overlap_unproven_fails_closed_by_default(self):
        detail = {
            "orderId": "926294631",
            "symbol": "VIRTUAL_IDR",
            "executedQty": "3.1",
            "cfxFee": "0.0006882",
            "taxFee": "0",
            "taxFeeAsset": "VIRTUAL",
        }
        trades = [
            {
                "tradeId": 5001,
                "orderId": "926294631",
                "symbol": "VIRTUAL_IDR",
                "qty": "3.1",
                "price": "9501",
                "commission": "0.0031",
                "commissionAsset": "VIRTUAL",
                "isBuyer": True,
            }
        ]
        res = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail=detail,
            order_trades=trades,
            step_size="0.01",
            assume_commission_excludes_cfx=False,
        )
        self.assertFalse(res["verified"])
        self.assertEqual(res["status"], "UNPROVEN_FEE_OVERLAP")
        self.assertIsNone(res["net_qty"])
        self.assertIsNone(res["usable_qty"])

    def test_virtual_idr_exact_decimal_with_proven_disjoint_fees(self):
        detail = {
            "orderId": "926294631",
            "symbol": "VIRTUAL_IDR",
            "executedQty": "3.1",
            "cfxFee": "0.0006882",
            "taxFee": "0",
            "taxFeeAsset": "VIRTUAL",
        }
        trades = [
            {
                "tradeId": 5001,
                "orderId": "926294631",
                "symbol": "VIRTUAL_IDR",
                "qty": "3.1",
                "price": "9501",
                "commission": "0.0031",
                "commissionAsset": "VIRTUAL",
                "isBuyer": True,
            }
        ]
        res = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail=detail,
            order_trades=trades,
            step_size="0.01",
            assume_commission_excludes_cfx=True,
        )
        self.assertTrue(res["verified"])
        self.assertEqual(res["status"], "PROVEN_BASE")
        self.assertEqual(res["executed_qty"], Decimal("3.1"))
        self.assertEqual(res["trading_commission_base"], Decimal("0.0031"))
        self.assertEqual(res["cfx_fee_base"], Decimal("0.0006882"))
        self.assertEqual(res["net_qty"], Decimal("3.0962118"))
        self.assertEqual(res["usable_qty"], Decimal("3.09"))

    def test_partial_fills_and_duplicate_trade_id_deduplication(self):
        detail = {
            "orderId": "926294631",
            "symbol": "VIRTUAL_IDR",
            "executedQty": "3.1",
            "cfxFee": "0",
            "taxFee": "0",
            "taxFeeAsset": "VIRTUAL",
        }
        trades = [
            {
                "tradeId": 101,
                "orderId": "926294631",
                "symbol": "VIRTUAL_IDR",
                "qty": "1.5",
                "commission": "0.0015",
                "commissionAsset": "VIRTUAL",
                "isBuyer": True,
            },
            # Exact duplicate record from pagination overlap must NOT double count
            {
                "tradeId": 101,
                "orderId": "926294631",
                "symbol": "VIRTUAL_IDR",
                "qty": "1.5",
                "commission": "0.0015",
                "commissionAsset": "VIRTUAL",
                "isBuyer": True,
            },
            {
                "tradeId": 102,
                "orderId": "926294631",
                "symbol": "VIRTUAL_IDR",
                "qty": "1.6",
                "commission": "0.0016",
                "commissionAsset": "VIRTUAL",
                "isBuyer": True,
            },
        ]
        res = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail=detail,
            order_trades=trades,
            step_size="0.01",
        )
        self.assertTrue(res["verified"])
        self.assertEqual(res["fill_count"], 2)
        self.assertEqual(res["status"], "PROVEN_BASE")
        self.assertEqual(res["net_qty"], Decimal("3.0969"))
        self.assertEqual(res["usable_qty"], Decimal("3.09"))

    def test_non_base_commission_does_not_reduce_base_qty(self):
        detail = {
            "orderId": "926294631",
            "symbol": "VIRTUAL_IDR",
            "executedQty": "3.1",
            "cfxFee": "0",
            "taxFee": "0",
            "taxFeeAsset": "IDR",
        }
        trades = [
            {
                "tradeId": 201,
                "orderId": "926294631",
                "symbol": "VIRTUAL_IDR",
                "qty": "3.1",
                "commission": "45",
                "commissionAsset": "IDR",
                "isBuyer": True,
            }
        ]
        res = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail=detail,
            order_trades=trades,
            step_size="0.01",
        )
        self.assertTrue(res["verified"])
        self.assertEqual(res["status"], "PROVEN_NON_BASE")
        self.assertEqual(res["net_qty"], Decimal("3.1"))
        self.assertEqual(res["usable_qty"], Decimal("3.10"))
        self.assertEqual(res["non_base_fees"], {"IDR": Decimal("45")})

    def test_missing_fees_empty_trades_and_sum_mismatch_fail_closed(self):
        # Missing cfxFee/taxFee in detail
        r1 = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail={"orderId": "926294631", "executedQty": "3.1"},
            order_trades=[
                {
                    "tradeId": 1,
                    "orderId": "926294631",
                    "symbol": "VIRTUAL_IDR",
                    "qty": "3.1",
                    "commission": "0",
                    "commissionAsset": "VIRTUAL",
                    "isBuyer": True,
                }
            ],
        )
        self.assertEqual(r1["status"], "UNVERIFIED_COMMISSION")
        self.assertIsNone(r1["net_qty"])

        # Missing commission inside fill
        r2 = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail={
                "orderId": "926294631",
                "executedQty": "3.1",
                "cfxFee": "0",
                "taxFee": "0",
            },
            order_trades=[
                {
                    "tradeId": 1,
                    "orderId": "926294631",
                    "symbol": "VIRTUAL_IDR",
                    "qty": "3.1",
                    "isBuyer": True,
                }
            ],
        )
        self.assertEqual(r2["status"], "UNVERIFIED_COMMISSION")

        # Empty trades
        r3 = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail={
                "orderId": "926294631",
                "executedQty": "3.1",
                "cfxFee": "0",
                "taxFee": "0",
            },
            order_trades=[],
        )
        self.assertEqual(r3["status"], "UNVERIFIED_COMMISSION")

        # Fill sum != executedQty
        r4 = reconcile_buy_net_base_quantity(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            base_asset="VIRTUAL",
            order_detail={
                "orderId": "926294631",
                "executedQty": "3.1",
                "cfxFee": "0",
                "taxFee": "0",
            },
            order_trades=[
                {
                    "tradeId": 1,
                    "orderId": "926294631",
                    "symbol": "VIRTUAL_IDR",
                    "qty": "2.0",
                    "commission": "0",
                    "commissionAsset": "VIRTUAL",
                    "isBuyer": True,
                }
            ],
        )
        self.assertEqual(r4["status"], "UNVERIFIED_COMMISSION")


class TestPlaceOcoVirtualIdrSafety(unittest.TestCase):
    def setUp(self):
        self.client = MagicMock(spec=TokocryptoClient)
        self.client.get_symbol.return_value = _virtual_symbol()
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=3.0962118, locked=0.0
        )
        self.client.get_ticker.return_value = 9550.0
        self.client.get_open_orders.return_value = []
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = []
        self.client.get_symbols.return_value = [_virtual_symbol()]
        self.executor = TokocryptoOrderExecutor(
            self.client, supervised=False, dry_run=False
        )

    @patch(
        "core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim",
        side_effect=lambda oid, tok, st, **kw: {"status": "FINALIZED", "entry_order_id": oid, "oco_state": st, "claim_token": tok},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim",
        side_effect=lambda oid, tok: {"status": "CONFIRMED", "entry_order_id": oid, "claim_token": tok, "oco_state": "OCO_SUBMISSION_PENDING"},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission",
        side_effect=lambda oid, claim_token, **kw: {"status": "CLAIMED", "entry_order_id": oid, "claim_token": claim_token},
    )
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_place_oco_virtual_idr_uses_decimal_net_qty_and_steps_to_3_09(
        self, mock_tg, mock_upd, _mock_claim, _mock_verify, _mock_fin
    ):
        self.client._signed_post.return_value = {
            "code": 0,
            "data": {
                "bOrderListId": "777",
                "orders": [
                    {"orderId": "TP_1", "type": 1, "stopPrice": "0", "price": "10164"},
                    {
                        "orderId": "SL_1",
                        "type": 4,
                        "stopPrice": "9315",
                        "price": "9287",
                    },
                ],
            },
        }
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "SYNTH_TEST_01",
            "oco_state": "OCO_NOT_ATTEMPTED",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": 1700000000000,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
        }
        ok, claimed, _ = self.executor.acquire_oco_claim(trade)
        self.assertTrue(ok)
        resp = self.executor.place_oco(claimed)
        self.assertIsNotNone(resp)
        payload = self.client._signed_post.call_args[0][1]
        self.assertEqual(payload["quantity"], 3.09)
        self.assertEqual(payload["price"], 10164.0)
        self.assertEqual(payload["stopPrice"], 9315.0)
        self.assertIn("3.09 VIRTUAL", mock_tg.call_args[0][0])

    @patch(
        "core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim",
        side_effect=lambda oid, tok, st, **kw: {"status": "FINALIZED", "entry_order_id": oid, "oco_state": st, "claim_token": tok},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim",
        side_effect=lambda oid, tok: {"status": "CONFIRMED", "entry_order_id": oid, "claim_token": tok, "oco_state": "OCO_SUBMISSION_PENDING"},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission",
        side_effect=lambda oid, claim_token, **kw: {"status": "CLAIMED", "entry_order_id": oid, "claim_token": claim_token},
    )
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_place_oco_caps_to_verified_net_qty_even_if_free_balance_is_larger(
        self, mock_tg, mock_upd, _mock_claim, _mock_verify, _mock_fin
    ):
        # Wallet holds pre-existing 10.0 VIRTUAL, but this entry only netted 3.0962118
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=10.0, locked=0.0
        )
        self.client._signed_post.return_value = {
            "code": 0,
            "data": {
                "bOrderListId": "778",
                "orders": [
                    {"orderId": "TP_2", "type": 1, "stopPrice": "0", "price": "10164"},
                    {"orderId": "SL_2", "type": 4, "stopPrice": "9315", "price": "9287"},
                ],
            },
        }
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "SYNTH_TEST_02",
            "oco_state": "OCO_NOT_ATTEMPTED",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": 1700000000000,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
        }
        ok, claimed, _ = self.executor.acquire_oco_claim(trade)
        self.assertTrue(ok)
        resp = self.executor.place_oco(claimed)
        self.assertIsNotNone(resp)
        payload = self.client._signed_post.call_args[0][1]
        self.assertEqual(payload["quantity"], 3.09)

    def test_place_oco_blocks_missing_none_invalid_and_unverified_net_qty(self):
        base = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "SYNTH_BLOCK_DIRECT",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "entry_qty": 3.1,
        }
        # Wallet free balance is larger than gross entry_qty — must NOT enable gross fallback
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=10.0, locked=0.0
        )

        # 1. verified_net_qty missing
        self.assertIsNone(self.executor.place_oco(dict(base)))

        # 2. verified_net_qty is None
        self.assertIsNone(
            self.executor.place_oco(
                {**base, "verified_net_qty": None, "reconciliation_status": "PROVEN_BASE"}
            )
        )

        # 3. Commission status missing
        self.assertIsNone(
            self.executor.place_oco({**base, "verified_net_qty": "3.0962118"})
        )

        # 4. UNVERIFIED_COMMISSION
        self.assertIsNone(
            self.executor.place_oco(
                {
                    **base,
                    "verified_net_qty": "3.0962118",
                    "reconciliation_status": "UNVERIFIED_COMMISSION",
                }
            )
        )

        # 5. UNPROVEN_FEE_OVERLAP
        self.assertIsNone(
            self.executor.place_oco(
                {
                    **base,
                    "verified_net_qty": "3.0962118",
                    "reconciliation_status": "UNPROVEN_FEE_OVERLAP",
                }
            )
        )

        # 6. Zero, negative, malformed, or invalid verified_net_qty
        for bad_qty in ("0", 0, "-1.5", -0.5, "abc", "nan", "inf", True):
            self.assertIsNone(
                self.executor.place_oco(
                    {
                        **base,
                        "verified_net_qty": bad_qty,
                        "reconciliation_status": "PROVEN_BASE",
                    }
                )
            )

        # 7. reconciliation_verified=False overrides even valid status string
        self.assertIsNone(
            self.executor.place_oco(
                {
                    **base,
                    "verified_net_qty": "3.0962118",
                    "reconciliation_status": "PROVEN_BASE",
                    "reconciliation_verified": False,
                }
            )
        )

        # 8. Dry-run direct caller also cannot bypass missing verified_net_qty
        dry_exec = TokocryptoOrderExecutor(
            self.client, supervised=False, dry_run=True
        )
        self.assertIsNone(dry_exec.place_oco(dict(base)))

        self.client._signed_post.assert_not_called()

    def test_place_oco_fails_closed_on_get_balance_error_or_zero_free(self):
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "SYNTH_TEST_03",
            "entry_price": 9501.0,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
        }
        # Error from get_balance must NOT fall through to gross 3.1
        self.client.get_balance.side_effect = TokocryptoError("balance timeout")
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

        # Real zero free balance (locked=3.09) must fail closed
        self.client.get_balance.side_effect = None
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=0.0, locked=3.09
        )
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

    def test_place_oco_rejects_below_sl_price_and_ambiguous_ownership(self):
        # Price fell below SL (9200 <= 9315)
        self.client.get_ticker.return_value = 9200.0
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "SYNTH_TEST_04",
            "entry_price": 9501.0,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
        }
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

        # Ambiguous ownership (other open unprotected position sharing base asset) -> fail closed
        self.client.get_ticker.return_value = 9550.0
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=10.0, locked=0.0
        )
        trade["other_unprotected_same_base_count"] = 1
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

    def test_base_asset_extraction_and_cross_pair_lock_sharing(self):
        self.assertEqual(_extract_base_asset("VIRTUAL_IDR"), "VIRTUAL")
        self.assertEqual(_extract_base_asset("VIRTUAL_USDT"), "VIRTUAL")
        self.assertEqual(_extract_base_asset("VIRTUAL_USDT", _virtual_symbol()), "VIRTUAL")
        # Non-string base_asset on MagicMock falls back safely
        self.assertEqual(_extract_base_asset("VIRTUAL_USDT", MagicMock()), "VIRTUAL")

        self.assertIs(base_asset_lock("VIRTUAL_IDR"), base_asset_lock("VIRTUAL_USDT"))
        self.assertIsNot(base_asset_lock("VIRTUAL_IDR"), base_asset_lock("SOL_IDR"))

        recon = calculate_unallocated_base_balance(
            free_balance="3.0962118",
            locked_balance="1.5",
            target_qty="3.1",
            other_unprotected_qty="0.5",
        )
        self.assertEqual(recon["allocatable_free"], Decimal("2.5962118"))
        self.assertEqual(recon["sellable_qty"], Decimal("2.5962118"))


class TestMonitorFailClosedOcoIntegration(unittest.TestCase):
    def setUp(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        order_executor_module._ACTIVE_ENTRY_SUBMISSIONS.clear()
        order_executor_module._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        order_executor_module._UNKNOWN_OCO_SUBMISSIONS.clear()

        self.client = MagicMock(spec=TokocryptoClient)
        self.client.get_symbol.return_value = _virtual_symbol()
        self.client.get_open_orders.return_value = []
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=10.0, locked=0.0
        )
        self.client.get_ticker.return_value = 9550.0
        self.client.get_open_orders.return_value = []
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = []
        self.client.get_symbols.return_value = [_virtual_symbol()]
        self.executor = TokocryptoOrderExecutor(
            self.client, supervised=False, dry_run=False
        )
        self.monitor = TokocryptoPositionMonitor(self.client, self.executor)

    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry",
        side_effect=lambda oid, **kw: {
            "status": "UPDATED",
            "entry_order_id": oid,
            "current_entry_status": kw.get("target_entry_status"),
            "current_exit_status": kw.get("target_exit_status", "OPEN"),
            "current_oco_state": kw.get("target_oco_state"),
        },
    )
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_monitor_phase_a_missing_commission_blocks_oco_post_and_marks_reconciliation_required(
        self, mock_tg, mock_phase_a_rpc
    ):
        oid = "SYNTH_MON_01"
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": oid,
            "entry_status": "NEW",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_qty": 3.1,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "b_order_list_id": "",
            "tp_order_id": "",
            "sl_order_id": "",
        }
        # Detail misses cfxFee/taxFee AND trades empty -> UNVERIFIED_COMMISSION
        self.client.get_order_detail.return_value = {
            "orderId": oid,
            "symbol": "VIRTUAL_IDR",
            "status": 2,
            "executedQty": "3.1",
            "executedPrice": "9501",
            "time": 1700000000000,
        }
        self.client.get_order_trades.return_value = []

        self.monitor._check_one(trade, verbose=False)

        self.client._signed_post.assert_not_called()
        self.assertTrue(
            any(
                c.kwargs.get("target_oco_state") == "RECONCILIATION_REQUIRED"
                and c.kwargs.get("target_entry_status") == "FILLED"
                for c in mock_phase_a_rpc.call_args_list
            )
        )

    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry",
        side_effect=lambda oid, **kw: {
            "status": "UPDATED",
            "entry_order_id": oid,
            "current_entry_status": kw.get("target_entry_status"),
            "current_exit_status": kw.get("target_exit_status", "OPEN"),
            "current_oco_state": kw.get("target_oco_state"),
        },
    )
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_monitor_phase_a_unproven_fee_overlap_blocks_oco_and_prevents_retry_loop(
        self, mock_tg, mock_phase_a_rpc
    ):
        oid = "SYNTH_MON_02"
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": oid,
            "entry_status": "NEW",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_qty": 3.1,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "b_order_list_id": "",
            "tp_order_id": "",
            "sl_order_id": "",
        }
        self.client.get_order_detail.return_value = {
            "orderId": oid,
            "symbol": "VIRTUAL_IDR",
            "status": 2,
            "executedQty": "3.1",
            "executedPrice": "9501",
            "cfxFee": "0.0006882",
            "taxFee": "0",
            "taxFeeAsset": "VIRTUAL",
            "time": 1700000000000,
        }
        self.client.get_order_trades.return_value = [
            {
                "tradeId": 7001,
                "orderId": oid,
                "symbol": "VIRTUAL_IDR",
                "qty": "3.1",
                "price": "9501",
                "commission": "0.0031",
                "commissionAsset": "VIRTUAL",
                "isBuyer": True,
            }
        ]

        # Cycle 1 (Phase A -> Phase B): blocked as UNPROVEN_FEE_OVERLAP
        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()

        last_kwargs = mock_phase_a_rpc.call_args_list[-1].kwargs
        self.assertEqual(last_kwargs["target_oco_state"], "RECONCILIATION_REQUIRED")
        self.assertEqual(
            last_kwargs["raw_entry_order"]["commission_reconciliation"]["status"],
            "UNPROVEN_FEE_OVERLAP",
        )

        # Cycle 2 (already FILLED + RECONCILIATION_REQUIRED): must NOT submit or duplicate
        trade_cycle_2 = {
            **trade,
            "entry_status": "FILLED",
            "oco_state": "RECONCILIATION_REQUIRED",
        }
        self.monitor._check_one(trade_cycle_2, verbose=False)
        self.client._signed_post.assert_not_called()

    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_to_reconciliation_required",
        return_value={"status": "UPDATED", "oco_state": "RECONCILIATION_REQUIRED"},
    )
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_monitor_phase_b_filled_without_verified_qty_blocks_when_evidence_missing(
        self, mock_tg, mock_escalate
    ):
        oid = "SYNTH_MON_03"
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": oid,
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "oco_state": "OCO_NOT_ATTEMPTED",
            "oco_placement_attempts": 0,
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_qty": 3.1,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "b_order_list_id": "",
            "tp_order_id": "",
            "sl_order_id": "",
        }
        # Re-query during Phase B returns order detail without fee proof
        self.client.get_order_detail.return_value = {
            "orderId": oid,
            "symbol": "VIRTUAL_IDR",
            "status": 2,
            "executedQty": "3.1",
        }
        self.client.get_order_trades.return_value = []

        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()
        mock_escalate.assert_called_once()
        self.assertEqual(mock_escalate.call_args.args[0], oid)
        self.assertEqual(mock_escalate.call_args.kwargs.get("expected_oco_state"), "OCO_NOT_ATTEMPTED")

    @patch("core.executors.tokocrypto_position_monitor.fetch_all_tokocrypto_strict")
    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_to_reconciliation_required",
        return_value={"status": "UPDATED", "oco_state": "RECONCILIATION_REQUIRED"},
    )
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_monitor_blocks_ambiguous_same_base_asset_ownership_without_oco_post(
        self, mock_tg, mock_escalate, mock_fetch
    ):
        # Two OPEN positions sharing base asset VIRTUAL without locked OCO -> fail closed
        mock_fetch.return_value = [
            {
                "symbol": "VIRTUAL_IDR",
                "entry_order_id": "OWN_A",
                "entry_status": "FILLED",
                "exit_status": "OPEN",
                "oco_state": "OCO_NOT_ATTEMPTED",
                "entry_price": 9501.0,
                "entry_qty": 3.1,
                "verified_net_qty": "3.09",
                "reconciliation_status": "PROVEN_BASE",
                "tp_price": 10164.0,
                "sl_price": 9315.0,
                "b_order_list_id": "",
                "tp_order_id": "",
                "sl_order_id": "",
            },
            {
                "symbol": "VIRTUAL_USDT",
                "entry_order_id": "OWN_B",
                "entry_status": "FILLED",
                "exit_status": "OPEN",
                "oco_state": "OCO_NOT_ATTEMPTED",
                "entry_price": 0.6,
                "entry_qty": 2.0,
                "verified_net_qty": "1.99",
                "reconciliation_status": "PROVEN_BASE",
                "tp_price": 0.7,
                "sl_price": 0.5,
                "b_order_list_id": "",
                "tp_order_id": "",
                "sl_order_id": "",
            },
        ]
        self.monitor.check_positions(verbose=False)
        self.client._signed_post.assert_not_called()
        self.assertEqual(mock_escalate.call_count, 2)
        self.assertEqual(
            {c.args[0] for c in mock_escalate.call_args_list},
            {"OWN_A", "OWN_B"},
        )

    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry",
        side_effect=lambda oid, **kw: {
            "status": "UPDATED",
            "entry_order_id": oid,
            "current_entry_status": kw.get("target_entry_status"),
            "current_exit_status": kw.get("target_exit_status", "OPEN"),
            "current_oco_state": kw.get("target_oco_state"),
        },
    )
    @patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim",
           side_effect=lambda oid, tok: {"status": "CONFIRMED", "entry_order_id": oid, "claim_token": tok, "oco_state": "OCO_SUBMISSION_PENDING"})
    @patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim",
           side_effect=lambda oid, tok, st, **kw: {"status": "FINALIZED", "entry_order_id": oid, "oco_state": st, "claim_token": tok})
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission",
           side_effect=lambda oid, claim_token, **kw: {"status": "CLAIMED", "entry_order_id": oid, "claim_token": claim_token})
    @patch("core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim",
           side_effect=lambda oid, tok, st, **kw: {"status": "FINALIZED", "entry_order_id": oid, "oco_state": st, "claim_token": tok})
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_monitor_phase_a_b_places_oco_only_with_proven_net_qty_and_never_uses_excess_free(
        self, mock_mon_tg, mock_mon_upd, mock_exec_tg, mock_exec_upd, mock_exec_fin, mock_mon_claim, mock_mon_fin, _mock_exec_ver, _mock_phase_a_rpc
    ):
        oid = "SYNTH_MON_OK"
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": oid,
            "entry_status": "NEW",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_qty": 3.1,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "b_order_list_id": "",
            "tp_order_id": "",
            "sl_order_id": "",
        }
        # Wallet has pre-existing 10.0 VIRTUAL; proven net qty = 3.1 - 0.0031 = 3.0969 -> floor 3.09
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=10.0, locked=0.0
        )
        self.client.get_order_detail.return_value = {
            "orderId": oid,
            "symbol": "VIRTUAL_IDR",
            "status": 2,
            "executedQty": "3.1",
            "executedPrice": "9501",
            "cfxFee": "0",
            "taxFee": "0",
            "taxFeeAsset": "VIRTUAL",
            "time": 1700000000000,
        }
        self.client.get_order_trades.return_value = [
            {
                "tradeId": 8001,
                "orderId": oid,
                "symbol": "VIRTUAL_IDR",
                "qty": "3.1",
                "price": "9501",
                "commission": "0.0031",
                "commissionAsset": "VIRTUAL",
                "isBuyer": True,
            }
        ]
        self.client.get_order_history.return_value = []
        self.client._signed_post.return_value = {
            "code": 0,
            "data": {
                "bOrderListId": "9001",
                "orders": [
                    {"orderId": "TP_OK", "type": 1, "stopPrice": "0", "price": "10164"},
                    {
                        "orderId": "SL_OK",
                        "type": 4,
                        "stopPrice": "9315",
                        "price": "9287",
                    },
                ],
            },
        }

        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_called_once()
        endpoint, payload = self.client._signed_post.call_args[0]
        self.assertEqual(endpoint, "/open/v1/orders/oco")
        self.assertEqual(payload["quantity"], 3.09)


class TestInventoryOwnershipAndManualSellSafety(unittest.TestCase):
    """P0 regression suite A-J: manual SELL reconciliation, inventory ownership, and Trade #35 exclusion."""

    ENTRY_MS = 1700000000000
    SELL_MS = 1700000120000

    def setUp(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        order_executor_module._ACTIVE_ENTRY_SUBMISSIONS.clear()
        order_executor_module._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        order_executor_module._UNKNOWN_OCO_SUBMISSIONS.clear()
        order_executor_module._ACTIVE_RECOVERY_SUBMISSIONS.clear()

        self.client = MagicMock(spec=TokocryptoClient)
        self.client.normalize_symbol = TokocryptoClient.normalize_symbol
        self.client.round_tick = TokocryptoClient.round_tick
        self.client.round_step = TokocryptoClient.round_step
        self.client.get_symbol.return_value = _virtual_symbol()
        self.client.get_ticker.return_value = 9600.0
        self.client.get_open_orders.return_value = []
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = []
        self.client.get_symbols.return_value = [_virtual_symbol()]
        self.executor = TokocryptoOrderExecutor(
            self.client, supervised=False, trading_phase="PHASE_3", dry_run=False
        )
        self.monitor = TokocryptoPositionMonitor(self.client, self.executor)

    def _base_verified_trade(self, **overrides):
        t = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "SYNTH_OWN_800",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": self.ENTRY_MS,
            "entry_notional_idr": 29453.1,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "oco_state": "OCO_NOT_ATTEMPTED",
            "b_order_list_id": "",
            "tp_order_id": "",
            "sl_order_id": "",
        }
        t.update(overrides)
        return t

    def _mock_manual_sell(self, qty_str: str, price_str: str = "9800", order_id: str = "MAN_SELL_1"):
        self.client.get_order_history.return_value = [
            {
                "orderId": order_id,
                "symbol": "VIRTUAL_IDR",
                "side": 1,  # SELL
                "status": 2,  # FILLED
                "executedQty": qty_str,
                "executedPrice": price_str,
                "createTime": self.SELL_MS,
            }
        ]
        self.client.get_order_trades.return_value = [
            {
                "tradeId": f"TR_{order_id}",
                "orderId": order_id,
                "symbol": "VIRTUAL_IDR",
                "qty": qty_str,
                "price": price_str,
                "commission": "0",
                "commissionAsset": "IDR",
                "isBuyer": False,
                "time": self.SELL_MS,
            }
        ]

    # A. Full manual SELL, zero wallet balance
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_a_full_manual_sell_zero_balance_closes_safely_no_order_post(self, mock_tg, mock_upd):
        self._mock_manual_sell("3.09", price_str="9800", order_id="MAN_FULL_1")
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=0.0, locked=0.0)
        trade = self._base_verified_trade()

        # Direct place_oco must NOT post OCO
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

        # Monitor detects verified manual closure -> MANUAL_CLOSED with evidence, zero OCO POST
        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()
        payload = mock_upd.call_args[0][1]
        self.assertEqual(payload["exit_status"], "MANUAL_CLOSED")
        self.assertEqual(payload["oco_state"], "MANUAL_CLOSED")
        self.assertEqual(payload["exit_reason"], "MANUAL_SELL_RECONCILED")
        self.assertEqual(payload["exit_price"], 9800.0)
        self.assertEqual(payload["exit_time"], self.SELL_MS)
        ev = payload["raw_exit_detail"]["manual_close_evidence"]
        self.assertEqual(ev["manual_sell_order_ids"], ["MAN_FULL_1"])
        self.assertEqual(ev["manual_sell_trade_ids"], ["TR_MAN_FULL_1"])
        self.assertTrue(ev["is_residual_dust"])
        mock_tg.assert_called_once()

    # B. Full manual SELL, unrelated pre-existing wallet holdings remain
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_b_full_manual_sell_with_unrelated_wallet_holdings_never_sells_unrelated(
        self, mock_tg, mock_upd
    ):
        self._mock_manual_sell("3.09", price_str="9900", order_id="MAN_FULL_2")
        # Wallet still holds 10.0 pre-existing unrelated VIRTUAL!
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=10.0, locked=0.0)
        trade = self._base_verified_trade()

        # Direct place_oco must refuse to touch the unrelated 10.0 VIRTUAL
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

        # Monitor resolves MANUAL_CLOSED cleanly and NEVER submits OCO against the 10.0 VIRTUAL
        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()
        payload = mock_upd.call_args[0][1]
        self.assertEqual(payload["exit_status"], "MANUAL_CLOSED")
        self.assertEqual(payload["oco_state"], "MANUAL_CLOSED")

    # C. Partial manual SELL, remaining attributable qty > 0
    @patch(
        "core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim",
        side_effect=lambda oid, tok, st, **kw: {"status": "FINALIZED", "entry_order_id": oid, "oco_state": st, "claim_token": tok},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim",
        side_effect=lambda oid, tok: {"status": "CONFIRMED", "entry_order_id": oid, "claim_token": tok, "oco_state": "OCO_SUBMISSION_PENDING"},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission",
        side_effect=lambda oid, claim_token, **kw: {"status": "CLAIMED", "entry_order_id": oid, "claim_token": claim_token},
    )
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_c_partial_manual_sell_caps_oco_to_remaining_attributable_qty(
        self, mock_tg, mock_upd, _mock_claim, _mock_verify, _mock_fin
    ):
        # Net BUY 9.987654; manual SELL 3.5 -> remaining = 6.487654 -> floor(step 0.01) = 6.48 (>= min_notional)
        self._mock_manual_sell("3.5", order_id="MAN_PART_1")
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=25.0, locked=0.0)
        self.client._signed_post.return_value = {
            "code": 0,
            "data": {
                "bOrderListId": "901",
                "orders": [
                    {"orderId": "TP_C", "type": 1, "stopPrice": "0", "price": "10164"},
                    {"orderId": "SL_C", "type": 4, "stopPrice": "9315", "price": "9287"},
                ],
            },
        }
        trade = self._base_verified_trade(entry_qty=10.0, verified_net_qty="9.987654")
        ok, claimed, _ = self.executor.acquire_oco_claim(trade)
        self.assertTrue(ok)
        resp = self.executor.place_oco(claimed)
        self.assertIsNotNone(resp)
        endpoint, payload = self.client._signed_post.call_args[0]
        self.assertEqual(endpoint, "/open/v1/orders/oco")
        self.assertEqual(payload["quantity"], 6.48)

    # D. Partial manual SELL + pre-existing wallet holdings smaller or larger
    @patch(
        "core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim",
        side_effect=lambda oid, tok, st, **kw: {"status": "FINALIZED", "entry_order_id": oid, "oco_state": st, "claim_token": tok},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim",
        side_effect=lambda oid, tok: {"status": "CONFIRMED", "entry_order_id": oid, "claim_token": tok, "oco_state": "OCO_SUBMISSION_PENDING"},
    )
    @patch(
        "core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission",
        side_effect=lambda oid, claim_token, **kw: {"status": "CLAIMED", "entry_order_id": oid, "claim_token": claim_token},
    )
    @patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_d_partial_manual_sell_wallet_balance_acts_strictly_as_downward_cap(
        self, mock_tg, mock_upd, _mock_claim, _mock_verify, _mock_fin
    ):
        # Net BUY 9.987654; manual SELL 3.5 -> remaining attributable = 6.487654 (step 6.48)
        self._mock_manual_sell("3.5", order_id="MAN_PART_2")
        self.client._signed_post.return_value = {
            "code": 0,
            "data": {
                "bOrderListId": "902",
                "orders": [
                    {"orderId": "TP_D", "type": 1, "stopPrice": "0", "price": "10164"},
                    {"orderId": "SL_D", "type": 4, "stopPrice": "9315", "price": "9287"},
                ],
            },
        }
        # Smaller free balance (4.0) < remaining attributable (6.487654) -> caps down to 4.0
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=4.0, locked=0.0)
        ok1, claimed1, _ = self.executor.acquire_oco_claim(
            self._base_verified_trade(
                entry_order_id="SYNTH_OWN_D1",
                entry_qty=10.0,
                verified_net_qty="9.987654",
            )
        )
        self.assertTrue(ok1)
        resp = self.executor.place_oco(claimed1)
        self.assertIsNotNone(resp)
        self.assertEqual(self.client._signed_post.call_args[0][1]["quantity"], 4.0)

        # Larger free balance (50.0) > remaining attributable (6.487654) -> never scales above 6.48
        self.client._signed_post.reset_mock()
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=50.0, locked=0.0)
        ok2, claimed2, _ = self.executor.acquire_oco_claim(
            self._base_verified_trade(
                entry_order_id="SYNTH_OWN_D2",
                entry_qty=10.0,
                verified_net_qty="9.987654",
            )
        )
        self.assertTrue(ok2)
        resp2 = self.executor.place_oco(claimed2)
        self.assertIsNotNone(resp2)
        self.assertEqual(self.client._signed_post.call_args[0][1]["quantity"], 6.48)

    # E. Incomplete/unmatched/truncated SELL evidence fails closed
    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_to_reconciliation_required",
        return_value={"status": "UPDATED", "oco_state": "RECONCILIATION_REQUIRED"},
    )
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_e_unmatched_or_truncated_sell_history_fails_closed(
        self, mock_tg, mock_upd, mock_escalate
    ):
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=10.0, locked=0.0)

        # Subcase 1: SELL order in history with no fill in get_order_trades
        self.client.get_order_history.return_value = [
            {
                "orderId": "MAN_NO_FILL",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "3.09",
                "executedPrice": "9800",
                "createTime": self.SELL_MS,
            }
        ]
        self.client.get_order_trades.return_value = []
        t1 = self._base_verified_trade(entry_order_id="SYNTH_E1")
        self.assertIsNone(self.executor.place_oco(t1))
        self.monitor._check_one(t1, verbose=False)
        self.client._signed_post.assert_not_called()
        mock_escalate.assert_called_once()
        self.assertEqual(mock_escalate.call_args.args[0], "SYNTH_E1")
        mock_upd.assert_not_called()

        # Subcase 2: Fill exists without matching order history record
        mock_escalate.reset_mock()
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "ORPHAN_TR_1",
                "orderId": "ORPHAN_SELL_1",
                "symbol": "VIRTUAL_IDR",
                "qty": "3.09",
                "price": "9800",
                "isBuyer": False,
                "time": self.SELL_MS,
            }
        ]
        t2 = self._base_verified_trade(entry_order_id="SYNTH_E2")
        self.assertIsNone(self.executor.place_oco(t2))
        self.monitor._check_one(t2, verbose=False)
        self.client._signed_post.assert_not_called()
        mock_escalate.assert_called_once()
        self.assertEqual(mock_escalate.call_args.args[0], "SYNTH_E2")

        # Subcase 3: Truncated order history (len >= 1000)
        mock_escalate.reset_mock()
        self.client.get_order_history.return_value = [
            {
                "orderId": f"OLD_{i}",
                "symbol": "VIRTUAL_IDR",
                "side": 0,
                "status": 2,
                "executedQty": "1",
                "createTime": self.ENTRY_MS - 1000,
            }
            for i in range(1000)
        ]
        self.client.get_order_trades.return_value = []
        t3 = self._base_verified_trade(entry_order_id="SYNTH_E3")
        self.assertIsNone(self.executor.place_oco(t3))
        self.monitor._check_one(t3, verbose=False)
        self.client._signed_post.assert_not_called()
        mock_escalate.assert_called_once()
        self.assertEqual(mock_escalate.call_args.args[0], "SYNTH_E3")

    # F. Zero wallet balance WITHOUT any SELL order/fill proof never marks MANUAL_CLOSED
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_recovery", return_value=True)
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_f_zero_balance_without_sell_proof_never_marks_manual_closed(
        self, mock_tg, mock_upd, mock_claim
    ):
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=0.0, locked=0.0)
        self.client.get_open_orders.return_value = []
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = []
        self.client.get_symbols.return_value = [_virtual_symbol()]
        self.client.get_order_detail.side_effect = lambda sym, oid: (
            {"orderId": "TP_F", "status": 6, "executedQty": "0", "executedPrice": "0"}
            if oid == "TP_F"
            else {"orderId": "SL_F", "status": 0, "executedQty": "0", "executedPrice": "0", "origQty": "3.09"}
        )
        trade = self._base_verified_trade(
            entry_order_id="SYNTH_F1",
            tp_order_id="TP_F",
            sl_order_id="SL_F",
            b_order_list_id="BOL_F",
            oco_state="EXECUTING",
            expired_leg_detected_at="2026-11-15T10:00:00+00:00",
        )
        with patch("time.sleep", return_value=None), patch.object(
            self.executor, "cancel_order", return_value=True
        ):
            self.monitor._check_one(trade, verbose=False)

        self.client._signed_post.assert_not_called()
        for call_obj in mock_upd.call_args_list:
            self.assertNotEqual(call_obj[0][1].get("exit_status"), "MANUAL_CLOSED")
            self.assertNotEqual(call_obj[0][1].get("oco_state"), "MANUAL_CLOSED")
        self.assertEqual(mock_upd.call_args_list[-1][0][1]["oco_state"], "RECONCILIATION_REQUIRED")

    # G. Stuck SL recovery + manual close + unrelated balance + direct execute_market_sell guard
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_recovery")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_g_stuck_sl_recovery_blocks_market_sell_when_manually_closed_or_direct_unverified(
        self, mock_tg, mock_upd, mock_claim
    ):
        self._mock_manual_sell("3.09", price_str="9750", order_id="MAN_STUCK_1")
        # Wallet holds 5.0 unrelated VIRTUAL!
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=5.0, locked=0.0)
        self.client.get_open_orders.return_value = [
            {"orderId": "SL_G", "symbol": "VIRTUAL_IDR", "side": 1, "status": 0}
        ]
        self.client.get_order_detail.side_effect = lambda sym, oid: (
            {"orderId": "TP_G", "status": 6, "executedQty": "0", "executedPrice": "0"}
            if oid == "TP_G"
            else {"orderId": "SL_G", "status": 0, "executedQty": "0", "executedPrice": "0", "origQty": "3.09"}
        )
        trade = self._base_verified_trade(
            entry_order_id="SYNTH_G1",
            tp_order_id="TP_G",
            sl_order_id="SL_G",
            b_order_list_id="BOL_G",
            oco_state="EXECUTING",
            expired_leg_detected_at="2026-11-15T10:00:00+00:00",
        )
        # Monitor Phase C detects MANUAL_CLOSED before claiming DB recovery or touching exchange orders
        self.monitor._check_one(trade, verbose=False)
        mock_claim.assert_not_called()
        self.client._signed_post.assert_not_called()
        self.assertEqual(mock_upd.call_args[0][1]["exit_status"], "MANUAL_CLOSED")

        # Direct recover_stuck_sl also refuses to sell the 5.0 unrelated VIRTUAL
        # (even if SL leg gets canceled, open_orders becomes empty, and free balance is 5.0)
        self.client.get_open_orders.return_value = []
        with patch.object(self.executor, "cancel_order", return_value=True):
            direct_res = self.executor.recover_stuck_sl(trade)
        self.assertIsNotNone(direct_res)
        self.assertEqual(direct_res["state"], "MANUAL_CLOSED")
        self.client._signed_post.assert_not_called()

        # Direct execute_market_sell without verified trade/context fails closed
        self.assertIsNone(self.executor.execute_market_sell("VIRTUAL_IDR", 3.09))
        self.client._signed_post.assert_not_called()

    # H. Unverified BUY commission on recover_stuck_sl
    def test_h_recover_stuck_sl_blocks_unverified_buy_commission(self):
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=5.0, locked=0.0)
        for bad_trade in (
            self._base_verified_trade(
                entry_order_id="SYNTH_H1",
                sl_order_id="SL_H",
                reconciliation_status="UNVERIFIED_COMMISSION",
                reconciliation_verified=False,
            ),
            self._base_verified_trade(
                entry_order_id="SYNTH_H2",
                sl_order_id="SL_H",
                reconciliation_status="UNPROVEN_FEE_OVERLAP",
                reconciliation_verified=False,
            ),
            self._base_verified_trade(
                entry_order_id="SYNTH_H3",
                sl_order_id="SL_H",
                verified_net_qty=None,
            ),
        ):
            self.assertIsNone(self.executor.recover_stuck_sl(bad_trade))
            self.client._signed_post.assert_not_called()

    # I. Concurrent/second open BUY on same base asset fails closed
    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_to_reconciliation_required",
        return_value={"status": "UPDATED", "oco_state": "RECONCILIATION_REQUIRED"},
    )
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_i_concurrent_post_entry_buy_fails_closed(self, mock_tg, mock_upd, mock_escalate):
        self.client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=10.0, locked=0.0)
        self.client.get_order_history.return_value = [
            {
                "orderId": "OTHER_BUY_2",
                "symbol": "VIRTUAL_IDR",
                "side": 0,  # BUY
                "status": 2,
                "executedQty": "5.0",
                "executedPrice": "9600",
                "createTime": self.ENTRY_MS + 5000,
            }
        ]
        trade = self._base_verified_trade(entry_order_id="SYNTH_I1")
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()
        mock_escalate.assert_called_once()
        self.assertEqual(mock_escalate.call_args.args[0], "SYNTH_I1")
        mock_upd.assert_not_called()

    # J. Trade #35 (VIRTUAL_IDR, entry_order_id=926294631) explicitly untouched
    @patch("core.executors.tokocrypto_position_monitor.fetch_all_tokocrypto_strict")
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_recovery")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_j_trade_35_explicitly_excluded_everywhere(
        self, mock_tg, mock_upd, mock_claim, mock_fetch
    ):
        from core.clients.tokocrypto_order_executor import reconcile_position_sell_inventory

        trade_35 = self._base_verified_trade(
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            sl_order_id="SL_35",
            tp_order_id="TP_35",
            oco_state="EXECUTING",
        )
        mock_fetch.return_value = [trade_35]

        # 1. Inventory helper
        recon_35 = reconcile_position_sell_inventory(
            self.client, trade_35, "VIRTUAL_IDR", Decimal("3.0962118")
        )
        self.assertEqual(recon_35["status"], "EXCLUDED_TRADE")
        self.assertFalse(recon_35["verified"])

        # 2. Monitor loop & single check
        with patch.object(self.monitor, "_check_and_notify_dust"):
            self.monitor.check_positions(verbose=False)
        self.monitor._check_one(trade_35, verbose=False)

        # 3. Direct executor methods
        self.assertIsNone(self.executor.place_oco(trade_35))
        self.assertIsNone(self.executor.recover_stuck_sl(trade_35))
        self.assertIsNone(self.executor.execute_market_sell("VIRTUAL_IDR", 3.09, trade=trade_35))

        # Zero exchange calls and zero Supabase writes
        self.client._signed_post.assert_not_called()
        self.client.get_order_detail.assert_not_called()
        self.client.get_open_orders.assert_not_called()
        self.client.get_order_history.assert_not_called()
        self.client.get_order_trades.assert_not_called()
        self.client.get_balance.assert_not_called()
        mock_upd.assert_not_called()
        mock_claim.assert_not_called()
        mock_tg.assert_not_called()


class TestP01SellOwnershipBypassFixes(unittest.TestCase):
    """P0.1 regression tests 1-14 verifying fail-closed SELL ownership & bypass fixes."""

    ENTRY_MS = 1700000000000
    SELL_MS = 1700000120000

    def setUp(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        order_executor_module._ACTIVE_ENTRY_SUBMISSIONS.clear()
        order_executor_module._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        order_executor_module._UNKNOWN_OCO_SUBMISSIONS.clear()
        order_executor_module._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        with order_executor_module._MARKET_SELL_AUTH_LOCK:
            order_executor_module._PENDING_MARKET_SELL_AUTHS.clear()
        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = None

        self.client = MagicMock(spec=TokocryptoClient)
        self.client.normalize_symbol = TokocryptoClient.normalize_symbol
        self.client.round_tick = TokocryptoClient.round_tick
        self.client.round_step = TokocryptoClient.round_step
        self.client.get_symbol.return_value = _virtual_symbol()
        self.client.get_symbols.return_value = [_virtual_symbol()]
        self.client.get_ticker.return_value = 9600.0
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=3.0962118, locked=0.0
        )
        self.client.get_open_orders.return_value = []
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = []
        self.executor = TokocryptoOrderExecutor(
            self.client, supervised=False, trading_phase="PHASE_3", dry_run=False
        )
        self.monitor = TokocryptoPositionMonitor(self.client, self.executor)

    def tearDown(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        with order_executor_module._MARKET_SELL_AUTH_LOCK:
            order_executor_module._PENDING_MARKET_SELL_AUTHS.clear()
        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = None

    def _base_trade(self, **overrides):
        t = {
            "id": 9901,
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "P01_BUY_900",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": self.ENTRY_MS,
            "entry_notional_idr": 29453.1,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "oco_state": "OCO_NOT_ATTEMPTED",
            "tp_price": 10164.0,
            "sl_price": 9315.0,
        }
        t.update(overrides)
        return t

    # 1. Missing entry BUY fill timestamp -> no wall-clock fallback, RECONCILIATION_REQUIRED, OCO & SELL blocked
    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry",
        side_effect=lambda oid, **kw: {
            "status": "UPDATED",
            "entry_order_id": oid,
            "current_entry_status": kw.get("target_entry_status"),
            "current_exit_status": kw.get("target_exit_status", "OPEN"),
            "current_oco_state": kw.get("target_oco_state"),
        },
    )
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_01_missing_entry_timestamp_blocks_oco_and_recovery_no_wallclock_fallback(
        self, mock_tg, mock_phase_a_rpc
    ):
        oid = "P01_NO_TS_01"
        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": oid,
            "entry_status": "NEW",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_qty": 3.1,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
        }
        # Exchange entry detail has NO createTime or time
        self.client.get_order_detail.return_value = {
            "orderId": oid,
            "symbol": "VIRTUAL_IDR",
            "status": 2,
            "executedQty": "3.1",
            "executedPrice": "9501",
            "cfxFee": "0.0006882",
            "taxFee": "0.0031",
            "taxFeeAsset": "VIRTUAL",
        }
        self.monitor._check_one(trade, verbose=False)

        self.client._signed_post.assert_not_called()
        mock_phase_a_rpc.assert_called()
        saved_kwargs = mock_phase_a_rpc.call_args.kwargs
        self.assertIsNone(saved_kwargs["entry_fill_time"])
        self.assertEqual(saved_kwargs["target_oco_state"], "RECONCILIATION_REQUIRED")

        # Subsequent direct paths also remain blocked without timestamp
        self.client.get_order_detail.return_value = {
            "orderId": "SL_NO_TS",
            "symbol": "VIRTUAL_IDR",
            "status": 0,
            "type": 4,
            "stopPrice": "9315",
            "executedQty": "0",
            "origQty": "3.09",
        }
        filled_no_ts = self._base_trade(
            entry_order_id=oid,
            entry_fill_time=None,
            sl_order_id="SL_NO_TS",
            tp_order_id="TP_NO_TS",
        )
        self.assertIsNone(self.executor.place_oco(filled_no_ts))
        self.assertIsNone(self.executor.recover_stuck_sl(filled_no_ts))
        self.assertIsNone(self.executor.execute_market_sell("VIRTUAL_IDR", 3.09, trade=filled_no_ts))
        self.client._signed_post.assert_not_called()

    # 2. Malformed / zero / ambiguous (createTime > time) entry timestamp fails closed
    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_phase_a_entry",
        side_effect=lambda oid, **kw: {
            "status": "UPDATED",
            "entry_order_id": oid,
            "current_entry_status": kw.get("target_entry_status"),
            "current_exit_status": kw.get("target_exit_status", "OPEN"),
            "current_oco_state": kw.get("target_oco_state"),
        },
    )
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_02_malformed_zero_or_ambiguous_entry_timestamp_fails_closed(
        self, mock_tg, mock_phase_a_rpc
    ):
        from core.clients.tokocrypto_order_executor import extract_exchange_entry_time_ms

        for bad_detail in (
            {"createTime": 0, "time": 0},
            {"createTime": "not-a-ts"},
            {"time": float("nan")},
            {"createTime": True},
            {"createTime": 1700000900000, "time": 1700000000000},  # createTime > time ambiguous
        ):
            ts_ms, reason = extract_exchange_entry_time_ms(bad_detail)
            self.assertEqual(ts_ms, 0)
            self.assertNotEqual(reason, "OK")

        trade = {
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "P01_BAD_TS_02",
            "entry_status": "NEW",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_qty": 3.1,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
        }
        self.client.get_order_detail.return_value = {
            "orderId": "P01_BAD_TS_02",
            "symbol": "VIRTUAL_IDR",
            "status": 2,
            "executedQty": "3.1",
            "executedPrice": "9501",
            "createTime": 1700000900000,
            "time": 1700000000000,
        }
        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()
        self.assertEqual(mock_phase_a_rpc.call_args.kwargs["target_oco_state"], "RECONCILIATION_REQUIRED")
        self.assertIsNone(mock_phase_a_rpc.call_args.kwargs["entry_fill_time"])

    # 3. Forged _VERIFIED_MARKET_SELL_CONTEXT.auth dict rejected
    def test_03_forged_thread_local_auth_dict_rejected(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = {
            "symbol": "VIRTUAL_IDR",
            "max_qty": Decimal("3.09"),
            "entry_order_id": "P01_BUY_900",
            "nonce": "forged_fake_nonce_not_registered",
        }
        res = self.executor.execute_market_sell("VIRTUAL_IDR", 3.09)
        self.assertIsNone(res)
        self.client._signed_post.assert_not_called()

    # 4. Consumed single-use auth token cannot be replayed
    def test_04_reused_consumed_single_use_auth_token_rejected(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        trade = self._base_trade()
        token = order_executor_module._issue_market_sell_auth(
            self.executor,
            trade=trade,
            symbol="VIRTUAL_IDR",
            quantity=Decimal("3.09"),
            remaining_attributable_qty=Decimal("3.0962118"),
        )
        self.assertIsNotNone(token)
        self.client._signed_post.return_value = {
            "code": 0,
            "data": {"orderId": "MKT_1", "status": 2, "executedQty": "3.09", "executedPrice": "9500"},
        }

        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = token
        first = self.executor.execute_market_sell("VIRTUAL_IDR", 3.09)
        self.assertIsNotNone(first)
        self.assertEqual(self.client._signed_post.call_count, 1)

        # Replay exact same token
        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = token
        second = self.executor.execute_market_sell("VIRTUAL_IDR", 3.09)
        self.assertIsNone(second)
        self.assertEqual(self.client._signed_post.call_count, 1)

    # 5. Auth token mismatched to trade_id / entry_order_id / symbol / quantity rejected
    def test_05_auth_token_mismatches_rejected(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        trade = self._base_trade(id=101, entry_order_id="BUY_101", symbol="VIRTUAL_IDR")
        for sym_arg, qty_arg, trade_arg in (
            ("ETH_IDR", 3.09, None),  # wrong symbol
            ("VIRTUAL_IDR", 2.50, None),  # wrong quantity
            ("VIRTUAL_IDR", 3.09, self._base_trade(id=101, entry_order_id="BUY_OTHER")),  # wrong entry_order_id
            ("VIRTUAL_IDR", 3.09, self._base_trade(id=999, entry_order_id="BUY_101")),  # wrong trade_id
        ):
            tok = order_executor_module._issue_market_sell_auth(
                self.executor,
                trade=trade,
                symbol="VIRTUAL_IDR",
                quantity=Decimal("3.09"),
                remaining_attributable_qty=Decimal("3.0962118"),
            )
            order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = tok
            res = self.executor.execute_market_sell(sym_arg, qty_arg, trade=trade_arg)
            self.assertIsNone(res)
        self.client._signed_post.assert_not_called()

    # 6. Trade #35 cannot trigger MARKET SELL even when an active auth context exists
    def test_06_trade_35_blocked_even_with_active_auth_context(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        trade_other = self._base_trade(id=555, entry_order_id="OTHER_555")
        tok = order_executor_module._issue_market_sell_auth(
            self.executor,
            trade=trade_other,
            symbol="VIRTUAL_IDR",
            quantity=Decimal("3.09"),
            remaining_attributable_qty=Decimal("3.0962118"),
        )
        trade_35 = self._base_trade(id=35, entry_order_id="926294631")
        # Attempting to mint auth directly for Trade #35 also returns None
        self.assertIsNone(
            order_executor_module._issue_market_sell_auth(
                self.executor,
                trade=trade_35,
                symbol="VIRTUAL_IDR",
                quantity=Decimal("3.09"),
                remaining_attributable_qty=Decimal("3.0962118"),
            )
        )
        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = tok
        self.assertIsNone(self.executor.execute_market_sell("VIRTUAL_IDR", 3.09, trade=trade_35))
        self.client._signed_post.assert_not_called()

    # 7. Direct execute_market_sell(symbol, qty) with trade=None and no auth fails closed
    def test_07_direct_execute_market_sell_without_trade_fails_closed(self):
        self.assertIsNone(self.executor.execute_market_sell("VIRTUAL_IDR", 3.09))
        self.client._signed_post.assert_not_called()

    # 8. Monitor-triggered recover_stuck_sl preserves active SL/TP when SELL evidence unavailable
    @patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_recovery", return_value=True)
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_08_monitor_recover_stuck_sl_preserves_protection_when_sell_evidence_unverified(
        self, mock_tg, mock_upd, mock_claim
    ):
        trade = self._base_trade(
            oco_state="EXECUTING",
            b_order_list_id="LIST_800",
            tp_order_id="TP_800",
            sl_order_id="SL_800",
            sl_triggered_at=1700000000.0,
        )
        # Healthy open TP & triggered-but-unfilled SL legs (simulating SL stuck at limit price)
        tp_detail = {"orderId": "TP_800", "status": 0, "type": 1, "stopPrice": "0"}
        sl_detail = {
            "orderId": "SL_800",
            "status": 0,
            "type": 4,
            "stopPrice": "9315",
            "executedQty": "0",
            "origQty": "3.09",
        }
        self.client.get_order_detail.side_effect = lambda _s, o: tp_detail if str(o) == "TP_800" else sl_detail
        self.client.get_open_orders.return_value = [
            {"orderId": "TP_800", "symbol": "VIRTUAL_IDR", "side": 1, "status": 0},
            {"orderId": "SL_800", "symbol": "VIRTUAL_IDR", "side": 1, "status": 0},
        ]
        # Make SELL history unavailable
        self.client.get_order_history.side_effect = TokocryptoError("history API down")

        with patch.object(self.executor, "cancel_order", wraps=self.executor.cancel_order) as spy_cancel:
            self.monitor._check_one(trade, verbose=False)
            spy_cancel.assert_not_called()

        self.client._signed_post.assert_not_called()

    # 9. Direct executor.recover_stuck_sl(trade) preserves active SL/TP when SELL evidence ambiguous
    def test_09_direct_recover_stuck_sl_preserves_protection_on_ambiguous_sell_evidence(self):
        trade = self._base_trade(
            oco_state="EXECUTING",
            b_order_list_id="LIST_900",
            tp_order_id="TP_900",
            sl_order_id="SL_900",
        )
        self.client.get_order_detail.return_value = {
            "orderId": "SL_900",
            "status": 0,
            "type": 4,
            "stopPrice": "9315",
            "executedQty": "0",
            "origQty": "3.09",
        }
        # Orphan open SELL not in bot legs
        self.client.get_open_orders.return_value = [
            {"orderId": "SL_900", "symbol": "VIRTUAL_IDR", "side": 1, "status": 0},
            {"orderId": "TP_900", "symbol": "VIRTUAL_IDR", "side": 1, "status": 0},
            {"orderId": "UNKNOWN_SELL", "symbol": "VIRTUAL_IDR", "side": 1, "status": 0},
        ]
        with patch.object(self.executor, "cancel_order", wraps=self.executor.cancel_order) as spy_cancel:
            res = self.executor.recover_stuck_sl(trade)
            self.assertIsNone(res)
            spy_cancel.assert_not_called()
        self.client._signed_post.assert_not_called()

    # 10. Order executedQty > 0 with fill_sum == 0 AND executedQty == 0 with nonzero fills fail closed
    def test_10_order_fill_zero_nonzero_cross_mismatch_fails_closed(self):
        from core.clients.tokocrypto_order_executor import reconcile_position_sell_inventory

        trade = self._base_trade()
        # Case A: order executedQty=3.09 with 0 matching fills
        self.client.get_order_history.return_value = [
            {
                "orderId": "MAN_A",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "3.09",
                "executedPrice": "9600",
                "createTime": self.SELL_MS,
            }
        ]
        self.client.get_order_trades.return_value = []
        r_a = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertFalse(r_a["verified"])
        self.assertIn("SELL_FILL_HISTORY_MISMATCH", r_a["reason"])

        # Case B: order executedQty=0 with nonzero matching fills
        self.client.get_order_history.return_value = [
            {
                "orderId": "MAN_B",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 3,
                "executedQty": "0",
                "executedPrice": "0",
                "createTime": self.SELL_MS,
            }
        ]
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "FILL_B1",
                "orderId": "MAN_B",
                "symbol": "VIRTUAL_IDR",
                "qty": "3.09",
                "price": "9600",
                "isBuyer": False,
                "time": self.SELL_MS,
            }
        ]
        r_b = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertFalse(r_b["verified"])
        self.assertIn("SELL_FILL_HISTORY_MISMATCH", r_b["reason"])
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

    # 11. Mixed bot exit + manual SELL reaching zero remaining fails closed (NOT MANUAL_CLOSED)
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_11_mixed_bot_and_manual_sell_not_classified_as_manual_closed(
        self, mock_tg, mock_upd
    ):
        from core.clients.tokocrypto_order_executor import reconcile_position_sell_inventory

        trade = self._base_trade(sl_order_id="BOT_SL_11", tp_order_id="BOT_TP_11")
        self.client.get_order_history.return_value = [
            {
                "orderId": "BOT_SL_11",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 3,
                "executedQty": "1.09",
                "executedPrice": "9400",
                "createTime": self.SELL_MS,
            },
            {
                "orderId": "MAN_11",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "2.00",
                "executedPrice": "9600",
                "createTime": self.SELL_MS + 10_000,
            },
        ]
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "F_BOT_11",
                "orderId": "BOT_SL_11",
                "symbol": "VIRTUAL_IDR",
                "qty": "1.09",
                "price": "9400",
                "isBuyer": False,
                "time": self.SELL_MS,
            },
            {
                "tradeId": "F_MAN_11",
                "orderId": "MAN_11",
                "symbol": "VIRTUAL_IDR",
                "qty": "2.00",
                "price": "9600",
                "isBuyer": False,
                "time": self.SELL_MS + 10_000,
            },
        ]
        recon = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertFalse(recon["verified"])
        self.assertEqual(recon["status"], "MIXED_EXIT_RECONCILIATION_REQUIRED")

        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()
        self.assertEqual(mock_upd.call_args[0][1]["oco_state"], "RECONCILIATION_REQUIRED")
        self.assertNotEqual(mock_upd.call_args[0][1].get("exit_status"), "MANUAL_CLOSED")

    # 12. Over-SELL (post_entry_sell_qty > verified_net_buy_qty) fails closed (NEVER MANUAL_CLOSED)
    @patch(
        "core.executors.tokocrypto_position_monitor.transition_tokocrypto_to_reconciliation_required",
        return_value={"status": "UPDATED", "oco_state": "RECONCILIATION_REQUIRED"},
    )
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_12_over_sell_negative_remaining_fails_closed_never_manual_closed(
        self, mock_tg, mock_upd, mock_escalate
    ):
        from core.clients.tokocrypto_order_executor import reconcile_position_sell_inventory

        trade = self._base_trade()
        self.client.get_order_history.return_value = [
            {
                "orderId": "MAN_OVER_12",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "10.00",
                "executedPrice": "9600",
                "createTime": self.SELL_MS,
            }
        ]
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "F_OVER_12",
                "orderId": "MAN_OVER_12",
                "symbol": "VIRTUAL_IDR",
                "qty": "10.00",
                "price": "9600",
                "isBuyer": False,
                "time": self.SELL_MS,
            }
        ]
        recon = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertFalse(recon["verified"])
        self.assertEqual(recon["reason"], "OVER_SELL_OWNERSHIP_AMBIGUITY")

        self.monitor._check_one(trade, verbose=False)
        self.client._signed_post.assert_not_called()
        mock_escalate.assert_called_once()
        mock_upd.assert_not_called()

    # 13. Order using updateTime after entry without valid createTime + truncated history (>= 1000) fail closed
    def test_13_updatetime_not_substituted_for_createtime_and_truncation_fails_closed(self):
        from core.clients.tokocrypto_order_executor import reconcile_position_sell_inventory

        trade = self._base_trade()
        # Case A: pre-entry SELL order whose updateTime was bumped after entry
        self.client.get_order_history.return_value = [
            {
                "orderId": "PRE_ENTRY_ORDER",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "1.00",
                "executedPrice": "9400",
                "createTime": self.ENTRY_MS - 60_000,
                "updateTime": self.SELL_MS,
            }
        ]
        # Matching fill also before entry (so not attributed as post-entry sell)
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "PRE_ENTRY_FILL",
                "orderId": "PRE_ENTRY_ORDER",
                "symbol": "VIRTUAL_IDR",
                "qty": "1.00",
                "price": "9400",
                "isBuyer": False,
                "time": self.ENTRY_MS - 60_000,
            }
        ]
        r_pre = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertTrue(r_pre["verified"])
        self.assertEqual(r_pre["remaining_attributable_qty"], Decimal("3.0962118"))

        # Case B: order missing createTime & time (only updateTime present) -> fail closed
        self.client.get_order_history.return_value = [
            {
                "orderId": "ONLY_UPDATETIME",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "1.00",
                "executedPrice": "9600",
                "updateTime": self.SELL_MS,
            }
        ]
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "FILL_ONLY_UT",
                "orderId": "ONLY_UPDATETIME",
                "symbol": "VIRTUAL_IDR",
                "qty": "1.00",
                "price": "9600",
                "isBuyer": False,
                "time": self.SELL_MS,
            }
        ]
        r_ut = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertFalse(r_ut["verified"])
        self.assertEqual(r_ut["reason"], "ORDER_MISSING_TIMESTAMP")

        # Case C: trade history hit 1000-row limit -> fail closed without inventing pagination
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = [
            {
                "tradeId": f"T_{i}",
                "orderId": "PRE",
                "symbol": "VIRTUAL_IDR",
                "qty": "0.01",
                "price": "9000",
                "isBuyer": True,
                "time": self.ENTRY_MS - 10_000,
            }
            for i in range(1000)
        ]
        r_trunc = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertFalse(r_trunc["verified"])
        self.assertEqual(r_trunc["reason"], "TRADE_HISTORY_TRUNCATED")
        self.assertIsNone(self.executor.place_oco(trade))
        self.client._signed_post.assert_not_called()

    # 14. Cross-pair ambiguity on sibling pair OR unavailable symbol discovery fails closed everywhere
    def test_14_cross_pair_sibling_activity_and_unavailable_discovery_fail_closed(self):
        from core.clients.tokocrypto_order_executor import reconcile_position_sell_inventory

        trade = self._base_trade(sl_order_id="SL_14", tp_order_id="TP_14")
        # Sibling VIRTUAL_USDT has post-entry open order / trade
        self.client.get_symbols.return_value = [
            _virtual_symbol(),
            ExchangeSymbol(
                symbol="VIRTUAL_USDT",
                base_asset="VIRTUAL",
                quote_asset="USDT",
                status="TRADING",
                tick_size=0.001,
                step_size=0.01,
                min_qty=0.01,
                min_notional=5.0,
                spot_enabled=True,
                oco_enabled=True,
            ),
        ]
        self.client.get_open_orders.side_effect = lambda sym: (
            [{"orderId": "SIB_OPEN_1", "symbol": "VIRTUAL_USDT", "side": 1, "status": 0}]
            if sym == "VIRTUAL_USDT"
            else []
        )
        r_sib = reconcile_position_sell_inventory(
            self.client, trade, "VIRTUAL_IDR", Decimal("3.0962118"), step_size=Decimal("0.01")
        )
        self.assertFalse(r_sib["verified"])
        self.assertEqual(r_sib["reason"], "CROSS_PAIR_OPEN_ORDER_PRESENT:VIRTUAL_USDT")
        self.assertIsNone(self.executor.place_oco(trade))

        # Discovery unavailable ([] or exception) -> fail closed & recover_stuck_sl preserves protection
        self.client.get_open_orders.side_effect = None
        self.client.get_open_orders.return_value = []
        self.client.get_symbols.return_value = []
        self.client.get_order_detail.return_value = {
            "orderId": "SL_14",
            "status": 0,
            "type": 4,
            "stopPrice": "9315",
            "executedQty": "0",
            "origQty": "3.09",
        }
        with patch.object(self.executor, "cancel_order", wraps=self.executor.cancel_order) as spy_cancel:
            self.assertIsNone(self.executor.place_oco(trade))
            self.assertIsNone(self.executor.recover_stuck_sl(trade))
            spy_cancel.assert_not_called()
        self.client._signed_post.assert_not_called()


class TestP0Stage1IncidentPrevention(unittest.TestCase):
    """Stage 1 targeted safety patch regression suite (P0-A, P0-B, P0-C)."""

    ENTRY_MS = 1791447974407

    def setUp(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        with order_executor_module._MARKET_SELL_AUTH_LOCK:
            order_executor_module._PENDING_MARKET_SELL_AUTHS.clear()
        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = None
        order_executor_module._ACTIVE_RECOVERY_SUBMISSIONS.clear()

        self.client = MagicMock(spec=TokocryptoClient)
        self.client.normalize_symbol = TokocryptoClient.normalize_symbol
        self.client.round_tick = TokocryptoClient.round_tick
        self.client.round_step = TokocryptoClient.round_step
        self.client.get_symbol.return_value = _virtual_symbol()
        self.client.get_symbols.return_value = [_virtual_symbol()]
        self.client.get_ticker.return_value = 9600.0
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=3.09, locked=0.0
        )
        self.client.get_open_orders.return_value = []
        self.client.get_order_history.return_value = []
        self.client.get_order_trades.return_value = []
        self.executor = TokocryptoOrderExecutor(
            self.client, supervised=False, trading_phase="PHASE_3", dry_run=False
        )
        self.monitor = TokocryptoPositionMonitor(self.client, self.executor)

    def tearDown(self):
        from core.clients import tokocrypto_order_executor as order_executor_module

        with order_executor_module._MARKET_SELL_AUTH_LOCK:
            order_executor_module._PENDING_MARKET_SELL_AUTHS.clear()
        order_executor_module._VERIFIED_MARKET_SELL_CONTEXT.auth = None
        order_executor_module._ACTIVE_RECOVERY_SUBMISSIONS.clear()

    def _base_trade(self, **overrides):
        t = {
            "id": 9910,
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "P0_S1_BUY_100",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": self.ENTRY_MS,
            "entry_notional_idr": 29453.1,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "oco_state": "EXECUTING",
            "b_order_list_id": "LIST_S1",
            "tp_order_id": "TP_S1",
            "sl_order_id": "SL_S1",
            "tp_price": 10164.0,
            "sl_price": 9315.0,
        }
        t.update(overrides)
        return t

    # 1. SELL history with empty createTime and empty time fails closed
    def test_01_sell_history_empty_timestamps_fails_closed(self):
        from core.clients.tokocrypto_client import TokocryptoNetworkError

        trade = self._base_trade()
        self.client._signed_post.side_effect = TokocryptoNetworkError("POST timeout")
        self.client.get_order_history.side_effect = [
            [],
            [
                {
                    "orderId": "SELL_EMPTY_TS",
                    "symbol": "VIRTUAL_IDR",
                    "side": 1,
                    "type": 2,
                    "status": 2,
                    "executedQty": "3.09",
                    "executedPrice": "9300",
                    "createTime": "",
                    "time": None,
                }
            ],
        ]
        res = self.executor.execute_market_sell("VIRTUAL_IDR", 3.09, trade=trade)
        self.assertIsNone(res)

        self.client.get_order_history.side_effect = None
        self.client.get_order_history.return_value = [
            {
                "orderId": "SELL_EMPTY_TS",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "type": 2,
                "status": 2,
                "executedQty": "3.09",
                "executedPrice": "9300",
                "createTime": "",
                "time": "",
            }
        ]
        self.client.get_order_detail.return_value = {
            "orderId": "SELL_EMPTY_TS",
            "symbol": "VIRTUAL_IDR",
            "side": 1,
            "type": 2,
            "status": 2,
            "executedQty": "3.09",
            "executedPrice": "9300",
        }
        rec = self.executor.reconcile_emergency_sell_from_history(
            "VIRTUAL_IDR", remaining_qty=3.09, window_start_ms=self.ENTRY_MS
        )
        self.assertIsNone(rec)

    # 2. SELL history with zero createTime / time fails closed
    def test_02_sell_history_zero_timestamps_fails_closed(self):
        from core.clients.tokocrypto_client import TokocryptoNetworkError

        trade = self._base_trade()
        self.client._signed_post.side_effect = TokocryptoNetworkError("POST timeout")
        self.client.get_order_history.side_effect = [
            [],
            [
                {
                    "orderId": "SELL_ZERO_TS",
                    "symbol": "VIRTUAL_IDR",
                    "side": 1,
                    "type": 2,
                    "status": 2,
                    "executedQty": "3.09",
                    "executedPrice": "9300",
                    "createTime": 0,
                    "time": "0",
                }
            ],
        ]
        res = self.executor.execute_market_sell("VIRTUAL_IDR", 3.09, trade=trade)
        self.assertIsNone(res)

        self.client.get_order_history.side_effect = None
        self.client.get_order_history.return_value = [
            {
                "orderId": "SELL_ZERO_TS",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "type": 2,
                "status": 2,
                "executedQty": "3.09",
                "executedPrice": "9300",
                "createTime": "0",
                "time": 0,
            }
        ]
        rec = self.executor.reconcile_emergency_sell_from_history(
            "VIRTUAL_IDR", remaining_qty=3.09, window_start_ms=self.ENTRY_MS
        )
        self.assertIsNone(rec)

    # 3. SELL history with invalid timestamps fails closed without crashing
    def test_03_sell_history_invalid_timestamps_fails_closed(self):
        from core.clients.tokocrypto_client import TokocryptoNetworkError

        trade = self._base_trade()
        self.client._signed_post.side_effect = TokocryptoNetworkError("POST timeout")
        self.client.get_order_history.side_effect = [
            [],
            [
                {
                    "orderId": "SELL_BAD_TS_1",
                    "symbol": "VIRTUAL_IDR",
                    "side": 1,
                    "type": 2,
                    "status": 2,
                    "executedQty": "3.09",
                    "executedPrice": "9300",
                    "createTime": "NOT_A_TIMESTAMP",
                    "time": "nan",
                }
            ],
        ]
        res = self.executor.execute_market_sell("VIRTUAL_IDR", 3.09, trade=trade)
        self.assertIsNone(res)

        self.client.get_order_history.side_effect = None
        self.client.get_order_history.return_value = [
            {
                "orderId": "SELL_BAD_TS_2",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "type": 2,
                "status": 2,
                "executedQty": "3.09",
                "executedPrice": "9300",
                "createTime": "-9999",
                "time": "invalid",
            }
        ]
        rec = self.executor.reconcile_emergency_sell_from_history(
            "VIRTUAL_IDR", remaining_qty=3.09, window_start_ms=self.ENTRY_MS
        )
        self.assertIsNone(rec)

    # 4. Old SELL order without timestamp must never be treated as new SELL; status stays safe
    @patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_state", return_value=True)
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_04_old_order_without_timestamp_never_treated_as_new_sell(
        self, mock_tg, mock_transition
    ):
        import time as _t
        from core.clients.tokocrypto_client import TokocryptoNetworkError

        now_ms = int(_t.time() * 1000)
        trade = self._base_trade(
            oco_state="SL_RECOVERY_IN_PROGRESS",
            raw_entry_order={"recovery_claimed_at": "2026-11-16T00:59:00+00:00"},
        )
        # Old order lacking both createTime and time
        old_untimestamped_sell = {
            "orderId": "ANCIENT_SELL_NO_TS",
            "symbol": "VIRTUAL_IDR",
            "side": 1,
            "type": 2,
            "status": 2,
            "executedQty": "3.09",
            "executedPrice": "5000",
        }
        self.client.get_order_history.return_value = [old_untimestamped_sell]
        self.client.get_order_detail.return_value = dict(old_untimestamped_sell)

        # Phase 0 crash recovery must NOT resolve exit using untimestamped old order;
        # it transitions to RECONCILIATION_REQUIRED instead of SL_HIT/MANUAL_CLOSED.
        with patch.object(self.monitor, "_resolve_exit") as spy_resolve_exit:
            self.monitor._check_one(trade, verbose=False)
            spy_resolve_exit.assert_not_called()
            mock_transition.assert_called_once()
            self.assertEqual(mock_transition.call_args.kwargs["to_state"], "RECONCILIATION_REQUIRED")

        # Direct execute_market_sell POST timeout with untimestamped old SELL + recent candidate
        # must also fail closed (ambiguous) and never accept the untimestamped order.
        self.client._signed_post.side_effect = TokocryptoNetworkError("Timeout")
        self.client.get_order_history.side_effect = [
            [],
            [
                old_untimestamped_sell,
                {
                    "orderId": "RECENT_MKT_SELL",
                    "symbol": "VIRTUAL_IDR",
                    "side": 1,
                    "type": 2,
                    "status": 2,
                    "executedQty": "3.09",
                    "executedPrice": "9300",
                    "createTime": now_ms,
                },
            ],
        ]
        res = self.executor.execute_market_sell(
            "VIRTUAL_IDR", 3.09, trade=self._base_trade()
        )
        self.assertIsNone(res)

    # 5. SL FILLED but ownership/SELL inventory proof incomplete -> sibling TP must NOT be canceled
    def test_05_sl_filled_without_complete_ownership_never_cancels_sibling_tp(self):
        trade = self._base_trade()
        # Exchange says SL leg is FILLED (status=2)
        self.client.get_order_detail.return_value = {
            "orderId": "SL_S1",
            "symbol": "VIRTUAL_IDR",
            "side": 1,
            "status": 2,
            "type": 4,
            "stopPrice": "9315",
            "origQty": "3.09",
            "executedQty": "3.09",
            "executedPrice": "9310",
        }
        # Ownership/SELL history incomplete (API failure or truncated/unverified)
        self.client.get_order_history.side_effect = TokocryptoError("history unavailable")

        with patch.object(
            self.executor, "cancel_order", wraps=self.executor.cancel_order
        ) as spy_cancel:
            res = self.executor.recover_stuck_sl(trade)
            self.assertIsNone(res)
            spy_cancel.assert_not_called()

        # Also test SL FILLED while contradictory manual SELL exists -> TP still NOT canceled
        self.client.get_order_history.side_effect = None
        self.client.get_order_history.return_value = [
            {
                "orderId": "MANUAL_SELL_CONFLICT",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "3.09",
                "executedPrice": "9600",
                "createTime": self.ENTRY_MS + 60_000,
            }
        ]
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "T_CONFLICT_1",
                "orderId": "MANUAL_SELL_CONFLICT",
                "symbol": "VIRTUAL_IDR",
                "qty": "3.09",
                "price": "9600",
                "isBuyer": False,
                "time": self.ENTRY_MS + 60_000,
            }
        ]
        with patch.object(
            self.executor, "cancel_order", wraps=self.executor.cancel_order
        ) as spy_cancel:
            res2 = self.executor.recover_stuck_sl(trade)
            self.assertIsNone(res2)
            spy_cancel.assert_not_called()
        self.client._signed_post.assert_not_called()

    # 6. Ambiguous history during recovery -> zero MARKET SELL submitted, active legs preserved
    def test_06_ambiguous_history_blocks_market_sell(self):
        trade = self._base_trade()
        self.client.get_order_detail.return_value = {
            "orderId": "SL_S1",
            "symbol": "VIRTUAL_IDR",
            "side": 1,
            "status": 0,
            "type": 4,
            "stopPrice": "9315",
            "origQty": "3.09",
            "executedQty": "0",
        }
        # Ambiguous history: concurrent BUY after entry
        self.client.get_order_history.return_value = [
            {
                "orderId": "CONCURRENT_BUY_S1",
                "symbol": "VIRTUAL_IDR",
                "side": 0,
                "status": 2,
                "executedQty": "2.00",
                "executedPrice": "9550",
                "createTime": self.ENTRY_MS + 30_000,
            }
        ]
        with patch.object(
            self.executor, "cancel_order", wraps=self.executor.cancel_order
        ) as spy_cancel:
            with patch.object(
                self.executor, "execute_market_sell", wraps=self.executor.execute_market_sell
            ) as spy_mkt:
                res = self.executor.recover_stuck_sl(trade)
                self.assertIsNone(res)
                spy_cancel.assert_not_called()
                spy_mkt.assert_not_called()
        self.client._signed_post.assert_not_called()

    # 7. Trade #35 remains excluded across all automated paths despite wallet/history changes
    @patch("core.executors.tokocrypto_position_monitor.fetch_all_tokocrypto_strict")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_07_trade_35_excluded_even_when_balance_and_history_change(
        self, mock_tg, mock_upd, mock_fetch
    ):
        trade_35 = {
            "id": 35,
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "926294631",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": self.ENTRY_MS,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "oco_state": "TP_EXPIRED_PENDING",
            "tp_order_id": "TP_35",
            "sl_order_id": "SL_35",
            "tp_price": 10164.0,
            "sl_price": 9315.0,
        }
        # Wallet has large unrelated balance and history changed
        self.client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=25.0, locked=0.0
        )
        self.client.get_order_history.return_value = [
            {
                "orderId": "OTHER_MANUAL_SELL",
                "symbol": "VIRTUAL_IDR",
                "side": 1,
                "status": 2,
                "executedQty": "3.09",
                "executedPrice": "9600",
                "createTime": self.ENTRY_MS + 120_000,
            }
        ]
        self.client.get_order_trades.return_value = [
            {
                "tradeId": "OTHER_FILL_35",
                "orderId": "OTHER_MANUAL_SELL",
                "symbol": "VIRTUAL_IDR",
                "qty": "3.09",
                "price": "9600",
                "isBuyer": False,
                "time": self.ENTRY_MS + 120_000,
            }
        ]
        mock_fetch.return_value = [trade_35]

        self.monitor.check_positions(verbose=False)
        self.assertIsNone(self.executor.place_oco(trade_35))
        self.assertIsNone(self.executor.recover_stuck_sl(trade_35))
        self.assertIsNone(self.executor.execute_market_sell("VIRTUAL_IDR", 3.09, trade=trade_35))
        self.assertFalse(self.executor.cancel_order("VIRTUAL_IDR", "926294631", trade=trade_35))

        mock_upd.assert_not_called()
        self.client._signed_post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
