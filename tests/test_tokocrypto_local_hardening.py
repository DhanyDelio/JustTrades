#!/usr/bin/env python3
"""
tests/test_tokocrypto_local_hardening.py
========================================
Bounded Post-Stage-2.3 Local Hardening regression tests covering:
  - Task A: Fenced conditional transition to RECONCILIATION_REQUIRED for all 3
    previously unconditional monitor escalation sites (tokenless escalation,
    fee reconciliation failure, _mark_reconciliation_required).
  - Task B: Paired TEST/PRODUCTION Supabase credential resolution (rejects mixed
    credentials, blocks silent production fallback in test mode, preserves write guard).
  - Task C: Explicit PostgREST HTTP timeout via ClientOptions(postgrest_client_timeout=...)
    and preservation of UNKNOWN classification on httpx.ReadTimeout.
"""

from __future__ import annotations

import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx

import core.clients.tokocrypto_order_executor as exec_mod
import services.supabase_client as sbc
from core.clients.tokocrypto_client import ExchangeBalance, ExchangeSymbol, TokocryptoClient
from core.clients.tokocrypto_order_executor import TokocryptoOrderExecutor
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
        min_notional=10000.0,
        spot_enabled=True,
        oco_enabled=True,
    )


class _InMemoryConditionalTable:
    """Minimal PostgREST-compatible table mock supporting .update().eq().is_().or_().execute()."""

    def __init__(self, rows: dict[str, dict]):
        self.rows = rows

    def update(self, payload: dict):
        return _ConditionalUpdateQuery(self.rows, dict(payload))


class _ConditionalUpdateQuery:
    def __init__(self, rows: dict[str, dict], payload: dict):
        self._rows = rows
        self._payload = payload
        self._eq_filters: list[tuple[str, object]] = []
        self._is_filters: list[tuple[str, str]] = []
        self._or_exprs: list[str] = []

    def eq(self, col: str, val: object):
        self._eq_filters.append((col, val))
        return self

    def is_(self, col: str, val: str):
        self._is_filters.append((col, val))
        return self

    def or_(self, expr: str):
        self._or_exprs.append(expr)
        return self

    def execute(self):
        matched = []
        for row in self._rows.values():
            ok = True
            for col, val in self._eq_filters:
                if row.get(col) != val:
                    ok = False
                    break
            if not ok:
                continue
            for col, val in self._is_filters:
                if val.lower() == "null":
                    if row.get(col) is not None:
                        ok = False
                        break
            if not ok:
                continue
            for expr in self._or_exprs:
                if expr == "oco_state.is.null,oco_state.eq.":
                    if row.get("oco_state") not in (None, ""):
                        ok = False
                        break
            if ok:
                row.update(self._payload)
                matched.append(dict(row))
        return SimpleNamespace(data=matched, count=len(matched))


class TestTaskAFencedReconciliationEscalation(unittest.TestCase):
    ENTRY_MS = 1791447974407

    def setUp(self):
        exec_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        exec_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        exec_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()

    def tearDown(self):
        exec_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        exec_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        exec_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()

    def _make_client(self) -> MagicMock:
        client = MagicMock(spec=TokocryptoClient)
        client.normalize_symbol = TokocryptoClient.normalize_symbol
        client.round_tick = TokocryptoClient.round_tick
        client.round_step = TokocryptoClient.round_step
        client.get_symbol.return_value = _virtual_symbol()
        client.get_symbols.return_value = [_virtual_symbol()]
        client.get_ticker.return_value = 9600.0
        client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=3.09, locked=0.0)
        client.get_open_orders.return_value = []
        client.get_order_history.return_value = []
        client.get_order_trades.return_value = []
        return client

    def _base_trade(self, **overrides) -> dict:
        t = {
            "id": 910,
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "HARDEN_E1",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "oco_state": "OCO_NOT_ATTEMPTED",
            "oco_placement_attempts": 0,
            "oco_claim_token": None,
            "oco_claimed_at": None,
            "oco_claim_owner": None,
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": self.ENTRY_MS,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "b_order_list_id": "",
            "tp_order_id": "",
            "sl_order_id": "",
        }
        t.update(overrides)
        return t

    def test_01_wrapper_blocks_stale_snapshot_vs_concurrent_oco_claim_and_preserves_metadata(self):
        """
        Stale pre-claim snapshot (OCO_NOT_ATTEMPTED) cannot overwrite a concurrent
        OCO_SUBMISSION_PENDING claim owner; claim token/owner/claimed_at are preserved.
        """
        rows = {
            "HARDEN_E1": {
                "entry_order_id": "HARDEN_E1",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "oco_claim_token": "tok_active_owner_1234",
                "oco_claimed_at": "2026-11-20T07:00:00+00:00",
                "oco_claim_owner": "vm-worker-2:1234:5678",
            }
        }
        mock_client = MagicMock()
        mock_client.table.return_value = _InMemoryConditionalTable(rows)

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=mock_client):
            res = sbc.transition_tokocrypto_to_reconciliation_required(
                "HARDEN_E1",
                expected_oco_state="OCO_NOT_ATTEMPTED",
                extra_fields={
                    "raw_entry_order": {"reason": "stale"},
                    # Attempted claim metadata overwrite must be ignored even if matched
                    "oco_claim_token": None,
                    "oco_claim_owner": None,
                    "oco_claimed_at": None,
                },
            )

        self.assertEqual(res["status"], "STALE_STATE")
        row = rows["HARDEN_E1"]
        self.assertEqual(row["oco_state"], "OCO_SUBMISSION_PENDING")
        self.assertEqual(row["oco_claim_token"], "tok_active_owner_1234")
        self.assertEqual(row["oco_claim_owner"], "vm-worker-2:1234:5678")
        self.assertEqual(row["oco_claimed_at"], "2026-11-20T07:00:00+00:00")
        self.assertNotIn("raw_entry_order", row)

    def test_02_wrapper_rejects_unowned_pending_unless_explicitly_tokenless(self):
        """
        Existing OCO_SUBMISSION_PENDING row with an active token is NEVER overwritten
        even when allow_tokenless_pending=True; without allow_tokenless_pending,
        pending state is rejected before hitting DB.
        """
        rows = {
            "HARDEN_E2": {
                "entry_order_id": "HARDEN_E2",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "oco_claim_token": "tok_owned_9999",
                "oco_claim_owner": "worker-A",
                "oco_claimed_at": "2026-11-20T07:00:00+00:00",
            }
        }
        mock_client = MagicMock()
        mock_client.table.return_value = _InMemoryConditionalTable(rows)

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=mock_client):
            r_no_flag = sbc.transition_tokocrypto_to_reconciliation_required(
                "HARDEN_E2",
                expected_oco_state="OCO_SUBMISSION_PENDING",
                allow_tokenless_pending=False,
            )
            self.assertEqual(r_no_flag["status"], "STALE_STATE")
            mock_client.table.assert_not_called()

            r_tokenless_flag = sbc.transition_tokocrypto_to_reconciliation_required(
                "HARDEN_E2",
                expected_oco_state="OCO_SUBMISSION_PENDING",
                allow_tokenless_pending=True,
            )
            self.assertEqual(r_tokenless_flag["status"], "STALE_STATE")

        # Claim metadata untouched
        self.assertEqual(rows["HARDEN_E2"]["oco_state"], "OCO_SUBMISSION_PENDING")
        self.assertEqual(rows["HARDEN_E2"]["oco_claim_token"], "tok_owned_9999")
        self.assertEqual(rows["HARDEN_E2"]["oco_claim_owner"], "worker-A")

    def test_03_wrapper_timeout_returns_unknown_and_conflict_not_success(self):
        """Transient timeout -> UNKNOWN (no blind retry); non-transient error -> ERROR; 0 rows -> STALE_STATE."""
        mock_client = MagicMock()
        q = mock_client.table.return_value.update.return_value.eq.return_value.is_.return_value.eq.return_value
        q.execute.side_effect = httpx.ReadTimeout("simulated postgrest read timeout")

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=mock_client):
            r_to = sbc.transition_tokocrypto_to_reconciliation_required(
                "HARDEN_E3", expected_oco_state="OCO_NOT_ATTEMPTED"
            )
            self.assertEqual(r_to["status"], "UNKNOWN")
            self.assertEqual(q.execute.call_count, 1)  # No blind retry

            q.execute.side_effect = RuntimeError("permission denied")
            r_err = sbc.transition_tokocrypto_to_reconciliation_required(
                "HARDEN_E3", expected_oco_state="OCO_NOT_ATTEMPTED"
            )
            self.assertEqual(r_err["status"], "ERROR")

            q.execute.side_effect = None
            q.execute.return_value = SimpleNamespace(data=None, count=None)
            r_unverified = sbc.transition_tokocrypto_to_reconciliation_required(
                "HARDEN_E3", expected_oco_state="OCO_NOT_ATTEMPTED"
            )
            self.assertEqual(r_unverified["status"], "UNKNOWN")

    def test_04_wrapper_excludes_trade_35_and_enforces_write_guard(self):
        """Trade #35 is rejected; _assert_safe_write_environment blocks in test env."""
        with self.assertRaises(RuntimeError):
            sbc.transition_tokocrypto_to_reconciliation_required(
                "HARDEN_GUARD", expected_oco_state="OCO_NOT_ATTEMPTED"
            )

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client") as mock_gc:
            res_35 = sbc.transition_tokocrypto_to_reconciliation_required(
                "926294631", expected_oco_state="OCO_NOT_ATTEMPTED"
            )
            self.assertEqual(res_35["status"], "ERROR")
            self.assertEqual(res_35["reason"], "EXCLUDED_TRADE")
            mock_gc.assert_not_called()

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_05_all_three_monitor_paths_preserve_concurrent_claim_and_fail_closed_on_unknown(
        self, mock_tg
    ):
        """
        Verify all 3 previously unconditional monitor escalation paths:
          1. Tokenless escalation (attempts exhausted / legacy pending)
          2. Fee reconciliation failure
          3. _mark_reconciliation_required (ambiguous ownership / SELL gate)
        never overwrite a concurrent OCO_SUBMISSION_PENDING claim owner and alert on UNKNOWN.
        """
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        # Shared DB state where Process B already owns OCO_SUBMISSION_PENDING
        live_rows = {
            "SITE_1": {
                "entry_order_id": "SITE_1",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "oco_claim_token": "tok_proc_B_site1",
                "oco_claim_owner": "proc-B",
                "oco_claimed_at": "2026-11-20T07:00:00+00:00",
            },
            "SITE_2": {
                "entry_order_id": "SITE_2",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "oco_claim_token": "tok_proc_B_site2",
                "oco_claim_owner": "proc-B",
                "oco_claimed_at": "2026-11-20T07:00:00+00:00",
            },
            "SITE_3": {
                "entry_order_id": "SITE_3",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "oco_claim_token": "tok_proc_B_site3",
                "oco_claim_owner": "proc-B",
                "oco_claimed_at": "2026-11-20T07:00:00+00:00",
            },
        }
        mock_db = MagicMock()
        mock_db.table.return_value = _InMemoryConditionalTable(live_rows)

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=mock_db), \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id") as spy_uncond:
            # Site 1: stale snapshot with attempts=3 (tokenless escalation)
            t1 = self._base_trade(
                entry_order_id="SITE_1",
                oco_state="OCO_PLACEMENT_FAILED",
                oco_placement_attempts=3,
            )
            monitor._check_one(t1, verbose=False)

            # Site 2: stale snapshot failing fee reconciliation
            t2 = self._base_trade(
                entry_order_id="SITE_2",
                oco_state="OCO_NOT_ATTEMPTED",
                verified_net_qty=None,
                reconciliation_status=None,
                reconciliation_verified=False,
            )
            client.get_order_detail.return_value = {
                "orderId": "SITE_2",
                "symbol": "VIRTUAL_IDR",
                "status": 2,
                "executedQty": "3.1",
            }
            client.get_order_trades.return_value = []
            monitor._check_one(t2, verbose=False)

            # Site 3: stale snapshot entering _mark_reconciliation_required (ambiguous ownership)
            t3 = self._base_trade(
                entry_order_id="SITE_3",
                oco_state="OCO_NOT_ATTEMPTED",
                other_unprotected_same_base_count=1,
            )
            monitor._check_one(t3, verbose=False)

            spy_uncond.assert_not_called()

        # All 3 concurrent claims remain completely untouched, and no false escalation alert sent
        for oid, tok in (
            ("SITE_1", "tok_proc_B_site1"),
            ("SITE_2", "tok_proc_B_site2"),
            ("SITE_3", "tok_proc_B_site3"),
        ):
            self.assertEqual(live_rows[oid]["oco_state"], "OCO_SUBMISSION_PENDING")
            self.assertEqual(live_rows[oid]["oco_claim_token"], tok)
            self.assertEqual(live_rows[oid]["oco_claim_owner"], "proc-B")
        client._signed_post.assert_not_called()
        mock_tg.assert_not_called()

        # Now verify UNKNOWN outcome fails closed and sends an explicit ambiguity alert on all 3 sites
        mock_tg.reset_mock()
        with patch(
            "core.executors.tokocrypto_position_monitor.transition_tokocrypto_to_reconciliation_required",
            return_value={"status": "UNKNOWN", "reason": "ReadTimeout"},
        ):
            monitor._check_one(t1, verbose=False)
            monitor._check_one(t2, verbose=False)
            monitor._check_one(t3, verbose=False)

        self.assertEqual(mock_tg.call_count, 3)
        for call in mock_tg.call_args_list:
            self.assertIn("AMBIGUOUS", call.args[0])
        client._signed_post.assert_not_called()


class TestTaskBAndCTimeoutAndCredentialResolution(unittest.TestCase):
    PROD_URL = "https://prod-project.supabase.co"
    PROD_KEY = "sb_secret_synthetic_prod_key_1234567890"
    TEST_URL = "https://isolated-test.supabase.co"
    TEST_KEY = "test_synthetic_service_key_12345"

    def setUp(self):
        sbc.get_client.cache_clear()

    def tearDown(self):
        sbc.get_client.cache_clear()

    def _assert_no_secrets_leaked(self, text: str) -> None:
        for secret in (self.PROD_URL, self.PROD_KEY, self.TEST_URL, self.TEST_KEY):
            self.assertNotIn(secret, text)

    # 1. Production + production pair + no TEST variables -> production pair selected
    def test_01_production_with_prod_pair_and_no_test_vars_selects_prod_pair(self):
        env = {
            "APP_ENV": "production",
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        mock_raw = MagicMock()
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client", return_value=mock_raw) as mock_create:
            url, key, mode = sbc._resolve_supabase_credentials()
            self.assertEqual((url, key, mode), (self.PROD_URL, self.PROD_KEY, "production"))

            client = sbc.get_client()
            self.assertIsInstance(client, sbc._GuardedClient)
            mock_create.assert_called_once()
            args, kwargs = mock_create.call_args
            self.assertEqual(args, (self.PROD_URL, self.PROD_KEY))
            self.assertIn("options", kwargs)
            self.assertEqual(kwargs["options"].postgrest_client_timeout, sbc.DEFAULT_POSTGREST_TIMEOUT_SEC)

    # 2. Production + both TEST variables -> rejected (prevents live/test split-brain)
    def test_02_production_with_both_test_vars_rejected(self):
        env = {
            "APP_ENV": "production",
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
            "TEST_SUPABASE_URL": self.TEST_URL,
            "TEST_SUPABASE_KEY": self.TEST_KEY,
        }
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("split-brain", msg.lower())
            self.assertIn("TEST_SUPABASE_URL", msg)
            self.assertIn("TEST_SUPABASE_KEY", msg)
            self._assert_no_secrets_leaked(msg)
            mock_create.assert_not_called()

    # 3. Production + TEST URL only -> rejected
    def test_03_production_with_test_url_only_rejected(self):
        env = {
            "APP_ENV": "production",
            "TEST_SUPABASE_URL": self.TEST_URL,
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("TEST_SUPABASE_URL", msg)
            self._assert_no_secrets_leaked(msg)
            mock_create.assert_not_called()

    # 4. Production + TEST KEY only -> rejected
    def test_04_production_with_test_key_only_rejected(self):
        env = {
            "APP_ENV": "production",
            "TEST_SUPABASE_KEY": self.TEST_KEY,
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("TEST_SUPABASE_KEY", msg)
            self._assert_no_secrets_leaked(msg)
            mock_create.assert_not_called()

    # 5. Production + missing production key -> rejected
    def test_05_production_missing_prod_key_rejected(self):
        env = {
            "APP_ENV": "production",
            "SUPABASE_URL": self.PROD_URL,
        }
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("SUPABASE_SERVICE_KEY", msg)
            self._assert_no_secrets_leaked(msg)
            mock_create.assert_not_called()

    # 6. Production + missing production URL -> rejected
    def test_06_production_missing_prod_url_rejected(self):
        env = {
            "APP_ENV": "production",
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("SUPABASE_URL", msg)
            self._assert_no_secrets_leaked(msg)
            mock_create.assert_not_called()

    # 7. Test environment + TEST pair -> TEST pair selected in get_client()
    def test_07_test_env_with_test_pair_selects_test_pair_in_get_client(self):
        env = {
            "APP_ENV": "test",
            "TESTING": "1",
            "TEST_SUPABASE_URL": self.TEST_URL,
            "TEST_SUPABASE_KEY": self.TEST_KEY,
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        mock_raw = MagicMock()
        with patch.dict(os.environ, env, clear=True), \
             patch("supabase.create_client", return_value=mock_raw) as mock_create:
            url, key, mode = sbc._resolve_supabase_credentials()
            self.assertEqual((url, key, mode), (self.TEST_URL, self.TEST_KEY, "test"))

            client = sbc.get_client()
            self.assertIsInstance(client, sbc._GuardedClient)
            mock_create.assert_called_once()
            args, kwargs = mock_create.call_args
            self.assertEqual(args, (self.TEST_URL, self.TEST_KEY))
            self.assertEqual(kwargs["options"].postgrest_client_timeout, sbc.DEFAULT_POSTGREST_TIMEOUT_SEC)

    # 8. Test environment + no TEST pair + valid production pair -> rejected, no fallback
    def test_08_test_env_without_test_pair_rejects_prod_fallback(self):
        env_with_prod = {
            "APP_ENV": "test",
            "TESTING": "1",
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        with patch.dict(os.environ, env_with_prod, clear=True), \
             patch("supabase.create_client") as mock_create:
            self.assertTrue(sbc.is_test_environment())
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("Cannot instantiate production Supabase client during test execution", msg)
            self._assert_no_secrets_leaked(msg)
            mock_create.assert_not_called()

        with patch.dict(os.environ, {"APP_ENV": "test", "TESTING": "1"}, clear=True), \
             patch("supabase.create_client") as mock_create2:
            with self.assertRaises(RuntimeError) as ctx2:
                sbc.get_client()
            self.assertIn("Cannot instantiate production Supabase client during test execution", str(ctx2.exception))
            mock_create2.assert_not_called()

    # 9. Test environment + incomplete TEST pair -> rejected
    def test_09_test_env_incomplete_test_pair_rejected(self):
        for partial_env in (
            {
                "APP_ENV": "test",
                "TEST_SUPABASE_URL": self.TEST_URL,
                "SUPABASE_URL": self.PROD_URL,
                "SUPABASE_SERVICE_KEY": self.PROD_KEY,
            },
            {
                "APP_ENV": "test",
                "TEST_SUPABASE_KEY": self.TEST_KEY,
                "SUPABASE_URL": self.PROD_URL,
                "SUPABASE_SERVICE_KEY": self.PROD_KEY,
            },
        ):
            sbc.get_client.cache_clear()
            with patch.dict(os.environ, partial_env, clear=True), \
                 patch("supabase.create_client") as mock_create:
                with self.assertRaises(RuntimeError) as ctx:
                    sbc.get_client()
                msg = str(ctx.exception)
                self.assertIn("TEST_SUPABASE_URL", msg)
                self.assertIn("TEST_SUPABASE_KEY", msg)
                self._assert_no_secrets_leaked(msg)
                mock_create.assert_not_called()

    # 10. Unknown APP_ENV + both pairs -> rejected; unset APP_ENV + TEST vars -> rejected;
    #     unset APP_ENV + prod pair only preserves read-only dashboard access while blocking writes.
    def test_10_unknown_app_env_rejected_and_unset_env_readonly_rules(self):
        for bad_env in ("staging", "development", "unknown_env"):
            sbc.get_client.cache_clear()
            env = {
                "APP_ENV": bad_env,
                "SUPABASE_URL": self.PROD_URL,
                "SUPABASE_SERVICE_KEY": self.PROD_KEY,
                "TEST_SUPABASE_URL": self.TEST_URL,
                "TEST_SUPABASE_KEY": self.TEST_KEY,
            }
            with patch.dict(os.environ, env, clear=True), \
                 patch("services.supabase_client.is_test_environment", return_value=False), \
                 patch("supabase.create_client") as mock_create:
                with self.assertRaises(RuntimeError) as ctx:
                    sbc.get_client()
                msg = str(ctx.exception)
                self.assertIn("unsupported APP_ENV", msg)
                self._assert_no_secrets_leaked(msg)
                mock_create.assert_not_called()

        # Unset APP_ENV with both pairs present -> rejected (never silently picks)
        sbc.get_client.cache_clear()
        env_unset_both = {
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
            "TEST_SUPABASE_URL": self.TEST_URL,
            "TEST_SUPABASE_KEY": self.TEST_KEY,
        }
        with patch.dict(os.environ, env_unset_both, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("APP_ENV is unset", msg)
            self._assert_no_secrets_leaked(msg)
            mock_create.assert_not_called()

        # Unset APP_ENV with prod pair only -> read-only client allowed, writes remain blocked
        sbc.get_client.cache_clear()
        env_unset_readonly = {
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        with patch.dict(os.environ, env_unset_readonly, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client", return_value=MagicMock()) as mock_create:
            url, key, mode = sbc._resolve_supabase_credentials()
            self.assertEqual((url, key, mode), (self.PROD_URL, self.PROD_KEY, "read_only"))
            client = sbc.get_client()
            mock_create.assert_called_once()
            with self.assertRaises(RuntimeError):
                client.table("Toko_Crypto_Spot").update({"oco_state": "EXECUTING"})

    # 11. Placeholder credentials rejected without leaking secret values
    def test_11_placeholder_credentials_fail_closed_without_leaking_values(self):
        env = {
            "APP_ENV": "production",
            "SUPABASE_URL": "https://your_project.supabase.co",
            "SUPABASE_SERVICE_KEY": "replace_me_secret_token_value",
        }
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("placeholder", msg.lower())
            self.assertNotIn("your_project.supabase.co", msg)
            self.assertNotIn("replace_me_secret_token_value", msg)
            mock_create.assert_not_called()

    # 12. Existing write-safety guard preserved across test/unset/dev environments
    def test_12_existing_production_write_guard_preserved_even_with_test_pair(self):
        env = {
            "APP_ENV": "test",
            "TESTING": "1",
            "TEST_SUPABASE_URL": self.TEST_URL,
            "TEST_SUPABASE_KEY": self.TEST_KEY,
        }
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaises(RuntimeError):
                sbc._assert_safe_write_environment("claim_tokocrypto_oco_submission")
            with self.assertRaises(RuntimeError):
                sbc.transition_tokocrypto_to_reconciliation_required(
                    "ORD_1", expected_oco_state="OCO_NOT_ATTEMPTED"
                )

    def test_13_configurable_postgrest_timeout_propagation_and_validation(self):
        env = {
            "APP_ENV": "production",
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
            "SUPABASE_POSTGREST_TIMEOUT_SEC": "7.5",
        }
        with patch.dict(os.environ, env, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client", return_value=MagicMock()) as mock_create:
            sbc.get_client()
            opts = mock_create.call_args.kwargs["options"]
            self.assertEqual(opts.postgrest_client_timeout, 7.5)

        for bad_val in ("0", "-3", "abc", "nan", "inf"):
            sbc.get_client.cache_clear()
            with patch.dict(os.environ, {"SUPABASE_POSTGREST_TIMEOUT_SEC": bad_val}):
                with self.assertRaises(ValueError):
                    sbc._get_postgrest_timeout_sec()

    def test_14_timeout_preserves_unknown_semantics_across_rpc_wrappers(self):
        mock_client = MagicMock()
        mock_client.rpc.return_value.execute.side_effect = httpx.ReadTimeout("timeout")
        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=mock_client):
            self.assertEqual(
                sbc.claim_tokocrypto_oco_submission("TO_1", "TOK_12345678")["status"], "UNKNOWN"
            )
            self.assertEqual(
                sbc.verify_tokocrypto_oco_claim("TO_1", "TOK_12345678")["status"], "UNKNOWN"
            )
            self.assertEqual(
                sbc.finalize_tokocrypto_oco_claim("TO_1", "TOK_12345678", "EXECUTING")["status"],
                "UNKNOWN",
            )
            self.assertEqual(
                sbc.backfill_tokocrypto_discovered_oco("TO_1", "TP_1", "SL_1")["status"],
                "UNKNOWN",
            )


class TestFinalRuntimeHardeningTaskA(unittest.TestCase):
    """Task A — Complete TEST_SUPABASE_* rejection across all individual vars and combinations."""

    PROD_URL = "https://prod-project.supabase.co"
    PROD_KEY = "sb_secret_prod_value_never_leak_999"
    TEST_URL = "https://test-project.supabase.co"
    TEST_KEY = "test_key_value_never_leak_111"
    TEST_SVC_KEY = "test_service_key_value_never_leak_222"
    TEST_EXTRA = "test_anon_key_value_never_leak_333"

    def setUp(self):
        sbc.get_client.cache_clear()

    def tearDown(self):
        sbc.get_client.cache_clear()

    def _assert_no_secrets(self, text: str) -> None:
        for secret in (
            self.PROD_URL,
            self.PROD_KEY,
            self.TEST_URL,
            self.TEST_KEY,
            self.TEST_SVC_KEY,
            self.TEST_EXTRA,
        ):
            self.assertNotIn(secret, text)

    def test_01_production_rejects_every_individual_test_var_and_all_combinations(self):
        base_prod = {
            "APP_ENV": "production",
            "SUPABASE_URL": self.PROD_URL,
            "SUPABASE_SERVICE_KEY": self.PROD_KEY,
        }
        combos = [
            {"TEST_SUPABASE_URL": self.TEST_URL},
            {"TEST_SUPABASE_KEY": self.TEST_KEY},
            {"TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY},
            {"TEST_SUPABASE_ANON_KEY": self.TEST_EXTRA},
            {"TEST_SUPABASE_URL": self.TEST_URL, "TEST_SUPABASE_KEY": self.TEST_KEY},
            {"TEST_SUPABASE_URL": self.TEST_URL, "TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY},
            {"TEST_SUPABASE_KEY": self.TEST_KEY, "TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY},
            {
                "TEST_SUPABASE_URL": self.TEST_URL,
                "TEST_SUPABASE_KEY": self.TEST_KEY,
                "TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY,
            },
        ]
        for extra in combos:
            sbc.get_client.cache_clear()
            env = {**base_prod, **extra}
            with patch.dict(os.environ, env, clear=True), \
                 patch("services.supabase_client.is_test_environment", return_value=False), \
                 patch("supabase.create_client") as mock_create:
                with self.assertRaises(RuntimeError) as ctx:
                    sbc.get_client()
                msg = str(ctx.exception)
                for key_name in extra:
                    self.assertIn(key_name, msg)
                self._assert_no_secrets(msg)
                mock_create.assert_not_called()

    def test_02_test_env_rejects_test_supabase_service_key_and_uses_only_dedicated_pair(self):
        # TEST_SUPABASE_SERVICE_KEY alone or alongside TEST_SUPABASE_URL/KEY must fail closed
        for bad_test_env in (
            {"APP_ENV": "test", "TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY},
            {
                "APP_ENV": "test",
                "TEST_SUPABASE_URL": self.TEST_URL,
                "TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY,
            },
            {
                "APP_ENV": "test",
                "TEST_SUPABASE_URL": self.TEST_URL,
                "TEST_SUPABASE_KEY": self.TEST_KEY,
                "TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY,
            },
        ):
            sbc.get_client.cache_clear()
            with patch.dict(os.environ, bad_test_env, clear=True), \
                 patch("supabase.create_client") as mock_create:
                with self.assertRaises(RuntimeError) as ctx:
                    sbc.get_client()
                msg = str(ctx.exception)
                self.assertIn("TEST_SUPABASE_SERVICE_KEY", msg)
                self._assert_no_secrets(msg)
                mock_create.assert_not_called()

        # Unset APP_ENV + TEST_SUPABASE_SERVICE_KEY must also fail closed
        sbc.get_client.cache_clear()
        with patch.dict(
            os.environ,
            {
                "SUPABASE_URL": self.PROD_URL,
                "SUPABASE_SERVICE_KEY": self.PROD_KEY,
                "TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY,
            },
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError) as ctx:
                sbc.get_client()
            msg = str(ctx.exception)
            self.assertIn("TEST_SUPABASE_SERVICE_KEY", msg)
            self._assert_no_secrets(msg)
            mock_create.assert_not_called()


class TestFinalRuntimeHardeningTaskB(unittest.TestCase):
    """Task B — Standalone Tokocrypto automatic cancel_order safety (Phase A & Phase C)."""

    PROD_URL = "https://prod-project.supabase.co"
    PROD_KEY = "sb_secret_prod_key_1234567890"

    def setUp(self):
        sbc.get_client.cache_clear()
        exec_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        exec_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()

    def tearDown(self):
        sbc.get_client.cache_clear()
        exec_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        exec_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()

    def _make_monitor(self):
        client = MagicMock(spec=TokocryptoClient)
        client.normalize_symbol = TokocryptoClient.normalize_symbol
        client.get_symbol.return_value = _virtual_symbol()
        client.get_symbols.return_value = [_virtual_symbol()]
        client.get_open_orders.return_value = []
        client.get_order_history.return_value = []
        client.get_order_trades.return_value = []
        client.get_balance.return_value = ExchangeBalance(asset="VIRTUAL", free=3.09, locked=0.0)
        client.get_ticker.return_value = 14000.0  # +47% above 9500 entry (>= 20% cancel threshold)
        client.get_order_detail.return_value = {
            "orderId": "STALE_1001",
            "status": 0,
            "executedQty": "0",
            "price": "9500",
        }
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)
        return client, executor, monitor

    def _stale_trade(self, **overrides) -> dict:
        from datetime import datetime, timedelta, timezone

        t = {
            "id": 950,
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "STALE_1001",
            "entry_status": "NEW",
            "exit_status": "OPEN",
            "entry_price": 9500.0,
            "open_time": (datetime.now(timezone.utc) - timedelta(days=5)).isoformat(),
        }
        t.update(overrides)
        return t

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_01_phase_a_stale_auto_cancel_blocked_when_env_or_db_readiness_invalid(self, _mock_tg):
        """
        With TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED=1, exchange cancel_order() MUST NOT be called when:
          - APP_ENV is unset (mode='read_only')
          - APP_ENV=test
          - APP_ENV=staging (unknown)
          - APP_ENV=production + TEST_SUPABASE_SERVICE_KEY present
          - APP_ENV=production + missing production credentials
          - APP_ENV=production + get_client() raises timeout/error
        """
        client, executor, monitor = self._make_monitor()
        trade = self._stale_trade()

        invalid_cases = [
            (
                "unset_app_env_read_only",
                {
                    "TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1",
                    "SUPABASE_URL": self.PROD_URL,
                    "SUPABASE_SERVICE_KEY": self.PROD_KEY,
                },
                False,
            ),
            (
                "test_env",
                {
                    "TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1",
                    "APP_ENV": "test",
                    "TESTING": "1",
                },
                True,
            ),
            (
                "unknown_app_env",
                {
                    "TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1",
                    "APP_ENV": "staging",
                    "SUPABASE_URL": self.PROD_URL,
                    "SUPABASE_SERVICE_KEY": self.PROD_KEY,
                },
                False,
            ),
            (
                "prod_with_test_service_key",
                {
                    "TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1",
                    "APP_ENV": "production",
                    "SUPABASE_URL": self.PROD_URL,
                    "SUPABASE_SERVICE_KEY": self.PROD_KEY,
                    "TEST_SUPABASE_SERVICE_KEY": "leaked_test_svc_key",
                },
                False,
            ),
            (
                "prod_missing_creds",
                {
                    "TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1",
                    "APP_ENV": "production",
                },
                False,
            ),
        ]

        for label, env_map, is_test_flag in invalid_cases:
            sbc.get_client.cache_clear()
            with self.subTest(case=label), \
                 patch.dict(os.environ, env_map, clear=True), \
                 patch("services.supabase_client.is_test_environment", return_value=is_test_flag), \
                 patch.object(monitor, "_validate_stale_setup", return_value={"zone_valid": False}), \
                 patch.object(executor, "cancel_order", wraps=executor.cancel_order) as spy_cancel:
                monitor._check_one(dict(trade), verbose=False)
                spy_cancel.assert_not_called()
            client._signed_post.assert_not_called()

        # Production env + valid creds, but get_client() times out -> fail closed, zero cancel
        sbc.get_client.cache_clear()
        with patch.dict(
            os.environ,
            {
                "TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1",
                "APP_ENV": "production",
                "SUPABASE_URL": self.PROD_URL,
                "SUPABASE_SERVICE_KEY": self.PROD_KEY,
            },
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("services.supabase_client.get_client", side_effect=httpx.ReadTimeout("db timeout")), \
             patch.object(monitor, "_validate_stale_setup", return_value={"zone_valid": False}), \
             patch.object(executor, "cancel_order", wraps=executor.cancel_order) as spy_cancel:
            monitor._check_one(dict(trade), verbose=False)
            spy_cancel.assert_not_called()
        client._signed_post.assert_not_called()

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_02_phase_a_stale_auto_cancel_succeeds_in_valid_production_and_excludes_trade_35(
        self, _mock_tg
    ):
        client, executor, monitor = self._make_monitor()
        trade = self._stale_trade()

        # Legitimate APP_ENV=production + valid creds + working client -> proceeds to cancel_order(trade=trade)
        mock_sb = MagicMock()

        def _fake_rpc(fn_name, params):
            call_obj = MagicMock()
            oid_p = params.get("p_entry_order_id", "STALE_1001")
            if fn_name == "claim_tokocrypto_stale_entry_cancel":
                call_obj.execute.return_value.data = {
                    "status": "CLAIMED",
                    "entry_order_id": oid_p,
                    "previous_entry_status": "NEW",
                    "current_entry_status": "ENTRY_CANCEL_PENDING",
                    "cancel_token": "c0ffee00-1111-4222-8333-444455556666",
                    "owner": params.get("p_owner", "w1"),
                    "claimed_at": "2026-11-27T12:00:00+00:00",
                    "lease_ttl_sec": 60,
                    "expires_at": "2026-11-27T12:01:00+00:00",
                }
            elif fn_name == "verify_tokocrypto_stale_entry_cancel":
                call_obj.execute.return_value.data = {
                    "status": "VALID",
                    "valid": True,
                    "entry_order_id": oid_p,
                    "remaining_sec": 55,
                    "expires_at": "2026-11-27T12:01:00+00:00",
                }
            elif fn_name == "finalize_tokocrypto_stale_entry_cancel":
                call_obj.execute.return_value.data = {
                    "status": "FINALIZED",
                    "entry_order_id": oid_p,
                    "current_entry_status": params.get("p_target_entry_status", "CANCELED"),
                    "current_exit_status": params.get("p_target_exit_status", "CANCELED"),
                    "current_oco_state": None,
                    "current_executed_qty": "0",
                    "current_executed_quote_idr": "0",
                    "reclaim_count": 0,
                    "updated_at": "2026-11-27T12:00:05+00:00",
                }
            return call_obj

        mock_sb.rpc.side_effect = _fake_rpc
        with patch.dict(
            os.environ,
            {
                "TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1",
                "APP_ENV": "production",
                "SUPABASE_URL": self.PROD_URL,
                "SUPABASE_SERVICE_KEY": self.PROD_KEY,
            },
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client", return_value=mock_sb), \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id"), \
             patch.object(monitor, "_validate_stale_setup", return_value={"zone_valid": False}), \
             patch.object(executor, "cancel_order", return_value=True) as spy_cancel:
            client.get_order_detail.side_effect = [
                {"orderId": "STALE_1001", "status": 0, "executedQty": "0", "price": "9500"},
                {"orderId": "STALE_1001", "status": 3, "executedQty": "0", "price": "9500"},
            ]
            monitor._check_one(dict(trade), verbose=False)
            spy_cancel.assert_called_once()
            self.assertEqual(spy_cancel.call_args.kwargs.get("trade", {}).get("entry_order_id"), "STALE_1001")

        # Trade #35 direct call to _handle_stale_entry_candidate must NEVER cancel even in valid production
        trade_35 = self._stale_trade(id=35, symbol="VIRTUAL_IDR", entry_order_id="926294631")
        with patch.dict(os.environ, {"TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1"}), \
             patch("core.executors.tokocrypto_position_monitor.verify_tokocrypto_write_readiness", return_value=(True, "OK")), \
             patch.object(monitor, "_validate_stale_setup", return_value={"zone_valid": False}), \
             patch.object(executor, "cancel_order", wraps=executor.cancel_order) as spy_cancel_35:
            res = monitor._evaluate_and_cancel_stale_entry(
                trade_35, {"status": 0, "price": "9500"}, "VIRTUAL_IDR", "926294631", verbose=False
            )
            self.assertEqual(res, (None, None))
            spy_cancel_35.assert_not_called()

    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_03_phase_c_recovery_cancel_blocked_when_app_env_unset_or_db_timeout(self, _mock_tg):
        """Phase C stuck-SL recovery must never reach recover_stuck_sl / cancel_order when DB write guard fails or DB times out."""
        client, executor, monitor = self._make_monitor()
        client.get_order_detail.side_effect = lambda _sym, oid: (
            {"orderId": "TP_C1", "status": 6, "executedQty": "0", "executedPrice": "0"}
            if oid == "TP_C1"
            else {"orderId": "SL_C1", "status": 0, "executedQty": "0", "executedPrice": "0", "origQty": "3.09"}
        )
        trade_c = {
            "id": 951,
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "REC_C1",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "oco_state": "EXECUTING",
            "tp_order_id": "TP_C1",
            "sl_order_id": "SL_C1",
            "b_order_list_id": "LIST_C1",
            "entry_price": 9500.0,
            "entry_fill_price": 9500.0,
            "entry_fill_time": 1791447974407,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "tp_price": 10164.0,
            "sl_price": 9315.0,
            "expired_leg_detected_at": "2026-11-15T10:00:00+00:00",
        }

        # Case 1: APP_ENV unset (read_only) -> claim_tokocrypto_recovery blocked by write guard -> zero recovery/cancel
        with patch.dict(
            os.environ,
            {"SUPABASE_URL": self.PROD_URL, "SUPABASE_SERVICE_KEY": self.PROD_KEY},
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch.object(executor, "recover_stuck_sl") as spy_rec, \
             patch.object(executor, "cancel_order") as spy_cancel:
            monitor._check_one(dict(trade_c), verbose=False)
            spy_rec.assert_not_called()
            spy_cancel.assert_not_called()

        # Case 2: APP_ENV=production, but DB claim times out -> returns False -> zero recovery/cancel
        mock_db = MagicMock()
        mock_db.table.return_value.update.return_value.eq.return_value.neq.return_value.neq.return_value.execute.side_effect = (
            httpx.ReadTimeout("claim timeout")
        )
        with patch.dict(
            os.environ,
            {"APP_ENV": "production", "SUPABASE_URL": self.PROD_URL, "SUPABASE_SERVICE_KEY": self.PROD_KEY},
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("services.supabase_client.get_client", return_value=mock_db), \
             patch.object(executor, "recover_stuck_sl") as spy_rec, \
             patch.object(executor, "cancel_order") as spy_cancel:
            monitor._check_one(dict(trade_c), verbose=False)
            spy_rec.assert_not_called()
            spy_cancel.assert_not_called()


class TestFinalRuntimeHardeningTaskC(unittest.TestCase):
    """Task C — scripts/migration_to_supabase.py shares credential isolation, timeout, and write guard."""

    PROD_URL = "https://prod-project.supabase.co"
    PROD_KEY = "sb_secret_prod_mig_key_1234567890"
    TEST_URL = "https://test-project.supabase.co"
    TEST_KEY = "test_mig_key_12345"
    TEST_SVC_KEY = "test_mig_svc_key_67890"

    def setUp(self):
        sbc.get_client.cache_clear()

    def tearDown(self):
        sbc.get_client.cache_clear()

    def test_01_migration_client_reuses_shared_credential_isolation_and_timeout(self):
        import scripts.migration_to_supabase as mig

        # Production + prod pair only -> returns _GuardedClient with explicit timeout
        with patch.dict(
            os.environ,
            {"APP_ENV": "production", "SUPABASE_URL": self.PROD_URL, "SUPABASE_SERVICE_KEY": self.PROD_KEY},
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client", return_value=MagicMock()) as mock_create:
            client = mig.get_supabase_client()
            self.assertIsInstance(client, sbc._GuardedClient)
            mock_create.assert_called_once()
            self.assertEqual(mock_create.call_args.args, (self.PROD_URL, self.PROD_KEY))
            self.assertEqual(
                mock_create.call_args.kwargs["options"].postgrest_client_timeout,
                sbc.DEFAULT_POSTGREST_TIMEOUT_SEC,
            )

        # Production + any TEST_SUPABASE_* var -> rejected, create_client NOT called
        for extra in (
            {"TEST_SUPABASE_URL": self.TEST_URL},
            {"TEST_SUPABASE_KEY": self.TEST_KEY},
            {"TEST_SUPABASE_SERVICE_KEY": self.TEST_SVC_KEY},
        ):
            sbc.get_client.cache_clear()
            with patch.dict(
                os.environ,
                {
                    "APP_ENV": "production",
                    "SUPABASE_URL": self.PROD_URL,
                    "SUPABASE_SERVICE_KEY": self.PROD_KEY,
                    **extra,
                },
                clear=True,
            ), patch("services.supabase_client.is_test_environment", return_value=False), \
                 patch("supabase.create_client") as mock_create:
                with self.assertRaises(RuntimeError):
                    mig.get_supabase_client()
                mock_create.assert_not_called()

        # Test env without TEST pair -> rejected (no prod fallback)
        sbc.get_client.cache_clear()
        with patch.dict(
            os.environ,
            {"APP_ENV": "test", "SUPABASE_URL": self.PROD_URL, "SUPABASE_SERVICE_KEY": self.PROD_KEY},
            clear=True,
        ), patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError):
                mig.get_supabase_client()
            mock_create.assert_not_called()

        # Unknown APP_ENV -> rejected
        sbc.get_client.cache_clear()
        with patch.dict(
            os.environ,
            {"APP_ENV": "staging", "SUPABASE_URL": self.PROD_URL, "SUPABASE_SERVICE_KEY": self.PROD_KEY},
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client") as mock_create:
            with self.assertRaises(RuntimeError):
                mig.get_supabase_client()
            mock_create.assert_not_called()

    def test_02_migration_readonly_and_explicit_write_authorization_preserved(self):
        import scripts.migration_to_supabase as mig

        rows = [{"entry_order_id": "M1", "symbol": "BTCUSDT"}]

        # Unset APP_ENV + prod pair only -> read-only client allowed for --dry-run, writes blocked
        with patch.dict(
            os.environ,
            {"SUPABASE_URL": self.PROD_URL, "SUPABASE_SERVICE_KEY": self.PROD_KEY},
            clear=True,
        ), patch("services.supabase_client.is_test_environment", return_value=False), \
             patch("supabase.create_client", return_value=MagicMock()):
            client = mig.get_supabase_client()
            ins_dry, err_dry = mig.insert_batched(client, "trades_spot", rows, dry_run=True)
            self.assertEqual((ins_dry, err_dry), (1, 0))
            with self.assertRaises(RuntimeError):
                mig.insert_batched(client, "trades_spot", rows, dry_run=False)
            with self.assertRaises(RuntimeError):
                client.table("trades_spot").insert(rows)

        # APP_ENV=production without ALLOW_MIGRATION_WRITE=true -> blocked
        mock_client = MagicMock()
        with patch.dict(os.environ, {"APP_ENV": "production"}, clear=True), \
             patch("services.supabase_client.is_test_environment", return_value=False):
            with self.assertRaises(RuntimeError):
                mig.insert_batched(mock_client, "trades_spot", rows, dry_run=False)
            mock_client.table.assert_not_called()

        # APP_ENV=production WITH ALLOW_MIGRATION_WRITE=true -> permitted through mock
        with patch.dict(
            os.environ, {"APP_ENV": "production", "ALLOW_MIGRATION_WRITE": "true"}, clear=True
        ), patch("services.supabase_client.is_test_environment", return_value=False):
            ins_ok, err_ok = mig.insert_batched(mock_client, "trades_spot", rows, dry_run=False)
            self.assertEqual((ins_ok, err_ok), (1, 0))
            mock_client.table.assert_called_once_with("trades_spot")


if __name__ == "__main__":
    unittest.main()
