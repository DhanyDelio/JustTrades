"""
Independent contract, boundary, and adversarial tests for Tokocrypto Phase A
RPC wrappers in `services/supabase_client.py` (Stage 1.1 hardened), cross-checked
against `scripts/add_tokocrypto_phase_a_ownership.sql` and
`scripts/reconcile_tokocrypto_table_name.sql`.

NOTE: Pure unit and mocked-PostgREST tests only (zero database connections,
zero SQL execution, zero exchange API calls).
"""

from __future__ import annotations

import contextlib
import inspect
import io
import json
import os
import re
import unittest
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import get_type_hints
from unittest.mock import MagicMock, patch

from postgrest.exceptions import APIError

import services.supabase_client as sbc

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_PHASE_A_PATH = REPO_ROOT / "scripts" / "add_tokocrypto_phase_a_ownership.sql"
SQL_RECONCILE_PATH = REPO_ROOT / "scripts" / "reconcile_tokocrypto_table_name.sql"


@dataclass(frozen=True)
class SqlParamSpec:
    name: str
    sql_type: str
    has_default: bool
    default_expr: str | None


def _parse_sql_function_signature(sql_text: str, fn_name: str) -> list[SqlParamSpec]:
    pattern = (
        rf"CREATE\s+OR\s+REPLACE\s+FUNCTION\s+public\.{re.escape(fn_name)}"
        r"\s*\((.*?)\)\s*RETURNS\s+JSONB"
    )
    match = re.search(pattern, sql_text, flags=re.IGNORECASE | re.DOTALL)
    if not match:
        raise AssertionError(f"Function public.{fn_name} not found in SQL migration")

    specs: list[SqlParamSpec] = []
    for raw_line in match.group(1).splitlines():
        cleaned = raw_line.split("--", 1)[0].strip().rstrip(",")
        if not cleaned:
            continue
        m = re.match(
            r"^([a-zA-Z_][a-zA-Z0-9_]*)\s+([A-Z0-9_\[\]]+)(?:\s+DEFAULT\s+(.+))?$",
            cleaned,
            flags=re.IGNORECASE,
        )
        if not m:
            raise AssertionError(
                f"Unable to parse SQL parameter line in {fn_name}: {cleaned!r}"
            )
        p_name, p_type, p_default = m.group(1), m.group(2).upper(), m.group(3)
        specs.append(
            SqlParamSpec(
                name=p_name,
                sql_type=p_type,
                has_default=p_default is not None,
                default_expr=p_default.strip().upper() if p_default is not None else None,
            )
        )
    return specs


def _expected_python_default_from_sql(default_expr: str | None) -> object:
    if default_expr is None:
        return inspect.Parameter.empty
    if default_expr == "NULL":
        return None
    if default_expr == "FALSE":
        return False
    if default_expr == "TRUE":
        return True
    if default_expr.startswith("'") and default_expr.endswith("'"):
        return default_expr[1:-1]
    if default_expr.isdigit():
        return int(default_expr)
    raise AssertionError(f"Unsupported SQL DEFAULT expression: {default_expr!r}")


def _verify_signature_parity(
    sql_specs: list[SqlParamSpec], py_callable: object, fn_name: str
) -> None:
    sig = inspect.signature(py_callable)  # type: ignore[arg-type]
    hints = get_type_hints(py_callable)
    py_params = list(sig.parameters.values())
    if len(py_params) != len(sql_specs):
        raise AssertionError(
            f"{fn_name}: param count mismatch py={len(py_params)} vs sql={len(sql_specs)}"
        )

    for idx, (py_p, sql_p) in enumerate(zip(py_params, sql_specs)):
        expected_sql_name = f"p_{py_p.name}"
        if sql_p.name != expected_sql_name:
            raise AssertionError(
                f"{fn_name} arg #{idx}: python 'p_{py_p.name}' != sql '{sql_p.name}'"
            )

        has_py_default = py_p.default is not inspect.Parameter.empty
        if has_py_default != sql_p.has_default:
            raise AssertionError(
                f"{fn_name}.{py_p.name}: optionality mismatch "
                f"py_has_default={has_py_default} vs sql_has_default={sql_p.has_default}"
            )
        if sql_p.has_default:
            exp_def = _expected_python_default_from_sql(sql_p.default_expr)
            if py_p.default != exp_def or type(py_p.default) is not type(exp_def):
                raise AssertionError(
                    f"{fn_name}.{py_p.name}: default mismatch "
                    f"py={py_p.default!r} vs sql={exp_def!r}"
                )

        hint_repr = str(hints.get(py_p.name))
        if sql_p.sql_type == "NUMERIC":
            if "Decimal" not in hint_repr or "float" in hint_repr:
                raise AssertionError(
                    f"{fn_name}.{py_p.name}: NUMERIC annotation must include Decimal and exclude float (got {hint_repr})"
                )
        elif sql_p.sql_type == "BOOLEAN":
            if hints.get(py_p.name) is not bool:
                raise AssertionError(
                    f"{fn_name}.{py_p.name}: BOOLEAN must map to bool (got {hint_repr})"
                )
        elif sql_p.sql_type in ("INT", "BIGINT"):
            if "int" not in hint_repr or "float" in hint_repr:
                raise AssertionError(
                    f"{fn_name}.{py_p.name}: {sql_p.sql_type} must map to int without float (got {hint_repr})"
                )
        elif sql_p.sql_type == "TEXT[]":
            if "list" not in hint_repr and "tuple" not in hint_repr:
                raise AssertionError(
                    f"{fn_name}.{py_p.name}: TEXT[] must map to list/tuple[str] (got {hint_repr})"
                )
        elif sql_p.sql_type == "JSONB":
            if "dict" not in hint_repr:
                raise AssertionError(
                    f"{fn_name}.{py_p.name}: JSONB must map to dict | None (got {hint_repr})"
                )
        elif sql_p.sql_type == "TEXT":
            if "str" not in hint_repr:
                raise AssertionError(
                    f"{fn_name}.{py_p.name}: TEXT must map to str (got {hint_repr})"
                )


class TestPhaseASqlContractAndSecurityInvariants(unittest.TestCase):
    """Static verification of Phase A SQL security invariants and full signature parity."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.phase_a_sql = SQL_PHASE_A_PATH.read_text(encoding="utf-8")
        cls.reconcile_sql = SQL_RECONCILE_PATH.read_text(encoding="utf-8")

    def test_01_sql_to_python_signature_order_defaults_types_and_negative_detector(
        self,
    ) -> None:
        """Verify parameter names, order, required/default status, types, and detector sensitivity."""
        wrapper_map = {
            "transition_tokocrypto_phase_a_entry": sbc.transition_tokocrypto_phase_a_entry,
            "claim_tokocrypto_stale_entry_cancel": sbc.claim_tokocrypto_stale_entry_cancel,
            "verify_tokocrypto_stale_entry_cancel": sbc.verify_tokocrypto_stale_entry_cancel,
            "reclaim_tokocrypto_stale_entry_cancel": sbc.reclaim_tokocrypto_stale_entry_cancel,
            "finalize_tokocrypto_stale_entry_cancel": sbc.finalize_tokocrypto_stale_entry_cancel,
        }

        for fn_name, py_fn in wrapper_map.items():
            sql_specs = _parse_sql_function_signature(self.phase_a_sql, fn_name)
            _verify_signature_parity(sql_specs, py_fn, fn_name)

        # Negative self-checks: mutated SQL signature/default/order/type must fail parity check
        claim_specs = _parse_sql_function_signature(
            self.phase_a_sql, "claim_tokocrypto_stale_entry_cancel"
        )
        with self.assertRaises(AssertionError):
            _verify_signature_parity(
                [
                    claim_specs[0],
                    claim_specs[1],
                    SqlParamSpec("p_lease_ttl_sec", "INT", True, "90"),
                ],
                sbc.claim_tokocrypto_stale_entry_cancel,
                "claim_tokocrypto_stale_entry_cancel",
            )
        with self.assertRaises(AssertionError):
            _verify_signature_parity(
                [claim_specs[1], claim_specs[0], claim_specs[2]],
                sbc.claim_tokocrypto_stale_entry_cancel,
                "claim_tokocrypto_stale_entry_cancel",
            )

        # Verify runtime payload keys & order against SQL specs using complete SQL response shapes
        mock_client = MagicMock()
        captured_calls: dict[str, dict] = {}

        def _fake_rpc(fn_name: str, params: dict):
            captured_calls[fn_name] = dict(params)
            exec_mock = MagicMock()
            if fn_name == "transition_tokocrypto_phase_a_entry":
                exec_mock.execute.return_value = MagicMock(
                    data={
                        "status": "UPDATED",
                        "entry_order_id": "ORD_1001",
                        "previous_entry_status": "NEW",
                        "current_entry_status": "PARTIALLY_FILLED",
                        "current_exit_status": "OPEN",
                        "current_oco_state": "",
                        "current_executed_qty": "0.25",
                        "current_executed_quote_idr": "250000",
                        "updated_at": "2026-11-27T07:00:00+00:00",
                    }
                )
            elif fn_name == "claim_tokocrypto_stale_entry_cancel":
                exec_mock.execute.return_value = MagicMock(
                    data={
                        "status": "CLAIMED",
                        "entry_order_id": "ORD_1001",
                        "previous_entry_status": "NEW",
                        "current_entry_status": "ENTRY_CANCEL_PENDING",
                        "cancel_token": "tok_claim_uuid_12345678",
                        "owner": "monitor-1",
                        "claimed_at": "2026-11-27T07:00:00+00:00",
                        "lease_ttl_sec": 60,
                        "expires_at": "2026-11-27T07:01:00+00:00",
                    }
                )
            elif fn_name == "verify_tokocrypto_stale_entry_cancel":
                exec_mock.execute.return_value = MagicMock(
                    data={
                        "status": "VALID",
                        "valid": True,
                        "entry_order_id": "ORD_1001",
                        "remaining_sec": 42.5,
                        "expires_at": "2026-11-27T07:01:00+00:00",
                    }
                )
            elif fn_name == "reclaim_tokocrypto_stale_entry_cancel":
                exec_mock.execute.return_value = MagicMock(
                    data={
                        "status": "RECLAIMED",
                        "entry_order_id": "ORD_1001",
                        "cancel_token": "tok_reclaim_uuid_87654321",
                        "owner": "monitor-2",
                        "claimed_at": "2026-11-27T07:02:00+00:00",
                        "lease_ttl_sec": 60,
                        "expires_at": "2026-11-27T07:03:00+00:00",
                        "reclaim_count": 1,
                    }
                )
            elif fn_name == "finalize_tokocrypto_stale_entry_cancel":
                exec_mock.execute.return_value = MagicMock(
                    data={
                        "status": "FINALIZED",
                        "entry_order_id": "ORD_1001",
                        "current_entry_status": "CANCELED",
                        "current_exit_status": "CANCELED",
                        "current_oco_state": None,
                        "current_executed_qty": "0",
                        "current_executed_quote_idr": "0",
                        "reclaim_count": 1,
                        "updated_at": "2026-11-27T07:02:05+00:00",
                    }
                )
            return exec_mock

        mock_client.rpc.side_effect = _fake_rpc

        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            r1 = sbc.transition_tokocrypto_phase_a_entry(
                "ORD_1001",
                ["NEW"],
                "PARTIALLY_FILLED",
                executed_qty=Decimal("0.25"),
                executed_quote_idr=Decimal("250000"),
                entry_fill_price=Decimal("1000000"),
                step_size=Decimal("0.01"),
            )
            r2 = sbc.claim_tokocrypto_stale_entry_cancel("ORD_1001", "monitor-1")
            r3 = sbc.verify_tokocrypto_stale_entry_cancel(
                "ORD_1001", "tok_claim_uuid_12345678"
            )
            r4 = sbc.reclaim_tokocrypto_stale_entry_cancel("ORD_1001", "monitor-2")
            r5 = sbc.finalize_tokocrypto_stale_entry_cancel(
                "ORD_1001",
                "tok_reclaim_uuid_87654321",
                "CANCELED",
                target_exit_status="CANCELED",
                exchange_verified_zero_fill=True,
            )

        self.assertEqual(r1["status"], "UPDATED")
        self.assertEqual(r2["status"], "CLAIMED")
        self.assertEqual(r3["status"], "VALID")
        self.assertEqual(r4["status"], "RECLAIMED")
        self.assertEqual(r5["status"], "FINALIZED")

        for fn_name in wrapper_map:
            sql_names = [
                s.name for s in _parse_sql_function_signature(self.phase_a_sql, fn_name)
            ]
            py_sent_names = list(captured_calls[fn_name].keys())
            self.assertEqual(py_sent_names, sql_names)

    def test_02_static_phase_a_sql_role_ownership_trigger_rls_acl_and_oid_invariants(
        self,
    ) -> None:
        """Verify Phase A SQL migration preserves all 7 approved security invariants."""
        sql = self.phase_a_sql

        self.assertRegex(
            sql,
            r"CREATE\s+ROLE\s+tokocrypto_phase_a_writer\s+NOLOGIN\s+NOSUPERUSER\s+NOCREATEDB\s+NOCREATEROLE\s+NOBYPASSRLS\s+NOINHERIT\s*;",
        )
        self.assertIn("SET LOCAL createrole_self_grant = ''", sql)

        owner_transfers = re.findall(
            r"ALTER\s+(TABLE|FUNCTION)\s+public\.([A-Za-z0-9_\"\.]+)\s*\([^;]*?\)\s*OWNER\s+TO\s+tokocrypto_phase_a_writer",
            sql,
            flags=re.IGNORECASE | re.DOTALL,
        )
        self.assertEqual({kind.upper() for kind, _ in owner_transfers}, {"FUNCTION"})
        self.assertEqual(
            {name for _, name in owner_transfers},
            {
                "transition_tokocrypto_phase_a_entry",
                "claim_tokocrypto_stale_entry_cancel",
                "reclaim_tokocrypto_stale_entry_cancel",
                "finalize_tokocrypto_stale_entry_cancel",
            },
        )
        self.assertNotRegex(
            sql,
            r"ALTER\s+TABLE\s+[^;]*?OWNER\s+TO\s+tokocrypto_phase_a_writer",
        )

        trig_match = re.search(
            r"CREATE\s+OR\s+REPLACE\s+FUNCTION\s+public\.enforce_tokocrypto_phase_a_ownership_immutability\(\)(.*?)AS\s+\$\$",
            sql,
            flags=re.IGNORECASE | re.DOTALL,
        )
        self.assertIsNotNone(trig_match)
        self.assertNotIn("SECURITY DEFINER", trig_match.group(1).upper())
        self.assertIn("current_user = 'tokocrypto_phase_a_writer'", sql)
        self.assertIn("tokocrypto.phase_a_rpc_active", sql)

        self.assertIn("FROM PUBLIC, anon, authenticated", sql)
        self.assertIn("TO service_role", sql)
        self.assertRegex(
            sql,
            r'CREATE\s+POLICY\s+tokocrypto_phase_a_writer_select\s+ON\s+public\."Toko_Crypto_Spot"\s+FOR\s+SELECT\s+TO\s+tokocrypto_phase_a_writer',
        )
        self.assertRegex(
            sql,
            r'CREATE\s+POLICY\s+tokocrypto_phase_a_writer_update\s+ON\s+public\."Toko_Crypto_Spot"\s+FOR\s+UPDATE\s+TO\s+tokocrypto_phase_a_writer',
        )

        self.assertIn("pg_depend", sql)
        self.assertIn("pg_index", sql)
        self.assertIn("pg_depend", self.reconcile_sql)
        self.assertIn("pg_attrdef", self.reconcile_sql)
        self.assertIn("pg_index", self.reconcile_sql)


class TestPhaseARpcWrappersMocked(unittest.TestCase):
    """Adversarial unit & mocked-PostgREST tests for Stage 1.1 Phase A RPC wrappers."""

    @staticmethod
    def _invoke_all_five_valid(oid: str = "ORD_1") -> list[dict]:
        return [
            sbc.transition_tokocrypto_phase_a_entry(
                oid,
                ["NEW"],
                "CANCELED",
                target_exit_status="CANCELED",
                exchange_verified_zero_fill=True,
            ),
            sbc.claim_tokocrypto_stale_entry_cancel(oid, "worker-1"),
            sbc.verify_tokocrypto_stale_entry_cancel(oid, "tok_valid_12345678"),
            sbc.reclaim_tokocrypto_stale_entry_cancel(oid, "worker-2"),
            sbc.finalize_tokocrypto_stale_entry_cancel(
                oid,
                "tok_valid_12345678",
                "CANCELED",
                target_exit_status="CANCELED",
                exchange_verified_zero_fill=True,
            ),
        ]

    def test_01_write_guard_and_security_runtime_error_propagation(self) -> None:
        """C1-03: Guard runs before get_client(); RuntimeErrors from credentials/guarded client propagate."""
        # 1. Environment guard blocks BEFORE get_client() is ever touched
        with patch.dict(os.environ, {"APP_ENV": "test", "TESTING": "true"}), patch(
            "services.supabase_client.get_client"
        ) as mock_gc:
            for call_fn in (
                lambda: sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_1",
                    ["NEW"],
                    "CANCELED",
                    target_exit_status="CANCELED",
                    exchange_verified_zero_fill=True,
                ),
                lambda: sbc.claim_tokocrypto_stale_entry_cancel("ORD_1", "worker-1"),
                lambda: sbc.verify_tokocrypto_stale_entry_cancel(
                    "ORD_1", "tok_valid_12345678"
                ),
                lambda: sbc.reclaim_tokocrypto_stale_entry_cancel("ORD_1", "worker-2"),
                lambda: sbc.finalize_tokocrypto_stale_entry_cancel(
                    "ORD_1",
                    "tok_valid_12345678",
                    "CANCELED",
                    target_exit_status="CANCELED",
                    exchange_verified_zero_fill=True,
                ),
            ):
                with self.assertRaises(RuntimeError):
                    call_fn()
            mock_gc.assert_not_called()

        # 2. Split-brain credential RuntimeError inside get_client() propagates uncaught
        sbc.get_client.cache_clear()
        try:
            with patch(
                "services.supabase_client.is_test_environment", return_value=False
            ), patch.dict(
                os.environ,
                {
                    "APP_ENV": "production",
                    "SUPABASE_URL": "https://example.supabase.co",
                    "SUPABASE_SERVICE_KEY": "valid_looking_key_value_12345",
                    "TEST_SUPABASE_URL": "https://leak-test.supabase.co",
                },
                clear=False,
            ):
                for call_fn in (
                    lambda: sbc.transition_tokocrypto_phase_a_entry(
                        "ORD_1",
                        ["NEW"],
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                    lambda: sbc.claim_tokocrypto_stale_entry_cancel(
                        "ORD_1", "worker-1"
                    ),
                    lambda: sbc.verify_tokocrypto_stale_entry_cancel(
                        "ORD_1", "tok_valid_12345678"
                    ),
                    lambda: sbc.reclaim_tokocrypto_stale_entry_cancel(
                        "ORD_1", "worker-2"
                    ),
                    lambda: sbc.finalize_tokocrypto_stale_entry_cancel(
                        "ORD_1",
                        "tok_valid_12345678",
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                ):
                    with self.assertRaises(RuntimeError) as ctx:
                        call_fn()
                    self.assertIn(
                        "INVALID PRODUCTION SUPABASE CONFIGURATION",
                        str(ctx.exception),
                    )
        finally:
            sbc.get_client.cache_clear()

        # 3. _GuardedClient.rpc() RuntimeError propagates even if wrapper outer guard was patched
        guarded = sbc._GuardedClient(MagicMock())
        with patch.dict(os.environ, {"APP_ENV": "test", "TESTING": "true"}), patch(
            "services.supabase_client.get_client", return_value=guarded
        ):
            # Patch only the module-level check on the first call? No — _GuardedClient.rpc also calls
            # _assert_safe_write_environment; simulate guarded client raising RuntimeError directly:
            bad_client = MagicMock()
            bad_client.rpc.side_effect = RuntimeError(
                "🚨 CRITICAL PRODUCTION DATABASE WRITE BLOCKED"
            )
            with patch("services.supabase_client._assert_safe_write_environment"), patch(
                "services.supabase_client.get_client", return_value=bad_client
            ):
                for call_fn in (
                    lambda: sbc.transition_tokocrypto_phase_a_entry(
                        "ORD_1",
                        ["NEW"],
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                    lambda: sbc.claim_tokocrypto_stale_entry_cancel(
                        "ORD_1", "worker-1"
                    ),
                    lambda: sbc.verify_tokocrypto_stale_entry_cancel(
                        "ORD_1", "tok_valid_12345678"
                    ),
                    lambda: sbc.reclaim_tokocrypto_stale_entry_cancel(
                        "ORD_1", "worker-2"
                    ),
                    lambda: sbc.finalize_tokocrypto_stale_entry_cancel(
                        "ORD_1",
                        "tok_valid_12345678",
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                ):
                    with self.assertRaises(RuntimeError):
                        call_fn()

    def test_02_trade35_submitting_placeholders_and_stage2_exclusion_scope(
        self,
    ) -> None:
        """C1-06: Phase A blocks 926294631/884072419/SUBMITTING_%; Stage 2 stays scoped to 926294631."""
        mock_client = MagicMock()
        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            for blocked_oid, expected_reason in (
                ("926294631", "EXCLUDED_TRADE"),
                ("884072419", "EXCLUDED_TRADE"),
                ("SUBMITTING_9f2a1c4b", "UNCONFIRMED_SUBMISSION_PLACEHOLDER"),
                ("submitting_lowercase_1", "UNCONFIRMED_SUBMISSION_PLACEHOLDER"),
            ):
                for res in self._invoke_all_five_valid(blocked_oid):
                    self.assertEqual(res["status"], "INVALID_STATE")
                    self.assertEqual(res["reason"], expected_reason)

        mock_client.rpc.assert_not_called()

        # Stage 2 transition_tokocrypto_to_reconciliation_required blocks 926294631 without broadening Stage 2
        mock_client.table.return_value.update.return_value.eq.return_value.is_.return_value.eq.return_value.execute.return_value = MagicMock(
            data=[], count=0
        )
        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            r_stage2_35 = sbc.transition_tokocrypto_to_reconciliation_required(
                "926294631", expected_oco_state="OCO_NOT_ATTEMPTED"
            )
            self.assertEqual(r_stage2_35["status"], "ERROR")
            self.assertEqual(r_stage2_35["reason"], "EXCLUDED_TRADE")
            mock_client.table.assert_not_called()

            r_stage2_other = sbc.transition_tokocrypto_to_reconciliation_required(
                "884072419", expected_oco_state="OCO_NOT_ATTEMPTED"
            )
            self.assertEqual(r_stage2_other["status"], "STALE_STATE")
            mock_client.table.assert_called_once()

    def test_03_exact_decimal_serialization_and_pg_numeric_boundaries(self) -> None:
        """C1-01: Preserve 29-38+ digit exact NUMERICs, reject scale 11 / floats / bools / huge exponents."""
        # 1. 29-digit, 30-digit NUMERIC(30,10) max boundary, and 38-digit unconstrained NUMERIC preserved verbatim
        for exact_str in (
            "1234567890123456789.1234567891",  # 29 digits
            "12345678901234567890.1234567891",  # 30 digits
            "99999999999999999999.9999999999",  # max valid NUMERIC(30, 10) < 10^20
        ):
            dec, serialized, ok = sbc._normalize_phase_a_decimal(
                Decimal(exact_str),
                allow_zero=False,
                max_scale=10,
                max_exclusive=Decimal("100000000000000000000"),
            )
            self.assertTrue(ok, f"Expected valid NUMERIC(30,10) for {exact_str}")
            self.assertEqual(serialized, exact_str)
            self.assertEqual(Decimal(serialized), Decimal(exact_str))
            self.assertEqual(dec, Decimal(exact_str))

        # 38-digit unconstrained NUMERIC for executed_qty / executed_quote_idr
        q38 = "123456789012345678901234567890.12345678"
        dec_q38, ser_q38, ok_q38 = sbc._normalize_phase_a_decimal(
            Decimal(q38), allow_zero=True
        )
        self.assertTrue(ok_q38)
        self.assertEqual(ser_q38, q38)
        self.assertEqual(dec_q38, Decimal(q38))

        # 2. Scale 11 rejected EVEN when 28-digit default rounding would round it to scale 9
        for bad_price in (
            Decimal("100000000000000000.12345678901"),  # 29 digits, scale 11
            Decimal("100000.12345678901"),  # scale 11
            Decimal("99999999999999999999.99999999999"),  # < 10^20, scale 11
            Decimal("100000000000000000000"),  # == 10^20 (max_exclusive)
            Decimal("100000000000000000000.0000000001"),  # > 10^20
        ):
            _, _, ok = sbc._normalize_phase_a_decimal(
                bad_price,
                allow_zero=False,
                max_scale=10,
                max_exclusive=Decimal("100000000000000000000"),
            )
            self.assertFalse(ok, f"Expected rejection for {bad_price!r}")

        # 3. Trailing fractional zero removal never alters numeric value; zero & -0.0 normalized cleanly
        for raw_in, expected_str in (
            (Decimal("16000000000.1234567890"), "16000000000.123456789"),
            (Decimal("4200.00000"), "4200"),
            (Decimal("0.0005000"), "0.0005"),
            (Decimal("-0.0000"), "0"),
            ("-0.00", "0"),
            (0, "0"),
        ):
            dec_out, ser_out, ok_out = sbc._normalize_phase_a_decimal(
                raw_in, allow_zero=True
            )
            self.assertTrue(ok_out)
            self.assertEqual(ser_out, expected_str)
            self.assertEqual(Decimal(ser_out), Decimal(str(raw_in)))
            self.assertEqual(dec_out, Decimal(str(raw_in)))

        # Negative zero rejected when allow_zero=False
        self.assertFalse(
            sbc._normalize_phase_a_decimal(Decimal("-0.0"), allow_zero=False)[2]
        )

        # 4. PostgreSQL NUMERIC max digit boundaries (131,072 integer digits; 16,383 fractional digits)
        #    and huge exponent safety (1e200000 rejected in O(1) without string expansion)
        _, ser_max_int, ok_max_int = sbc._normalize_phase_a_decimal(
            Decimal("1e131071"), allow_zero=False
        )
        self.assertTrue(ok_max_int)
        self.assertEqual(len(ser_max_int), 131072)

        self.assertFalse(
            sbc._normalize_phase_a_decimal(Decimal("1e131072"), allow_zero=False)[2]
        )
        self.assertFalse(
            sbc._normalize_phase_a_decimal("1e200000", allow_zero=False)[2]
        )
        self.assertFalse(
            sbc._normalize_phase_a_decimal(Decimal("1e200000"), allow_zero=False)[2]
        )
        self.assertFalse(
            sbc._normalize_phase_a_decimal(1 << 500000, allow_zero=False)[2]
        )

        _, ser_max_frac, ok_max_frac = sbc._normalize_phase_a_decimal(
            Decimal("1e-16383"), allow_zero=False
        )
        self.assertTrue(ok_max_frac)
        self.assertEqual(len(ser_max_frac), 16385)  # "0." + 16382 zeros + "1"

        self.assertFalse(
            sbc._normalize_phase_a_decimal(Decimal("1e-16384"), allow_zero=False)[2]
        )
        self.assertFalse(
            sbc._normalize_phase_a_decimal("1e-20000", allow_zero=False)[2]
        )

        # 5. Binary floats and booleans strictly rejected across wrapper parameters
        mock_client = MagicMock()
        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            for bad_val in (0.25, 100000.0, float("nan"), float("inf"), True, False):
                r_qty = sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_FLT",
                    ["NEW"],
                    "PARTIALLY_FILLED",
                    executed_qty=bad_val,  # type: ignore[arg-type]
                    executed_quote_idr=Decimal("100000"),
                    entry_fill_price=Decimal("100000"),
                    step_size=Decimal("0.01"),
                )
                self.assertEqual(r_qty["status"], "ERROR")
                self.assertEqual(r_qty["reason"], "INVALID_EXEC_QTY")

                r_px = sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_FLT",
                    ["NEW"],
                    "PARTIALLY_FILLED",
                    executed_qty=Decimal("1"),
                    executed_quote_idr=Decimal("100000"),
                    entry_fill_price=bad_val,  # type: ignore[arg-type]
                    step_size=Decimal("0.01"),
                )
                self.assertEqual(r_px["status"], "ERROR")
                self.assertEqual(r_px["reason"], "INVALID_FILL_PRICE")

                r_step = sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_FLT",
                    ["NEW"],
                    "PARTIALLY_FILLED",
                    executed_qty=Decimal("1"),
                    executed_quote_idr=Decimal("100000"),
                    entry_fill_price=Decimal("100000"),
                    step_size=bad_val,  # type: ignore[arg-type]
                )
                self.assertEqual(r_step["status"], "ERROR")
                self.assertEqual(r_step["reason"], "INVALID_STEP_SIZE")

            # End-to-end 30-digit exact Decimal sent intact over RPC while preserving '' expected status
            mock_client.rpc.return_value.execute.return_value = MagicMock(
                data=[
                    {
                        "status": "UPDATED",
                        "entry_order_id": "ORD_DEC_30",
                        "previous_entry_status": "",
                        "current_entry_status": "FILLED",
                        "current_exit_status": "OPEN",
                        "current_oco_state": "OCO_NOT_ATTEMPTED",
                    }
                ]
            )
            res = sbc.transition_tokocrypto_phase_a_entry(
                "ORD_DEC_30",
                ["NEW", ""],
                "FILLED",
                target_exit_status="OPEN",
                target_oco_state="OCO_NOT_ATTEMPTED",
                executed_qty=Decimal("12345678901234567890.1234567891"),
                executed_quote_idr=Decimal("987654321098765432109876543210.55"),
                entry_fill_price=Decimal("12345678901234567890.1234567891"),
                entry_fill_time=1763500000123,
                step_size=Decimal("0.0000000001"),
                fee_verified=True,
            )
            self.assertEqual(res["status"], "UPDATED")
            _, sent = mock_client.rpc.call_args[0]
            self.assertEqual(sent["p_expected_entry_statuses"], ["NEW", ""])
            self.assertEqual(
                sent["p_executed_qty"], "12345678901234567890.1234567891"
            )
            self.assertEqual(
                sent["p_executed_quote_idr"], "987654321098765432109876543210.55"
            )
            self.assertEqual(
                sent["p_entry_fill_price"], "12345678901234567890.1234567891"
            )

    def test_04_timestamps_attestations_pairing_and_disallowed_triples(self) -> None:
        """C1-06: Enforce timestamp positivity (with SQL L1439 exception) & non-contradictory attestations."""
        mock_client = MagicMock()
        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            # 1. Contradictory attestations rejected
            for target_entry, target_exit, fee_ok, zero_ok in (
                ("FILLED", "OPEN", True, True),
                ("PARTIALLY_FILLED", "OPEN", False, True),
                ("CANCELED", "CANCELED", True, True),
                ("CANCELED", "CANCELED", True, False),
            ):
                r_att = sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_ATT",
                    ["NEW"],
                    target_entry,
                    target_exit_status=target_exit,
                    target_oco_state="OCO_NOT_ATTEMPTED"
                    if target_entry == "FILLED"
                    else None,
                    step_size=Decimal("0.1"),
                    executed_qty=Decimal("1")
                    if target_entry != "CANCELED"
                    else Decimal("0"),
                    executed_quote_idr=Decimal("100")
                    if target_entry != "CANCELED"
                    else Decimal("0"),
                    entry_fill_price=Decimal("100")
                    if target_entry != "CANCELED"
                    else None,
                    entry_fill_time=1763500000000
                    if target_entry == "FILLED"
                    else None,
                    fee_verified=fee_ok,
                    exchange_verified_zero_fill=zero_ok,
                )
                self.assertEqual(r_att["status"], "INVALID_STATE")
                self.assertEqual(r_att["reason"], "CONTRADICTORY_ATTESTATIONS")

            # 2. Non-null timestamps rejected on CANCELED, REJECTED, EXPIRED
            for term_state in ("CANCELED", "REJECTED", "EXPIRED"):
                for ts_val in (1763500000000, 0):
                    r_ts = sbc.transition_tokocrypto_phase_a_entry(
                        "ORD_TS",
                        ["NEW"],
                        term_state,
                        target_exit_status=term_state,
                        entry_fill_time=ts_val,
                        exchange_verified_zero_fill=True,
                    )
                    self.assertEqual(r_ts["status"], "INVALID_STATE")
                    self.assertEqual(r_ts["reason"], "TERMINAL_ZERO_FILL_BLOCKED")

            # 3. Non-positive timestamps rejected on PARTIALLY_FILLED & RECONCILIATION_REQUIRED
            for bad_ts in (0, -1, -999999):
                r_pf_ts = sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_TS",
                    ["NEW"],
                    "PARTIALLY_FILLED",
                    executed_qty=Decimal("1"),
                    executed_quote_idr=Decimal("100"),
                    entry_fill_price=Decimal("100"),
                    entry_fill_time=bad_ts,
                    step_size=Decimal("0.1"),
                )
                self.assertEqual(r_pf_ts["status"], "ERROR")
                self.assertEqual(r_pf_ts["reason"], "INVALID_FILL_TIME")

                r_rec_ts = sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_TS",
                    ["NEW"],
                    "RECONCILIATION_REQUIRED",
                    target_exit_status="OPEN",
                    target_oco_state="RECONCILIATION_REQUIRED",
                    executed_qty=Decimal("1"),
                    executed_quote_idr=Decimal("100"),
                    entry_fill_price=Decimal("100"),
                    entry_fill_time=bad_ts,
                )
                self.assertEqual(r_rec_ts["status"], "ERROR")
                self.assertEqual(r_rec_ts["reason"], "INVALID_FILL_TIME")

            # Negative timestamp rejected even on FILLED + RECONCILIATION_REQUIRED
            r_neg_frec = sbc.transition_tokocrypto_phase_a_entry(
                "ORD_TS",
                ["NEW"],
                "FILLED",
                target_exit_status="OPEN",
                target_oco_state="RECONCILIATION_REQUIRED",
                executed_qty=Decimal("1"),
                executed_quote_idr=Decimal("100"),
                entry_fill_price=Decimal("100"),
                entry_fill_time=-1,
                step_size=Decimal("0.1"),
            )
            self.assertEqual(r_neg_frec["status"], "ERROR")
            self.assertEqual(r_neg_frec["reason"], "INVALID_FILL_TIME")

            # Zero timestamp on FILLED + OCO_NOT_ATTEMPTED -> OCO_HANDOFF_UNVERIFIED (matches SQL L1081)
            r_zero_oco = sbc.transition_tokocrypto_phase_a_entry(
                "ORD_TS",
                ["NEW"],
                "FILLED",
                target_exit_status="OPEN",
                target_oco_state="OCO_NOT_ATTEMPTED",
                executed_qty=Decimal("1"),
                executed_quote_idr=Decimal("100"),
                entry_fill_price=Decimal("100"),
                entry_fill_time=0,
                step_size=Decimal("0.1"),
                fee_verified=True,
            )
            self.assertEqual(r_zero_oco["status"], "INVALID_STATE")
            self.assertEqual(r_zero_oco["reason"], "OCO_HANDOFF_UNVERIFIED")

            # Positive fill_time with executed_qty == 0 rejected
            r_pos_ts_zero_qty = sbc.transition_tokocrypto_phase_a_entry(
                "ORD_TS",
                ["NEW"],
                "RECONCILIATION_REQUIRED",
                target_exit_status="OPEN",
                target_oco_state="RECONCILIATION_REQUIRED",
                executed_qty=Decimal("0"),
                executed_quote_idr=Decimal("0"),
                entry_fill_time=1763500000000,
            )
            self.assertEqual(r_pos_ts_zero_qty["status"], "INVALID_STATE")
            self.assertEqual(
                r_pos_ts_zero_qty["reason"], "FILL_TIME_REQUIRES_POSITIVE_EXEC_QTY"
            )

        mock_client.rpc.assert_not_called()

        # 4. Explicit SQL normalization exception (SQL L1439, L2381): entry_fill_time=0 on FILLED + RECONCILIATION_REQUIRED
        mock_client.rpc.return_value.execute.return_value = MagicMock(
            data={
                "status": "UPDATED",
                "entry_order_id": "ORD_SQL_EXC",
                "current_entry_status": "FILLED",
                "current_exit_status": "OPEN",
                "current_oco_state": "RECONCILIATION_REQUIRED",
            }
        )
        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            r_sql_exc = sbc.transition_tokocrypto_phase_a_entry(
                "ORD_SQL_EXC",
                ["NEW"],
                "FILLED",
                target_exit_status="OPEN",
                target_oco_state="RECONCILIATION_REQUIRED",
                executed_qty=Decimal("1"),
                executed_quote_idr=Decimal("100"),
                entry_fill_price=Decimal("100"),
                entry_fill_time=0,
                step_size=Decimal("0.1"),
            )
        self.assertEqual(r_sql_exc["status"], "UPDATED")
        mock_client.rpc.assert_called_once()

    def test_05_ambiguous_postgrest_gateway_errors_across_all_five_wrappers(
        self,
    ) -> None:
        """C1-02: Gateway 502/503/504/520/522/524 & PGRST000-002 -> UNKNOWN (1 call); 57014 -> ERROR."""
        ambiguous_exceptions = [
            TimeoutError("read timed out"),
            OSError("Connection reset by peer"),
            APIError(
                {
                    "message": "JSON could not be generated",
                    "code": 502,
                    "details": "502 Bad Gateway",
                }
            ),
            APIError(
                {
                    "message": "JSON could not be generated",
                    "code": 503,
                    "details": "503 Service Unavailable",
                }
            ),
            APIError(
                {
                    "message": "JSON could not be generated",
                    "code": 504,
                    "details": "504 Gateway Time-out",
                }
            ),
            APIError({"message": "Cloudflare error", "code": 520}),
            APIError({"message": "Connection timed out", "code": 522}),
            APIError({"message": "A timeout occurred", "code": 524}),
            APIError({"message": "Database connection error", "code": "PGRST000"}),
            APIError({"message": "Internal connection error", "code": "PGRST001"}),
            APIError({"message": "Schema cache DB unreachable", "code": "PGRST002"}),
            APIError({"message": "JSON could not be generated", "code": 200}),
        ]

        deterministic_exceptions = [
            APIError(
                {
                    "message": "canceling statement due to statement timeout",
                    "code": "57014",
                }
            ),
            APIError(
                {
                    "message": "OWNERSHIP_CONTRACT_VIOLATION: immutable",
                    "code": "P0001",
                }
            ),
            APIError(
                {
                    "message": "Could not find the function in schema cache",
                    "code": "PGRST202",
                }
            ),
            APIError({"message": "Bad Request", "code": 400}),
            ValueError("local serialization error"),
        ]

        mock_client = MagicMock()
        with contextlib.redirect_stdout(io.StringIO()), patch(
            "services.supabase_client._assert_safe_write_environment"
        ), patch("services.supabase_client.get_client", return_value=mock_client):
            for amb_exc in ambiguous_exceptions:
                mock_client.rpc.reset_mock()
                mock_client.rpc.return_value.execute.side_effect = amb_exc
                results = self._invoke_all_five_valid("ORD_GW_AMB")
                self.assertEqual(mock_client.rpc.call_count, 5)
                for res in results:
                    self.assertEqual(
                        res["status"],
                        "UNKNOWN",
                        f"Expected UNKNOWN for {amb_exc!r}, got {res}",
                    )

            for det_exc in deterministic_exceptions:
                mock_client.rpc.reset_mock()
                mock_client.rpc.return_value.execute.side_effect = det_exc
                results = self._invoke_all_five_valid("ORD_GW_DET")
                self.assertEqual(mock_client.rpc.call_count, 5)
                for res in results:
                    self.assertEqual(
                        res["status"],
                        "ERROR",
                        f"Expected ERROR for {det_exc!r}, got {res}",
                    )

    def test_06_strict_response_fencing_malformed_unknown_and_contradictory_payloads(
        self,
    ) -> None:
        """C1-04 & C1-07: Malformed, wrong-order-ID, unknown-status, and contradictory payloads -> UNKNOWN."""
        mock_client = MagicMock()

        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            # 1. Malformed payloads & unknown/empty statuses across all 5 wrappers
            for bad_data in (
                None,
                [],
                [{"status": "UPDATED"}, {"status": "UPDATED"}],
                "raw_str",
                42,
                {"status": ""},
                {"status": None},
                {"status": "UNEXPECTED_SERVER_STATUS"},
            ):
                mock_client.rpc.return_value.execute.return_value = MagicMock(
                    data=bad_data
                )
                for res in self._invoke_all_five_valid("ORD_MAL"):
                    self.assertEqual(res["status"], "UNKNOWN")

            # 2. Wrong echoed entry_order_id across ALL success statuses -> UNKNOWN
            wrong_oid_cases = [
                (
                    lambda: sbc.transition_tokocrypto_phase_a_entry(
                        "ORD_A",
                        ["NEW"],
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                    {
                        "status": "UPDATED",
                        "entry_order_id": "ORD_B",
                        "current_entry_status": "CANCELED",
                        "current_exit_status": "CANCELED",
                        "current_oco_state": None,
                    },
                ),
                (
                    lambda: sbc.transition_tokocrypto_phase_a_entry(
                        "ORD_A",
                        ["NEW"],
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                    {
                        "status": "ALREADY_APPLIED",
                        "entry_order_id": "ORD_B",
                        "current_entry_status": "CANCELED",
                        "current_exit_status": "CANCELED",
                        "current_oco_state": None,
                    },
                ),
                (
                    lambda: sbc.transition_tokocrypto_phase_a_entry(
                        "ORD_A",
                        ["NEW"],
                        "RECONCILIATION_REQUIRED",
                        target_exit_status="OPEN",
                        target_oco_state="RECONCILIATION_REQUIRED",
                    ),
                    {
                        "status": "RECONCILIATION_EVIDENCE_UPDATED",
                        "entry_order_id": "ORD_B",
                    },
                ),
                (
                    lambda: sbc.claim_tokocrypto_stale_entry_cancel(
                        "ORD_A", "worker-1"
                    ),
                    {
                        "status": "CLAIMED",
                        "entry_order_id": "ORD_B",
                        "current_entry_status": "ENTRY_CANCEL_PENDING",
                        "owner": "worker-1",
                        "expires_at": "2026-11-27T07:01:00+00:00",
                        "cancel_token": "tok_valid_12345678",
                    },
                ),
                (
                    lambda: sbc.verify_tokocrypto_stale_entry_cancel(
                        "ORD_A", "tok_valid_12345678"
                    ),
                    {
                        "status": "VALID",
                        "valid": True,
                        "entry_order_id": "ORD_B",
                        "remaining_sec": 30,
                    },
                ),
                (
                    lambda: sbc.reclaim_tokocrypto_stale_entry_cancel(
                        "ORD_A", "worker-2"
                    ),
                    {
                        "status": "RECLAIMED",
                        "entry_order_id": "ORD_B",
                        "owner": "worker-2",
                        "expires_at": "2026-11-27T07:02:00+00:00",
                        "reclaim_count": 1,
                        "cancel_token": "tok_valid_87654321",
                    },
                ),
                (
                    lambda: sbc.finalize_tokocrypto_stale_entry_cancel(
                        "ORD_A",
                        "tok_valid_12345678",
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                    {
                        "status": "FINALIZED",
                        "entry_order_id": "ORD_B",
                        "current_entry_status": "CANCELED",
                        "current_exit_status": "CANCELED",
                        "current_oco_state": None,
                    },
                ),
            ]
            for fn_call, payload in wrong_oid_cases:
                mock_client.rpc.return_value.execute.return_value = MagicMock(
                    data=payload
                )
                self.assertEqual(fn_call()["status"], "UNKNOWN")

            # 3. Contradictory UPDATED / ALREADY_APPLIED / RECONCILIATION_EVIDENCE_UPDATED payloads -> UNKNOWN
            for bad_transition_payload in (
                # UPDATED with wrong current_oco_state (RECONCILIATION_REQUIRED instead of OCO_NOT_ATTEMPTED)
                {
                    "status": "UPDATED",
                    "entry_order_id": "ORD_T",
                    "current_entry_status": "FILLED",
                    "current_exit_status": "OPEN",
                    "current_oco_state": "RECONCILIATION_REQUIRED",
                },
                # UPDATED missing current_exit_status
                {
                    "status": "UPDATED",
                    "entry_order_id": "ORD_T",
                    "current_entry_status": "FILLED",
                    "current_oco_state": "OCO_NOT_ATTEMPTED",
                },
                # ALREADY_APPLIED still in NEW instead of FILLED
                {
                    "status": "ALREADY_APPLIED",
                    "entry_order_id": "ORD_T",
                    "current_entry_status": "NEW",
                    "current_exit_status": "OPEN",
                    "current_oco_state": "",
                },
                # RECONCILIATION_EVIDENCE_UPDATED returned when caller requested FILLED
                {
                    "status": "RECONCILIATION_EVIDENCE_UPDATED",
                    "entry_order_id": "ORD_T",
                },
            ):
                mock_client.rpc.return_value.execute.return_value = MagicMock(
                    data=bad_transition_payload
                )
                r_bad_t = sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_T",
                    ["NEW"],
                    "FILLED",
                    target_exit_status="OPEN",
                    target_oco_state="OCO_NOT_ATTEMPTED",
                    executed_qty=Decimal("1"),
                    executed_quote_idr=Decimal("100000"),
                    entry_fill_price=Decimal("100000"),
                    entry_fill_time=1763500000000,
                    step_size=Decimal("0.1"),
                    fee_verified=True,
                )
                self.assertEqual(r_bad_t["status"], "UNKNOWN")

            # Matching ALREADY_APPLIED and RECONCILIATION_EVIDENCE_UPDATED succeed
            mock_client.rpc.return_value.execute.return_value = MagicMock(
                data={
                    "status": "ALREADY_APPLIED",
                    "entry_order_id": "ORD_T",
                    "current_entry_status": "FILLED",
                    "current_exit_status": "OPEN",
                    "current_oco_state": "OCO_NOT_ATTEMPTED",
                }
            )
            self.assertEqual(
                sbc.transition_tokocrypto_phase_a_entry(
                    "ORD_T",
                    ["NEW"],
                    "FILLED",
                    target_exit_status="OPEN",
                    target_oco_state="OCO_NOT_ATTEMPTED",
                    executed_qty=Decimal("1"),
                    executed_quote_idr=Decimal("100000"),
                    entry_fill_price=Decimal("100000"),
                    entry_fill_time=1763500000000,
                    step_size=Decimal("0.1"),
                    fee_verified=True,
                )["status"],
                "ALREADY_APPLIED",
            )

            # 4. Claim / Reclaim / Verify / Finalize strict field validation
            for bad_claim in (
                # Wrong owner
                {
                    "status": "CLAIMED",
                    "entry_order_id": "ORD_C",
                    "current_entry_status": "ENTRY_CANCEL_PENDING",
                    "owner": "wrong-worker",
                    "expires_at": "2026-11-27T07:01:00+00:00",
                    "cancel_token": "tok_valid_12345678",
                },
                # Invalid / empty / date-only / timezone-naive expires_at
                {
                    "status": "CLAIMED",
                    "entry_order_id": "ORD_C",
                    "current_entry_status": "ENTRY_CANCEL_PENDING",
                    "owner": "worker-1",
                    "expires_at": "not-an-iso-date",
                    "cancel_token": "tok_valid_12345678",
                },
                {
                    "status": "CLAIMED",
                    "entry_order_id": "ORD_C",
                    "current_entry_status": "ENTRY_CANCEL_PENDING",
                    "owner": "worker-1",
                    "expires_at": "2026-11-27",
                    "cancel_token": "tok_valid_12345678",
                },
                {
                    "status": "CLAIMED",
                    "entry_order_id": "ORD_C",
                    "current_entry_status": "ENTRY_CANCEL_PENDING",
                    "owner": "worker-1",
                    "expires_at": "2026-11-27T07:01:00",
                    "cancel_token": "tok_valid_12345678",
                },
            ):
                mock_client.rpc.return_value.execute.return_value = MagicMock(
                    data=bad_claim
                )
                r_c = sbc.claim_tokocrypto_stale_entry_cancel("ORD_C", "worker-1")
                self.assertEqual(r_c["status"], "UNKNOWN")
                self.assertNotIn("cancel_token", r_c)

            for bad_reclaim in (
                # Wrong owner
                {
                    "status": "RECLAIMED",
                    "entry_order_id": "ORD_C",
                    "owner": "wrong-worker",
                    "expires_at": "2026-11-27T07:02:00+00:00",
                    "reclaim_count": 1,
                    "cancel_token": "tok_valid_87654321",
                },
                # reclaim_count == 0
                {
                    "status": "RECLAIMED",
                    "entry_order_id": "ORD_C",
                    "owner": "worker-2",
                    "expires_at": "2026-11-27T07:02:00+00:00",
                    "reclaim_count": 0,
                    "cancel_token": "tok_valid_87654321",
                },
                # reclaim_count as boolean True
                {
                    "status": "RECLAIMED",
                    "entry_order_id": "ORD_C",
                    "owner": "worker-2",
                    "expires_at": "2026-11-27T07:02:00+00:00",
                    "reclaim_count": True,
                    "cancel_token": "tok_valid_87654321",
                },
            ):
                mock_client.rpc.return_value.execute.return_value = MagicMock(
                    data=bad_reclaim
                )
                r_rc = sbc.reclaim_tokocrypto_stale_entry_cancel("ORD_C", "worker-2")
                self.assertEqual(r_rc["status"], "UNKNOWN")
                self.assertNotIn("cancel_token", r_rc)

            for bad_verify in (
                # Truthy string "true" instead of bool True
                {
                    "status": "VALID",
                    "valid": "true",
                    "entry_order_id": "ORD_C",
                    "remaining_sec": 30,
                },
                # Non-numeric remaining_sec
                {
                    "status": "VALID",
                    "valid": True,
                    "entry_order_id": "ORD_C",
                    "remaining_sec": "abc",
                },
                # Boolean remaining_sec
                {
                    "status": "VALID",
                    "valid": True,
                    "entry_order_id": "ORD_C",
                    "remaining_sec": True,
                },
                # Below min_remaining_sec
                {
                    "status": "VALID",
                    "valid": True,
                    "entry_order_id": "ORD_C",
                    "remaining_sec": 14.9,
                    "expires_at": "2026-11-27T07:01:00+00:00",
                },
                # Missing or timezone-naive expires_at on VALID
                {
                    "status": "VALID",
                    "valid": True,
                    "entry_order_id": "ORD_C",
                    "remaining_sec": 30,
                },
                {
                    "status": "VALID",
                    "valid": True,
                    "entry_order_id": "ORD_C",
                    "remaining_sec": 30,
                    "expires_at": "2026-11-27T07:01:00",
                },
            ):
                mock_client.rpc.return_value.execute.return_value = MagicMock(
                    data=bad_verify
                )
                self.assertEqual(
                    sbc.verify_tokocrypto_stale_entry_cancel(
                        "ORD_C", "tok_valid_12345678", min_remaining_sec=15
                    )["status"],
                    "UNKNOWN",
                )

            # PostgreSQL TIMESTAMPTZ space-separated +00 format succeeds on VALID
            mock_client.rpc.return_value.execute.return_value = MagicMock(
                data={
                    "status": "VALID",
                    "valid": True,
                    "entry_order_id": "ORD_C",
                    "remaining_sec": "25.75",
                    "expires_at": "2026-11-27 07:01:00.123456+00",
                }
            )
            self.assertEqual(
                sbc.verify_tokocrypto_stale_entry_cancel(
                    "ORD_C", "tok_valid_12345678", min_remaining_sec=15
                )["status"],
                "VALID",
            )

            # Finalize contradictory exit/oco state -> UNKNOWN
            mock_client.rpc.return_value.execute.return_value = MagicMock(
                data={
                    "status": "FINALIZED",
                    "entry_order_id": "ORD_C",
                    "current_entry_status": "CANCELED",
                    "current_exit_status": "OPEN",
                    "current_oco_state": "OCO_NOT_ATTEMPTED",
                }
            )
            self.assertEqual(
                sbc.finalize_tokocrypto_stale_entry_cancel(
                    "ORD_C",
                    "tok_valid_12345678",
                    "CANCELED",
                    target_exit_status="CANCELED",
                    exchange_verified_zero_fill=True,
                )["status"],
                "UNKNOWN",
            )

    def test_07_adversarial_cancel_token_redaction_every_error_and_non_claim_path(
        self,
    ) -> None:
        """C1-05: Secret cancel token never appears in output, reason, or console logs."""
        secret = "sec_tok_99887766_NEVER_LEAK"
        mock_client = MagicMock()
        log_buf = io.StringIO()

        with contextlib.redirect_stdout(log_buf), patch(
            "services.supabase_client._assert_safe_write_environment"
        ), patch("services.supabase_client.get_client", return_value=mock_client):
            # 1. Malformed multi-row response embedding secret token
            mock_client.rpc.return_value.execute.return_value = MagicMock(
                data=[
                    {"status": "CLAIMED", "cancel_token": secret},
                    {"status": "CLAIMED", "entry_cancel_token": secret},
                ]
            )
            for res in (
                sbc.claim_tokocrypto_stale_entry_cancel("ORD_SEC", "worker-1"),
                sbc.verify_tokocrypto_stale_entry_cancel("ORD_SEC", secret),
                sbc.reclaim_tokocrypto_stale_entry_cancel("ORD_SEC", "worker-2"),
                sbc.finalize_tokocrypto_stale_entry_cancel(
                    "ORD_SEC",
                    secret,
                    "CANCELED",
                    target_exit_status="CANCELED",
                    exchange_verified_zero_fill=True,
                ),
            ):
                self.assertEqual(res["status"], "UNKNOWN")
                self.assertNotIn(secret, json.dumps(res))

            # 2. API exception echoing p_cancel_token / secret
            mock_client.rpc.return_value.execute.side_effect = APIError(
                {
                    "message": f"Upstream failed for p_cancel_token={secret}",
                    "code": 504,
                    "details": f"raw token {secret}",
                }
            )
            r_ver_exc = sbc.verify_tokocrypto_stale_entry_cancel("ORD_SEC", secret)
            r_fin_exc = sbc.finalize_tokocrypto_stale_entry_cancel(
                "ORD_SEC",
                secret,
                "CANCELED",
                target_exit_status="CANCELED",
                exchange_verified_zero_fill=True,
            )
            self.assertEqual(r_ver_exc["status"], "UNKNOWN")
            self.assertEqual(r_fin_exc["status"], "UNKNOWN")
            self.assertNotIn(secret, json.dumps(r_ver_exc))
            self.assertNotIn(secret, json.dumps(r_fin_exc))
            mock_client.rpc.return_value.execute.side_effect = None

            # 3. Unknown status, STALE_OWNER, LEASE_EXPIRED, ALREADY_CLAIMED, LEASE_ACTIVE
            non_claim_cases = [
                (
                    lambda: sbc.verify_tokocrypto_stale_entry_cancel("ORD_SEC", secret),
                    {
                        "status": "UNKNOWN_SERVER_CODE",
                        "entry_order_id": "ORD_SEC",
                        "cancel_token": secret,
                        "nested": {"entry_cancel_token": secret},
                        "detail": f"cancel_token='{secret}'",
                    },
                    "UNKNOWN",
                ),
                (
                    lambda: sbc.verify_tokocrypto_stale_entry_cancel("ORD_SEC", secret),
                    {
                        "status": "STALE_OWNER",
                        "entry_order_id": "ORD_SEC",
                        "cancel_token": secret,
                        "entry_cancel_token": secret,
                        "reason": f"mismatch against {secret}",
                    },
                    "STALE_OWNER",
                ),
                (
                    lambda: sbc.verify_tokocrypto_stale_entry_cancel("ORD_SEC", secret),
                    {
                        "status": "LEASE_EXPIRED",
                        "entry_order_id": "ORD_SEC",
                        "cancel_token": secret,
                        "reason": f"expired token {secret}",
                    },
                    "LEASE_EXPIRED",
                ),
                (
                    lambda: sbc.finalize_tokocrypto_stale_entry_cancel(
                        "ORD_SEC",
                        secret,
                        "CANCELED",
                        target_exit_status="CANCELED",
                        exchange_verified_zero_fill=True,
                    ),
                    {
                        "status": "STALE_OWNER",
                        "entry_order_id": "ORD_SEC",
                        "cancel_token": secret,
                        "reason": f"stale token {secret}",
                    },
                    "STALE_OWNER",
                ),
                (
                    lambda: sbc.claim_tokocrypto_stale_entry_cancel(
                        "ORD_SEC", "worker-1"
                    ),
                    {
                        "status": "ALREADY_CLAIMED",
                        "entry_order_id": "ORD_SEC",
                        "cancel_token": secret,
                        "entry_cancel_token": secret,
                    },
                    "ALREADY_CLAIMED",
                ),
                (
                    lambda: sbc.reclaim_tokocrypto_stale_entry_cancel(
                        "ORD_SEC", "worker-2"
                    ),
                    {
                        "status": "LEASE_ACTIVE",
                        "entry_order_id": "ORD_SEC",
                        "cancel_token": secret,
                        "entry_cancel_token": secret,
                    },
                    "LEASE_ACTIVE",
                ),
            ]
            for fn_call, raw_payload, exp_status in non_claim_cases:
                mock_client.rpc.return_value.execute.return_value = MagicMock(
                    data=raw_payload
                )
                out = fn_call()
                self.assertEqual(out["status"], exp_status)
                self.assertNotIn(secret, json.dumps(out))

        self.assertNotIn(secret, log_buf.getvalue())

    def test_08_reconciliation_cas_strips_forbidden_and_preserves_legitimate_metadata(
        self,
    ) -> None:
        """C1-07: Strip all 22 forbidden keys while preserving raw_exit_detail, exit_reason, exit_status, updated_at."""
        captured_payloads: list[dict] = []
        mock_client = MagicMock()

        def _capture_update(payload: dict):
            captured_payloads.append(dict(payload))
            builder = MagicMock()
            builder.eq.return_value.is_.return_value.eq.return_value.execute.return_value = MagicMock(
                data=[
                    {
                        "entry_order_id": "ORD_REC_1",
                        "oco_state": "RECONCILIATION_REQUIRED",
                    }
                ],
                count=1,
            )
            return builder

        mock_client.table.return_value.update.side_effect = _capture_update

        extra_in: dict[str, object] = {
            "raw_entry_order": {"note": "commission_unverified"},
            "raw_exit_detail": {"oco_check": "missing_legs"},
            "exit_reason": "OCO_RECONCILIATION_HOLD",
            "exit_status": "OPEN",
            "updated_at": "2026-11-27T08:00:00+00:00",
        }
        for forbidden_key in sbc._FORBIDDEN_CLAIM_METADATA_FIELDS:
            extra_in[forbidden_key] = "FORGED_VALUE"

        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client", return_value=mock_client
        ):
            res = sbc.transition_tokocrypto_to_reconciliation_required(
                "ORD_REC_1",
                expected_oco_state="OCO_NOT_ATTEMPTED",
                extra_fields=extra_in,
            )

        self.assertEqual(res["status"], "UPDATED")
        self.assertEqual(len(captured_payloads), 1)
        sent = captured_payloads[0]
        self.assertEqual(sent["oco_state"], "RECONCILIATION_REQUIRED")
        self.assertEqual(sent["raw_entry_order"], {"note": "commission_unverified"})
        self.assertEqual(sent["raw_exit_detail"], {"oco_check": "missing_legs"})
        self.assertEqual(sent["exit_reason"], "OCO_RECONCILIATION_HOLD")
        self.assertEqual(sent["exit_status"], "OPEN")
        self.assertEqual(sent["updated_at"], "2026-11-27T08:00:00+00:00")
        for forbidden_key in sbc._FORBIDDEN_CLAIM_METADATA_FIELDS:
            self.assertNotIn(forbidden_key, sent)


if __name__ == "__main__":
    unittest.main()
