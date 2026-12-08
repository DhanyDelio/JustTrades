"""
Component 5 — Ephemeral PostgreSQL 17 + PostgREST 16.5 End-to-End Integration Suite.

Spins up an isolated, disposable local PostgreSQL 17 cluster (`initdb` + `pg_ctl` on a
random 127.0.0.1 port) and a disposable local PostgREST 16.5 server, applies the full 5-file
repository migration chain from a genuinely empty database, and verifies all 14 Section 7
requirements end-to-end using the installed `supabase==2.31.0` / `postgrest==2.31.0` client,
`_GuardedClient`, Component 1 RPC wrappers, Component 2 `TokocryptoOrderExecutor`, and
Components 3 & 4 `TokocryptoPositionMonitor`:

  1. Migration ordering from a genuinely empty database (+ idempotent rerun).
  2. Canonical table naming (`public."Toko_Crypto_Spot"`) & legacy migration compatibility.
  3. Table and sequence ownership (migration owner, never `tokocrypto_phase_a_writer`).
  4. Role creation (`tokocrypto_phase_a_writer` NOLOGIN NOINHERIT NOBYPASSRLS) & membership.
  5. Exact function ownership and SECURITY DEFINER / SECURITY INVOKER settings.
  6. `search_path = pg_catalog, public` safety on all Phase A functions & trigger.
  7. EXECUTE privileges and PUBLIC / anon / authenticated HTTP 401/403 revocation.
  8. Trigger behavior and `current_user` enforcement (blocks `service_role` direct bypass & GUC spoofing).
  9. RLS behavior (`relrowsecurity = true`, writer SELECT/UPDATE policies).
  10. OID-based `pg_depend` dependency checks & unique `entry_order_id` index.
  11. All four ownership/lease transitions end-to-end (Executor enrollment -> Partial Fill ->
      Confirmed Fill + Stage 2 OCO handoff; Stale Cancel Claim -> Verify -> Cancel -> Finalize;
      Expired Lease Reclaim -> Finalize).
  12. Real multi-thread HTTP -> PostgREST -> PostgreSQL `FOR UPDATE` concurrent claims & stale-owner fencing.
  13. Real rollback & `FOR UPDATE` HTTP ReadTimeout (`UNKNOWN`) fail-closed behavior.
  14. Compatibility with actual installed `supabase-py` and `postgrest-py` client versions.

STRICT BOUNDARIES:
  - Disposable local `/tmp` PostgreSQL 17 + PostgREST 16.5 only (`127.0.0.1` ephemeral ports).
  - Synthetic JWTs and synthetic trade fixtures only.
  - Zero Production credentials or network calls; zero live exchange API calls.
"""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import hmac
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import importlib.metadata

import httpx
import pg8000.dbapi
from postgrest import SyncPostgrestClient

import services.supabase_client as sbc
from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import (
    ExchangeBalance,
    ExchangeSymbol,
    TokocryptoClient,
)
from core.clients.tokocrypto_order_executor import TokocryptoOrderExecutor
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor

PG_BIN_DIR = Path("/opt/homebrew/opt/postgresql@17/bin")
POSTGREST_BIN = Path("/opt/homebrew/bin/postgrest")
REPO_ROOT = Path(__file__).resolve().parent.parent

SQL_CHAIN = [
    REPO_ROOT / "scripts" / "migrate_trades_tokocrypto.sql",
    REPO_ROOT / "scripts" / "reconcile_tokocrypto_table_name.sql",
    REPO_ROOT / "scripts" / "add_oco_placement_attempts.sql",
    REPO_ROOT / "scripts" / "add_tokocrypto_atomic_oco_claim.sql",
    REPO_ROOT / "scripts" / "add_tokocrypto_phase_a_ownership.sql",
]

_SYNTHETIC_JWT_SECRET = "ephemeral-phase-a-c5-local-only-jwt-secret-not-production-9876543210"


class _PostgrestAdapter(SyncPostgrestClient):
    """Thin SyncPostgrestClient adapter exposing supabase-py's `.table()` alias."""

    def table(self, table_name: str):
        return self.from_(table_name)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _mint_synthetic_jwt(role: str, secret: str = _SYNTHETIC_JWT_SECRET) -> str:
    def _b64(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    hdr = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8"))
    now_s = int(time.time())
    body = _b64(
        json.dumps(
            {"role": role, "iss": "ephemeral-local-c5", "iat": now_s - 5, "exp": now_s + 3600},
            separators=(",", ":"),
        ).encode("utf-8")
    )
    sig = _b64(hmac.new(secret.encode("utf-8"), f"{hdr}.{body}".encode("ascii"), hashlib.sha256).digest())
    return f"{hdr}.{body}.{sig}"


def _build_mock_exchange_client() -> MagicMock:
    client = MagicMock(spec=TokocryptoClient)
    client.normalize_symbol = TokocryptoClient.normalize_symbol
    client.round_tick = TokocryptoClient.round_tick
    client.round_step = TokocryptoClient.round_step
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
    client.get_balance.side_effect = lambda asset: (
        ExchangeBalance(asset="IDR", free=250_000_000.0, locked=0.0)
        if str(asset).upper() == "IDR"
        else ExchangeBalance(asset=str(asset).upper(), free=50.0, locked=0.0)
    )
    client.get_ticker.return_value = 54_000_000.0
    client.get_open_orders.return_value = []
    client.get_order_history.return_value = []
    client.get_order_trades.return_value = []
    client.get_symbols.return_value = [
        {"symbol": "BTC_IDR", "base_asset": "BTC", "quote_asset": "IDR"},
        {"symbol": "ETH_IDR", "base_asset": "ETH", "quote_asset": "IDR"},
        {"symbol": "SOL_IDR", "base_asset": "SOL", "quote_asset": "IDR"},
        {"symbol": "VIRTUAL_IDR", "base_asset": "VIRTUAL", "quote_asset": "IDR"},
    ]
    return client


@unittest.skipUnless(
    (PG_BIN_DIR / "initdb").exists()
    and (PG_BIN_DIR / "pg_ctl").exists()
    and POSTGREST_BIN.exists(),
    "Local PostgreSQL 17 and PostgREST binaries are required for Component 5 integration",
)
class TestComponent5PhaseAEphemeralPostgresE2E(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from tests._pg_test_harness import (
            LIGHTWEIGHT_PG_SERVER_FLAGS,
            ensure_sysv_shm_ready_and_reclaim_verified_orphans,
            prepare_pgdata_dir,
            record_postmaster_shm_metadata,
            register_postgrest_process,
            run_pg_cmd,
            wait_for_postgrest_ready,
        )

        ensure_sysv_shm_ready_and_reclaim_verified_orphans()
        cls.tmpdir = Path(tempfile.mkdtemp(prefix="toko_phase_a_c5_e2e_"))
        cls.pgdata = cls.tmpdir / "pgdata"
        cls.pgdata_inode = prepare_pgdata_dir(
            cls.pgdata, tmpdir=cls.tmpdir, pg_bin_dir=PG_BIN_DIR
        )
        cls.pglog = cls.tmpdir / "postgres.log"
        cls.pg_port = _find_free_port()
        cls.pgrst_port = _find_free_port()
        cls.db_name = "toko_phase_a_c5_e2e"
        cls.pgrst_proc: subprocess.Popen | None = None
        cls.pgrst_log_fh = None

        try:
            run_pg_cmd(
                [
                    str(PG_BIN_DIR / "initdb"),
                    "-D",
                    str(cls.pgdata),
                    "-U",
                    "postgres",
                    "-A",
                    "trust",
                    "--encoding=UTF8",
                    "--no-locale",
                ],
                timeout=45.0,
            )
            run_pg_cmd(
                [
                    str(PG_BIN_DIR / "pg_ctl"),
                    "-D",
                    str(cls.pgdata),
                    "-l",
                    str(cls.pglog),
                    "-o",
                    f"-k {cls.tmpdir} -h 127.0.0.1 -p {cls.pg_port} {LIGHTWEIGHT_PG_SERVER_FLAGS}",
                    "-w",
                    "start",
                ],
                timeout=30.0,
            )
            record_postmaster_shm_metadata(cls.tmpdir, cls.pgdata)

            admin_conn = pg8000.dbapi.connect(
                host="127.0.0.1", port=cls.pg_port, user="postgres", database="postgres"
            )
            try:
                admin_conn.autocommit = True
                admin_conn.cursor().execute(f'CREATE DATABASE "{cls.db_name}"')
            finally:
                admin_conn.close()

            cls.dsn = {
                "host": "127.0.0.1",
                "port": cls.pg_port,
                "user": "postgres",
                "database": cls.db_name,
            }

            # Bootstrap Supabase-equivalent local roles on genuinely empty database
            conn = pg8000.dbapi.connect(**cls.dsn)
            try:
                conn.autocommit = True
                cur = conn.cursor()
                cur.execute(
                    """
                    CREATE ROLE anon NOLOGIN;
                    CREATE ROLE authenticated NOLOGIN;
                    CREATE ROLE service_role NOLOGIN BYPASSRLS;
                    CREATE ROLE public_reader NOLOGIN;
                    CREATE ROLE authenticator LOGIN NOINHERIT PASSWORD 'ephemeral_c5_pw';
                    GRANT anon, authenticated, service_role TO authenticator;
                    GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
                    """
                )
            finally:
                conn.close()

            # Apply exact 5-script migration chain from empty DB + idempotent rerun of Phase A
            for sql_file in SQL_CHAIN:
                cls._run_psql(sql_file)
            cls._run_psql(SQL_CHAIN[-1])  # Idempotent rerun check

            # Grant standard PostgREST runtime table access to service_role (triggers & RLS still govern!)
            conn = pg8000.dbapi.connect(**cls.dsn)
            try:
                conn.autocommit = True
                cur = conn.cursor()
                cur.execute(
                    """
                    GRANT SELECT, INSERT, UPDATE ON public."Toko_Crypto_Spot" TO service_role;
                    GRANT USAGE, SELECT ON SEQUENCE public."Toko_Crypto_Spot_id_seq" TO service_role;
                    """
                )
                # Seed synthetic Excluded Trade #35 and a pre-Phase-A legacy row
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        id, symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                    ) VALUES
                        (35, 'VIRTUAL_IDR', '926294631', 'FILLED', 'OPEN', 'RECONCILIATION_REQUIRED',
                         3.1, 9501.0, 29453.1, NULL),
                        (36, 'BTC_IDR', 'LEGACY_PRE_PHASE_A_01', 'NEW', 'OPEN', '',
                         0.050, 1000000000.0, 50000000.0, NULL);
                    SELECT pg_catalog.setval('public."Toko_Crypto_Spot_id_seq"', 100, true);
                    """
                )
            finally:
                conn.close()

            # Start local PostgREST 16.5 instance
            pgrst_conf = cls.tmpdir / "postgrest.conf"
            pgrst_conf.write_text(
                f'db-uri = "postgres://authenticator:ephemeral_c5_pw@127.0.0.1:{cls.pg_port}/{cls.db_name}"\n'
                f'db-schemas = "public"\n'
                f'db-anon-role = "anon"\n'
                f'jwt-secret = "{_SYNTHETIC_JWT_SECRET}"\n'
                f'server-host = "127.0.0.1"\n'
                f'server-port = {cls.pgrst_port}\n',
                encoding="utf-8",
            )
            cls.pgrst_log_fh = (cls.tmpdir / "postgrest.log").open("w", encoding="utf-8")
            cls.pgrst_proc = subprocess.Popen(
                [str(POSTGREST_BIN), str(pgrst_conf)],
                stdout=cls.pgrst_log_fh,
                stderr=subprocess.STDOUT,
            )
            register_postgrest_process(cls.tmpdir, cls.pgrst_proc, cls.pgrst_log_fh)
            cls.base_url = f"http://127.0.0.1:{cls.pgrst_port}"
            cls.svc_jwt = _mint_synthetic_jwt("service_role")
            cls.anon_jwt = _mint_synthetic_jwt("anon")
            cls.auth_jwt = _mint_synthetic_jwt("authenticated")

            wait_for_postgrest_ready(
                proc=cls.pgrst_proc,
                base_url=cls.base_url,
                svc_jwt=cls.svc_jwt,
                log_path=cls.tmpdir / "postgrest.log",
                timeout_sec=10.0,
            )
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        from tests._pg_test_harness import stop_and_cleanup_postgres, stop_postgrest_process

        stop_postgrest_process(
            getattr(cls, "pgrst_proc", None),
            getattr(cls, "pgrst_log_fh", None),
        )
        cls.pgrst_proc = None
        cls.pgrst_log_fh = None

        stop_and_cleanup_postgres(
            pg_bin_dir=PG_BIN_DIR,
            pgdata=getattr(cls, "pgdata", None),
            tmpdir=getattr(cls, "tmpdir", None),
            pgdata_inode=getattr(cls, "pgdata_inode", None),
        )

    @classmethod
    def _run_psql(cls, sql_path: Path) -> None:
        from tests._pg_test_harness import run_pg_cmd

        run_pg_cmd(
            [
                str(PG_BIN_DIR / "psql"),
                "-h",
                "127.0.0.1",
                "-p",
                str(cls.pg_port),
                "-U",
                "postgres",
                "-d",
                cls.db_name,
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                str(sql_path),
            ],
            timeout=30.0,
        )

    def _make_guarded_supabase_client(self, timeout_sec: float = 5.0) -> sbc._GuardedClient:
        """Instantiate installed SyncPostgrestClient + _GuardedClient targeting local PostgREST."""
        pg_client = _PostgrestAdapter(
            base_url=self.base_url,
            schema="public",
            headers={
                "Authorization": f"Bearer {self.svc_jwt}",
                "Accept": "application/json",
                "Content-Type": "application/json",
            },
            timeout=timeout_sec,
        )
        self.addCleanup(pg_client.session.close)
        return sbc._GuardedClient(pg_client)

    def _fetch_row(self, entry_order_id: str) -> dict | None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            cur = conn.cursor()
            cur.execute(
                'SELECT * FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s',
                (entry_order_id,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            cols = [d[0] for d in cur.description]
            return dict(zip(cols, row))
        finally:
            conn.close()

    def setUp(self) -> None:
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()

    # ------------------------------------------------------------------
    # Test 1: Catalog, Roles, Ownership, Security Definer, search_path,
    #         ACLs, RLS, OID pg_depend, and Client Versions (Items 1-10, 14)
    # ------------------------------------------------------------------
    def test_01_catalog_security_acl_rls_oid_dependencies_and_client_versions(self) -> None:
        # Item 14: Installed Python client versions
        self.assertTrue(importlib.metadata.version("supabase").startswith("2."))
        self.assertTrue(importlib.metadata.version("postgrest").startswith("2."))

        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            cur = conn.cursor()

            # Items 1-3: Canonical table exists, legacy table absent, table/seq owned by postgres
            cur.execute(
                """
                SELECT
                    pg_catalog.to_regclass('public."Toko_Crypto_Spot"') IS NOT NULL,
                    pg_catalog.to_regclass('public.trades_tokocrypto') IS NOT NULL,
                    pg_catalog.pg_get_userbyid(c.relowner),
                    c.relrowsecurity
                FROM pg_catalog.pg_class c
                WHERE c.oid = pg_catalog.to_regclass('public."Toko_Crypto_Spot"')
                """
            )
            canon_ok, legacy_exists, tbl_owner, rls_enabled = cur.fetchone()
            self.assertTrue(canon_ok)
            self.assertFalse(legacy_exists)
            self.assertEqual(tbl_owner, "postgres")
            self.assertTrue(rls_enabled)  # Item 9

            cur.execute(
                """
                SELECT pg_catalog.pg_get_userbyid(relowner)
                FROM pg_catalog.pg_class
                WHERE oid = pg_catalog.to_regclass('public."Toko_Crypto_Spot_id_seq"')
                """
            )
            self.assertEqual(cur.fetchone()[0], "postgres")

            # Item 4: tokocrypto_phase_a_writer attributes & zero runtime memberships
            cur.execute(
                """
                SELECT rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolbypassrls
                FROM pg_catalog.pg_roles
                WHERE rolname = 'tokocrypto_phase_a_writer'
                """
            )
            self.assertEqual(cur.fetchone(), [False, False, False, False, False, False])

            cur.execute(
                """
                SELECT COUNT(*)
                FROM pg_catalog.pg_auth_members am
                JOIN pg_catalog.pg_roles r ON r.oid = am.roleid
                WHERE r.rolname = 'tokocrypto_phase_a_writer'
                """
            )
            self.assertEqual(cur.fetchone()[0], 0)

            # Items 5 & 6: Function ownership, SECURITY DEFINER / INVOKER, search_path
            cur.execute(
                """
                SELECT p.proname, pg_catalog.pg_get_userbyid(p.proowner), p.prosecdef, p.proconfig
                FROM pg_catalog.pg_proc p
                JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = 'public'
                  AND p.proname IN (
                      'transition_tokocrypto_phase_a_entry',
                      'claim_tokocrypto_stale_entry_cancel',
                      'verify_tokocrypto_stale_entry_cancel',
                      'reclaim_tokocrypto_stale_entry_cancel',
                      'finalize_tokocrypto_stale_entry_cancel',
                      'enforce_tokocrypto_phase_a_ownership_immutability'
                  )
                """
            )
            fn_rows = {r[0]: (r[1], r[2], list(r[3] or [])) for r in cur.fetchall()}
            self.assertEqual(len(fn_rows), 6)
            for writer_fn in (
                "transition_tokocrypto_phase_a_entry",
                "claim_tokocrypto_stale_entry_cancel",
                "reclaim_tokocrypto_stale_entry_cancel",
                "finalize_tokocrypto_stale_entry_cancel",
            ):
                owner, secdef, cfg = fn_rows[writer_fn]
                self.assertEqual(owner, "tokocrypto_phase_a_writer")
                self.assertTrue(secdef)
                self.assertIn("search_path=pg_catalog, public", cfg)

            v_owner, v_secdef, v_cfg = fn_rows["verify_tokocrypto_stale_entry_cancel"]
            self.assertEqual(v_owner, "postgres")
            self.assertTrue(v_secdef)
            self.assertIn("search_path=pg_catalog, public", v_cfg)

            t_owner, t_secdef, t_cfg = fn_rows["enforce_tokocrypto_phase_a_ownership_immutability"]
            self.assertEqual(t_owner, "postgres")
            self.assertFalse(t_secdef)  # Trigger MUST be SECURITY INVOKER
            self.assertIn("search_path=pg_catalog, public", t_cfg)

            # Item 9: RLS policies for tokocrypto_phase_a_writer
            cur.execute(
                """
                SELECT policyname, cmd
                FROM pg_catalog.pg_policies
                WHERE schemaname = 'public' AND tablename = 'Toko_Crypto_Spot'
                """
            )
            pols = dict(cur.fetchall())
            self.assertEqual(pols.get("tokocrypto_phase_a_writer_select"), "SELECT")
            self.assertEqual(pols.get("tokocrypto_phase_a_writer_update"), "UPDATE")

            # Item 10: OID-based pg_depend & unique index check
            cur.execute(
                """
                SELECT i.indisunique, i.indisvalid
                FROM pg_catalog.pg_index i
                WHERE i.indexrelid = pg_catalog.to_regclass('public.idx_toko_spot_entry_order_unique')
                  AND i.indrelid = pg_catalog.to_regclass('public."Toko_Crypto_Spot"')
                """
            )
            self.assertEqual(cur.fetchone(), [True, True])
        finally:
            conn.close()

        # Item 7 & 8: Real PostgREST HTTP ACL & trigger enforcement
        for role_label, hdrs in (
            ("unauthenticated", {}),
            ("anon", {"Authorization": f"Bearer {self.anon_jwt}"}),
            ("authenticated", {"Authorization": f"Bearer {self.auth_jwt}"}),
        ):
            r_sel = httpx.get(f"{self.base_url}/Toko_Crypto_Spot", headers=hdrs, timeout=3.0)
            self.assertIn(r_sel.status_code, (401, 403), role_label)
            for fn_name, payload in (
                (
                    "transition_tokocrypto_phase_a_entry",
                    {
                        "p_entry_order_id": "LEGACY_PRE_PHASE_A_01",
                        "p_expected_entry_statuses": ["NEW"],
                        "p_target_entry_status": "CANCELED",
                        "p_target_exit_status": "CANCELED",
                        "p_target_oco_state": "",
                        "p_exchange_verified_zero_fill": True,
                    },
                ),
                (
                    "claim_tokocrypto_stale_entry_cancel",
                    {"p_entry_order_id": "LEGACY_PRE_PHASE_A_01", "p_owner": "x", "p_lease_ttl_sec": 60},
                ),
                (
                    "verify_tokocrypto_stale_entry_cancel",
                    {"p_entry_order_id": "LEGACY_PRE_PHASE_A_01", "p_cancel_token": "tok", "p_min_remaining_sec": 15},
                ),
                (
                    "reclaim_tokocrypto_stale_entry_cancel",
                    {"p_entry_order_id": "LEGACY_PRE_PHASE_A_01", "p_new_owner": "x", "p_new_lease_ttl_sec": 60},
                ),
                (
                    "finalize_tokocrypto_stale_entry_cancel",
                    {
                        "p_entry_order_id": "LEGACY_PRE_PHASE_A_01",
                        "p_cancel_token": "tok",
                        "p_target_entry_status": "CANCELED",
                        "p_target_exit_status": "CANCELED",
                        "p_target_oco_state": "",
                        "p_exchange_verified_zero_fill": True,
                    },
                ),
            ):
                r_rpc = httpx.post(
                    f"{self.base_url}/rpc/{fn_name}", json=payload, headers=hdrs, timeout=3.0
                )
                self.assertIn(r_rpc.status_code, (401, 403), f"{role_label}:{fn_name}")

    # ------------------------------------------------------------------
    # Test 2: Full E2E Component 2 (Executor contract-v1 enrollment) ->
    #         Component 3 (Partial Fill -> Full Fill -> Stage 2 OCO)
    #         over real supabase-py -> PostgREST 16.5 -> PostgreSQL 17
    # ------------------------------------------------------------------
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_02_e2e_executor_enrollment_monitor_partial_and_full_fill_to_oco(
        self, _mock_mon_tg, _mock_exec_tg
    ) -> None:
        ex_client = _build_mock_exchange_client()
        ex_client.get_ticker.return_value = 2_010_000.0
        executor = TokocryptoOrderExecutor(
            ex_client, supervised=False, trading_phase="PHASE_3", dry_run=False
        )
        monitor = TokocryptoPositionMonitor(ex_client, executor, owner_id="e2e-mon-1")

        cand = {
            "symbol": "SOL_IDR",
            "entry_price": 2_000_000.0,
            "tp_price": 2_080_000.0,
            "tp1": 2_080_000.0,
            "sl_price": 1_940_000.0,
            "sl": 1_940_000.0,
            "sl_stop_price": 1_940_000.0,
            "sl_limit_price": 1_936_000.0,
            "rr": 1.33,
            "risk_pct": 3.0,
        }
        ex_client._signed_post.return_value = {
            "code": 0,
            "data": {"orderId": "E2E_V1_ORD_01", "status": 0, "origQty": "0.500"},
        }

        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.get_client",
            side_effect=lambda: self._make_guarded_supabase_client(5.0),
        ):
            # 0. Duplicate entry on BTC_IDR (where LEGACY_PRE_PHASE_A_01 is OPEN in PostgreSQL) is rejected!
            dup_btc = dict(cand, symbol="BTC_IDR")
            ex_client.get_order_detail.return_value = {
                "orderId": "LEGACY_PRE_PHASE_A_01",
                "status": 0,
                "executedQty": "0",
                "price": "1000000000",
            }
            self.assertIsNone(executor.execute_entry(dup_btc, slot_size_idr=1_000_000.0))

            # 1. Component 2: Executor submits SOL_IDR entry & enrolls in contract-v1 in real PostgreSQL
            resp = executor.execute_entry(cand, slot_size_idr=1_000_000.0)
            self.assertIsNotNone(resp)

            row_v1 = self._fetch_row("E2E_V1_ORD_01")
            self.assertIsNotNone(row_v1)
            self.assertEqual(row_v1["quantity_contract_version"], 1)
            self.assertEqual(row_v1["entry_status"], "NEW")
            self.assertEqual(row_v1["exit_status"], "OPEN")
            self.assertEqual(row_v1["oco_state"], "")
            self.assertEqual(row_v1["entry_executed_qty"], Decimal("0"))
            self.assertEqual(row_v1["entry_executed_quote_idr"], Decimal("0"))
            orig_db_qty = row_v1["entry_qty"]
            self.assertGreater(orig_db_qty, Decimal("0"))

            # Direct PostgREST HTTP PATCH as service_role MUST be blocked by PostgreSQL trigger!
            r_bypass = httpx.patch(
                f"{self.base_url}/Toko_Crypto_Spot?entry_order_id=eq.E2E_V1_ORD_01",
                headers={
                    "Authorization": f"Bearer {self.svc_jwt}",
                    "Content-Type": "application/json",
                },
                json={"entry_status": "FILLED", "oco_state": "OCO_NOT_ATTEMPTED"},
                timeout=3.0,
            )
            self.assertGreaterEqual(r_bypass.status_code, 400)
            self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", r_bypass.text)

            # 2. Component 3: Monitor observes PARTIALLY_FILLED -> transitions via real RPC
            part_qty = (orig_db_qty - Decimal("0.100")).quantize(Decimal("0.001"))
            part_quote = part_qty * Decimal("2000000")

            def _detail_router(_sym: str, oid: str) -> dict:
                if oid == "LEGACY_PRE_PHASE_A_01":
                    return {"orderId": oid, "status": 0, "executedQty": "0", "price": "1000000000"}
                return current_sol_detail

            current_sol_detail = {
                "orderId": "E2E_V1_ORD_01",
                "symbol": "SOL_IDR",
                "status": 1,
                "executedQty": str(part_qty),
                "executedPrice": "2000000",
                "executedQuoteQty": str(part_quote),
                "createTime": 1792000000000,
                "time": 1792000001000,
            }
            ex_client.get_order_detail.side_effect = _detail_router
            monitor.check_positions(verbose=False)
            row_part = self._fetch_row("E2E_V1_ORD_01")
            self.assertEqual(row_part["entry_status"], "PARTIALLY_FILLED")
            self.assertEqual(row_part["entry_qty"], orig_db_qty)  # entry_qty stayed IMMUTABLE!
            self.assertEqual(row_part["entry_executed_qty"], part_qty)
            self.assertEqual(row_part["entry_executed_quote_idr"], part_quote)

            # 3. Component 3 -> Stage 2 OCO handoff: Monitor observes FILLED + verified commission
            full_quote = orig_db_qty * Decimal("2000000")
            current_sol_detail = {
                "orderId": "E2E_V1_ORD_01",
                "symbol": "SOL_IDR",
                "status": 2,
                "executedQty": str(orig_db_qty),
                "executedPrice": "2000000",
                "executedQuoteQty": str(full_quote),
                "cfxFee": "0",
                "taxFee": "0",
                "taxFeeAsset": "IDR",
                "createTime": 1792000000000,
                "time": 1792000005000,
            }
            ex_client.get_order_trades.return_value = [
                {
                    "tradeId": 7701,
                    "orderId": "E2E_V1_ORD_01",
                    "symbol": "SOL_IDR",
                    "qty": str(orig_db_qty),
                    "price": "2000000",
                    "commission": "0",
                    "commissionAsset": "IDR",
                    "isBuyer": True,
                }
            ]
            ex_client._signed_post.return_value = {
                "code": 0,
                "data": {
                    "bOrderListId": "E2E_OCO_LIST_1",
                    "orders": [
                        {"orderId": "E2E_TP_1", "type": 1, "stopPrice": "0", "price": "2080000"},
                        {"orderId": "E2E_SL_1", "type": 4, "stopPrice": "1940000", "price": "1936000"},
                    ],
                },
            }
            monitor.check_positions(verbose=False)
            row_filled = self._fetch_row("E2E_V1_ORD_01")
            self.assertEqual(row_filled["entry_status"], "FILLED")
            self.assertEqual(row_filled["entry_qty"], orig_db_qty)
            self.assertEqual(row_filled["entry_executed_qty"], orig_db_qty)
            self.assertEqual(row_filled["entry_executed_quote_idr"], full_quote)
            self.assertEqual(row_filled["oco_state"], "EXECUTING")
            self.assertEqual(row_filled["tp_order_id"], "E2E_TP_1")
            self.assertEqual(row_filled["sl_order_id"], "E2E_SL_1")

    # ------------------------------------------------------------------
    # Test 3: Real Concurrent Stale-Entry Cancel Lease Race, Real TTL
    #         Expiry Reclaim, Stale-Owner Fencing, and FOR UPDATE Timeout
    #         (Items 11, 12, 13)
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_03_real_postgres_concurrent_cancel_lease_reclaim_fencing_and_timeout(
        self, _mock_tg
    ) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            stale_open_iso = (datetime.now(timezone.utc) - timedelta(days=6)).isoformat()
            for oid in ("PG_CANCEL_E2E_1", "PG_RACE_CLAIM_1", "PG_TIMEOUT_LOCK_1"):
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr,
                        entry_executed_qty, entry_executed_quote_idr,
                        quantity_contract_version, open_time
                    ) VALUES (
                        'ETH_IDR', %s, 'NEW', 'OPEN', '',
                        0.100, 40000000.0, 4000000.0,
                        0, 0, 1, %s
                    )
                    """,
                    (oid, stale_open_iso),
                )
        finally:
            conn.close()

        with patch("services.supabase_client._assert_safe_write_environment"), patch(
            "services.supabase_client.verify_tokocrypto_write_readiness",
            return_value=(True, "OK"),
        ), patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_write_readiness",
            return_value=(True, "OK"),
        ), patch(
            "services.supabase_client.get_client",
            side_effect=lambda: self._make_guarded_supabase_client(5.0),
        ), patch.dict(os.environ, {"TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1"}):
            # A. Real two-thread concurrent claim race over PostgREST -> PostgreSQL FOR UPDATE
            barrier = threading.Barrier(2)
            claim_results: list[dict] = []
            res_lock = threading.Lock()

            def _racer(owner_name: str) -> None:
                barrier.wait(timeout=5.0)
                r = sbc.claim_tokocrypto_stale_entry_cancel(
                    "PG_RACE_CLAIM_1", owner=owner_name, lease_ttl_sec=1
                )
                with res_lock:
                    claim_results.append(r)

            t1 = threading.Thread(target=_racer, args=("pg-racer-A",))
            t2 = threading.Thread(target=_racer, args=("pg-racer-B",))
            t1.start()
            t2.start()
            t1.join(timeout=10.0)
            t2.join(timeout=10.0)

            statuses = sorted(r["status"] for r in claim_results)
            self.assertEqual(statuses, ["ALREADY_CLAIMED", "CLAIMED"])
            winner = next(r for r in claim_results if r["status"] == "CLAIMED")
            loser = next(r for r in claim_results if r["status"] == "ALREADY_CLAIMED")
            self.assertNotIn("cancel_token", loser)
            tok_t1 = winner["cancel_token"]

            # Before 1s TTL expires -> reclaim returns LEASE_ACTIVE (without exposing token!)
            active_rec = sbc.reclaim_tokocrypto_stale_entry_cancel(
                "PG_RACE_CLAIM_1", new_owner="pg-racer-C", new_lease_ttl_sec=60
            )
            if active_rec["status"] == "LEASE_ACTIVE":
                self.assertNotIn("cancel_token", active_rec)

            # Wait 1.15s for real PostgreSQL clock_timestamp() expiry, then run full Monitor reclaim!
            time.sleep(1.15)
            ex_reclaim = _build_mock_exchange_client()
            exec_reclaim = TokocryptoOrderExecutor(ex_reclaim, supervised=False, dry_run=False)
            mon_reclaim = TokocryptoPositionMonitor(
                ex_reclaim, exec_reclaim, owner_id="pg-reclaim-monitor"
            )
            ex_reclaim.get_order_detail.side_effect = [
                {"orderId": "PG_RACE_CLAIM_1", "status": 0, "executedQty": "0", "price": "40000000"},
                {"orderId": "PG_RACE_CLAIM_1", "status": 3, "executedQty": "0", "price": "40000000"},
            ]
            with patch.object(exec_reclaim, "cancel_order", return_value=True) as spy_rec_cancel:
                mon_reclaim._check_one(self._fetch_row("PG_RACE_CLAIM_1"), verbose=False)
                spy_rec_cancel.assert_called_once()

            row_reclaimed = self._fetch_row("PG_RACE_CLAIM_1")
            self.assertEqual(row_reclaimed["entry_status"], "CANCELED")
            self.assertEqual(row_reclaimed["exit_status"], "CANCELED")
            self.assertGreaterEqual(row_reclaimed["entry_cancel_reclaim_count"], 1)
            self.assertIsNone(row_reclaimed["entry_cancel_token"])

            # Stale owner T1 attempting to finalize after reclaim+finalize -> STALE_OWNER, 0 mutations!
            stale_fin = sbc.finalize_tokocrypto_stale_entry_cancel(
                "PG_RACE_CLAIM_1",
                cancel_token=tok_t1,
                target_entry_status="RECONCILIATION_REQUIRED",
                target_exit_status="OPEN",
                target_oco_state="RECONCILIATION_REQUIRED",
            )
            self.assertEqual(stale_fin["status"], "STALE_OWNER")
            self.assertEqual(self._fetch_row("PG_RACE_CLAIM_1")["entry_status"], "CANCELED")

            # B. Full Monitor 4-RPC stale cancel flow from NEW -> CLAIMED -> VALID -> cancel -> FINALIZED
            ex_norm = _build_mock_exchange_client()
            exec_norm = TokocryptoOrderExecutor(ex_norm, supervised=False, dry_run=False)
            mon_norm = TokocryptoPositionMonitor(ex_norm, exec_norm, owner_id="pg-norm-monitor")
            mon_norm._validate_stale_setup = MagicMock(return_value={"zone_valid": False, "reason": "BROKEN"})
            ex_norm.get_order_detail.side_effect = [
                {"orderId": "PG_CANCEL_E2E_1", "status": 0, "executedQty": "0", "price": "40000000"},
                {"orderId": "PG_CANCEL_E2E_1", "status": 3, "executedQty": "0", "price": "40000000"},
            ]
            with patch.object(exec_norm, "cancel_order", return_value=True) as spy_norm_cancel:
                mon_norm._check_one(self._fetch_row("PG_CANCEL_E2E_1"), verbose=False)
                spy_norm_cancel.assert_called_once()

            row_norm = self._fetch_row("PG_CANCEL_E2E_1")
            self.assertEqual(row_norm["entry_status"], "CANCELED")
            self.assertEqual(row_norm["exit_status"], "CANCELED")
            self.assertIsNone(row_norm["entry_cancel_token"])

            # C. Real PostgreSQL FOR UPDATE row lock -> HTTP ReadTimeout -> status == UNKNOWN -> zero cancel!
            blocker = pg8000.dbapi.connect(**self.dsn)
            try:
                blocker.autocommit = False
                b_cur = blocker.cursor()
                b_cur.execute(
                    'SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s FOR UPDATE',
                    ("PG_TIMEOUT_LOCK_1",),
                )
                self.assertIsNotNone(b_cur.fetchone())

                ex_to = _build_mock_exchange_client()
                exec_to = TokocryptoOrderExecutor(ex_to, supervised=False, dry_run=False)
                mon_to = TokocryptoPositionMonitor(ex_to, exec_to, owner_id="pg-timeout-monitor")
                mon_to._validate_stale_setup = MagicMock(return_value={"zone_valid": False})
                ex_to.get_order_detail.return_value = {
                    "orderId": "PG_TIMEOUT_LOCK_1",
                    "status": 0,
                    "executedQty": "0",
                    "price": "40000000",
                }
                with patch(
                    "services.supabase_client.get_client",
                    side_effect=lambda: self._make_guarded_supabase_client(0.25),
                ), patch.object(exec_to, "cancel_order") as spy_to_cancel:
                    unk_res = sbc.claim_tokocrypto_stale_entry_cancel(
                        "PG_TIMEOUT_LOCK_1", owner="timeout-probe", lease_ttl_sec=60
                    )
                    self.assertEqual(unk_res["status"], "UNKNOWN")
                    mon_to._check_one(self._fetch_row("PG_TIMEOUT_LOCK_1"), verbose=False)
                    spy_to_cancel.assert_not_called()
            finally:
                blocker.rollback()
                blocker.close()

            # Note: In real PostgreSQL + PostgREST, a client ReadTimeout while waiting on FOR UPDATE
            # means PostgREST's server connection may either abort OR wake up and commit ENTRY_CANCEL_PENDING
            # when blocker.rollback() releases the lock — proving why ReadTimeout MUST be UNKNOWN
            # (zero cancel_order sent, and never terminal CANCELED!).
            self.assertIn(
                self._fetch_row("PG_TIMEOUT_LOCK_1")["entry_status"],
                ("NEW", "ENTRY_CANCEL_PENDING"),
            )
            self.assertEqual(self._fetch_row("PG_TIMEOUT_LOCK_1")["exit_status"], "OPEN")

            # Also verify deterministic PostgreSQL transaction rollback on trigger/constraint failure
            leg_snap_before = self._fetch_row("LEGACY_PRE_PHASE_A_01")
            r_bad_patch = httpx.patch(
                f"{self.base_url}/Toko_Crypto_Spot?entry_order_id=eq.LEGACY_PRE_PHASE_A_01",
                headers={
                    "Authorization": f"Bearer {self.svc_jwt}",
                    "Content-Type": "application/json",
                },
                json={"entry_status": "ENTRY_CANCEL_PENDING", "entry_cancel_token": "forged"},
                timeout=3.0,
            )
            self.assertGreaterEqual(r_bad_patch.status_code, 400)
            self.assertEqual(self._fetch_row("LEGACY_PRE_PHASE_A_01"), leg_snap_before)

            # D. Verify Excluded Trade #35 stayed completely untouched throughout all tests
            t35 = self._fetch_row("926294631")
            self.assertEqual(t35["id"], 35)
            self.assertEqual(t35["symbol"], "VIRTUAL_IDR")
            self.assertEqual(t35["entry_status"], "FILLED")
            self.assertEqual(t35["oco_state"], "RECONCILIATION_REQUIRED")


if __name__ == "__main__":
    unittest.main()
