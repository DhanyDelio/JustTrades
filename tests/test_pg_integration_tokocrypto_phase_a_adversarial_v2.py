"""
JustTrades — Phase A Local Adversarial Testing V2 (Real Disposable PostgreSQL 17.11
+ PostgREST 16.5 Concurrency, Crash/Restart Recovery & Security Contract Suite).

Covers with real concurrent transactions and HTTP -> PostgREST -> PostgreSQL E2E:
  - Section 4 (P0 Concurrency & Race Conditions — all 10 scenarios):
      1. Two workers enrolling the same entry simultaneously (CAS + Step 4b fence)
      2. Two workers claiming the same OCO placement
      3. Two workers claiming the same cancellation
      4. Old lease holder attempting write after lease expiration
      5. New lease holder taking ownership while old worker is delayed
      6. Old worker attempting finalization after new ownership
      7. Concurrent partial-fill updates (co-monotonicity, no lost updates)
      8. Concurrent reconciliation and monitor transitions (sticky RECONCILIATION_REQUIRED)
      9. Duplicate RPC requests (idempotency, zero double accounting)
      10. Database connection loss (`pg_terminate_backend`) during concurrent lock contention
  - Section 7 (P1 Reconciliation & Recovery — real infrastructure restarts):
      - Real PostgreSQL `pg_ctl -m fast restart` + PostgREST process restart + worker recovery
      - Terminal exit state immutability (`TP_HIT` / `SL_HIT` / `MANUAL_CLOSED` / `CANCELED`)
  - Section 8 (P1 Database Security & Schema Contract on Disposable PostgreSQL):
      - Empty-DB 5-file migration chain + non-superuser `CREATEROLE` rerun idempotency
      - Canonical `public."Toko_Crypto_Spot"`, role/function/RLS/ACL/index contracts
      - Transaction rollback integrity & invalid SQL RPC parameter rejection

Safety:
  - Zero production connections, zero `.env` loading, zero direct `supabase` imports.
"""

from __future__ import annotations

import base64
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
from typing import Any
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("TESTING", "1")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx
import pg8000.dbapi
from postgrest import SyncPostgrestClient

from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import (
    ExchangeBalance,
    ExchangeSymbol,
    TokocryptoClient,
)
from core.clients.tokocrypto_order_executor import TokocryptoOrderExecutor
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor
import services.supabase_client as sbc

PG_BIN_DIR = Path("/opt/homebrew/opt/postgresql@17/bin")
POSTGREST_BIN = Path("/opt/homebrew/bin/postgrest")
REPO = Path(__file__).resolve().parent.parent
CHAIN = [
    REPO / "scripts" / "migrate_trades_tokocrypto.sql",
    REPO / "scripts" / "reconcile_tokocrypto_table_name.sql",
    REPO / "scripts" / "add_oco_placement_attempts.sql",
    REPO / "scripts" / "add_tokocrypto_atomic_oco_claim.sql",
    REPO / "scripts" / "add_tokocrypto_phase_a_ownership.sql",
]

_SYNTHETIC_JWT_SECRET = "ephemeral-phase-a-adv-v2-local-only-jwt-secret-not-prod-1234567890"


class _PostgrestAdapter(SyncPostgrestClient):
    """Thin SyncPostgrestClient adapter exposing supabase-py's `.table()` alias."""

    def table(self, table_name: str):
        return self.from_(table_name)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _mint_jwt(role: str, secret: str = _SYNTHETIC_JWT_SECRET) -> str:
    def _b64(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    hdr = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8"))
    now_s = int(time.time())
    body = _b64(
        json.dumps(
            {"role": role, "iss": "ephemeral-adv-v2", "iat": now_s - 5, "exp": now_s + 3600},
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
    client.get_ticker.return_value = 1_000_000.0
    client.get_open_orders.return_value = []
    client.get_order_history.return_value = []
    client.get_order_trades.return_value = []
    client.get_symbols.return_value = [
        {"symbol": "BTC_IDR", "base_asset": "BTC", "quote_asset": "IDR"},
        {"symbol": "ETH_IDR", "base_asset": "ETH", "quote_asset": "IDR"},
        {"symbol": "AVAX_IDR", "base_asset": "AVAX", "quote_asset": "IDR"},
        {"symbol": "SOL_IDR", "base_asset": "SOL", "quote_asset": "IDR"},
        {"symbol": "VIRTUAL_IDR", "base_asset": "VIRTUAL", "quote_asset": "IDR"},
    ]
    return client


@unittest.skipUnless(
    (PG_BIN_DIR / "initdb").exists() and POSTGREST_BIN.exists(),
    "Local PostgreSQL 17 and PostgREST binaries required",
)
class TestPhaseAAdversarialV2PostgresIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from tests._pg_test_harness import (
            ensure_sysv_shm_ready_and_reclaim_verified_orphans,
            prepare_pgdata_dir,
            run_pg_cmd,
        )

        ensure_sysv_shm_ready_and_reclaim_verified_orphans()
        cls.tmp = Path(tempfile.mkdtemp(prefix="toko_adv_v2_pg_"))
        cls.data = cls.tmp / "data"
        cls.pgdata_inode = prepare_pgdata_dir(
            cls.data, tmpdir=cls.tmp, pg_bin_dir=PG_BIN_DIR
        )
        cls.port = _free_port()
        cls.pgrst_port = _free_port()
        cls.db_name = "toko_adv_v2"
        cls.pgrst_proc: subprocess.Popen | None = None
        cls.pgrst_log_fh = None

        try:
            run_pg_cmd(
                [
                    str(PG_BIN_DIR / "initdb"),
                    "-D",
                    str(cls.data),
                    "-U",
                    "postgres",
                    "-A",
                    "trust",
                    "--encoding=UTF8",
                    "--no-locale",
                ],
                timeout=45.0,
            )
            cls._start_postgres()

            admin = pg8000.dbapi.connect(
                host="127.0.0.1", port=cls.port, user="postgres", database="postgres"
            )
            try:
                admin.autocommit = True
                ac = admin.cursor()
                ac.execute(
                    """
                    CREATE ROLE phase_a_mig_admin LOGIN NOCREATEDB NOSUPERUSER CREATEROLE BYPASSRLS PASSWORD 'mig_pw';
                    CREATE ROLE anon NOLOGIN;
                    CREATE ROLE authenticated NOLOGIN;
                    CREATE ROLE service_role NOLOGIN BYPASSRLS;
                    CREATE ROLE public_reader NOLOGIN;
                    CREATE ROLE authenticator LOGIN NOINHERIT PASSWORD 'adv_v2_pw';
                    GRANT anon, authenticated, service_role TO authenticator;
                    """
                )
                ac.execute(f'CREATE DATABASE "{cls.db_name}" OWNER phase_a_mig_admin')
            finally:
                admin.close()

            cls.dsn = {
                "host": "127.0.0.1",
                "port": cls.port,
                "user": "postgres",
                "database": cls.db_name,
            }
            c = pg8000.dbapi.connect(**cls.dsn)
            try:
                c.autocommit = True
                c.cursor().execute(
                    """
                    ALTER SCHEMA public OWNER TO phase_a_mig_admin;
                    GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
                    """
                )
            finally:
                c.close()

            # Apply full 5-file migration chain from empty DB as non-superuser CREATEROLE admin
            for f in CHAIN:
                cls._run_psql(f, user="phase_a_mig_admin")

            c = pg8000.dbapi.connect(**cls.dsn)
            try:
                c.autocommit = True
                c.cursor().execute(
                    """
                    GRANT SELECT, INSERT, UPDATE ON public."Toko_Crypto_Spot" TO service_role;
                    GRANT USAGE, SELECT ON SEQUENCE public."Toko_Crypto_Spot_id_seq" TO service_role;
                    INSERT INTO public."Toko_Crypto_Spot" (
                        id, symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                    ) VALUES (
                        35, 'VIRTUAL_IDR', '926294631', 'FILLED', 'OPEN', 'RECONCILIATION_REQUIRED',
                        3.1, 9501.0, 29453.1, NULL
                    );
                    SELECT pg_catalog.setval('public."Toko_Crypto_Spot_id_seq"', 200, true);
                    """
                )
            finally:
                c.close()

            cls.pgrst_conf = cls.tmp / "postgrest.conf"
            cls.pgrst_conf.write_text(
                f'db-uri = "postgres://authenticator:adv_v2_pw@127.0.0.1:{cls.port}/{cls.db_name}"\n'
                f'db-schemas = "public"\n'
                f'db-anon-role = "anon"\n'
                f'jwt-secret = "{_SYNTHETIC_JWT_SECRET}"\n'
                f'server-host = "127.0.0.1"\n'
                f"server-port = {cls.pgrst_port}\n",
                encoding="utf-8",
            )
            cls.base_url = f"http://127.0.0.1:{cls.pgrst_port}"
            cls.svc_jwt = _mint_jwt("service_role")
            cls.anon_jwt = _mint_jwt("anon")
            cls.auth_jwt = _mint_jwt("authenticated")
            cls._start_postgrest()
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def _start_postgres(cls) -> None:
        from tests._pg_test_harness import (
            LIGHTWEIGHT_PG_SERVER_FLAGS,
            record_postmaster_shm_metadata,
            run_pg_cmd,
        )

        run_pg_cmd(
            [
                str(PG_BIN_DIR / "pg_ctl"),
                "-D",
                str(cls.data),
                "-l",
                str(cls.tmp / "pg.log"),
                "-o",
                f"-k {cls.tmp} -h 127.0.0.1 -p {cls.port} {LIGHTWEIGHT_PG_SERVER_FLAGS}",
                "-w",
                "start",
            ],
            timeout=30.0,
        )
        record_postmaster_shm_metadata(cls.tmp, cls.data)

    @classmethod
    def _start_postgrest(cls) -> None:
        from tests._pg_test_harness import (
            register_postgrest_process,
            wait_for_postgrest_ready,
        )

        if cls.pgrst_log_fh is None:
            cls.pgrst_log_fh = (cls.tmp / "postgrest.log").open("a", encoding="utf-8")
        cls.pgrst_proc = subprocess.Popen(
            [str(POSTGREST_BIN), str(cls.pgrst_conf)],
            stdout=cls.pgrst_log_fh,
            stderr=subprocess.STDOUT,
        )
        register_postgrest_process(cls.tmp, cls.pgrst_proc, cls.pgrst_log_fh)
        wait_for_postgrest_ready(
            proc=cls.pgrst_proc,
            base_url=cls.base_url,
            svc_jwt=cls.svc_jwt,
            log_path=cls.tmp / "postgrest.log",
            timeout_sec=10.0,
        )

    @classmethod
    def _stop_postgrest(cls) -> None:
        from tests._pg_test_harness import register_postgrest_process, stop_postgrest_process

        stop_postgrest_process(getattr(cls, "pgrst_proc", None), None)
        cls.pgrst_proc = None
        if getattr(cls, "tmp", None) is not None:
            register_postgrest_process(cls.tmp, None, getattr(cls, "pgrst_log_fh", None))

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
            pgdata=getattr(cls, "data", None),
            tmpdir=getattr(cls, "tmp", None),
            pgdata_inode=getattr(cls, "pgdata_inode", None),
        )

    @classmethod
    def _run_psql(cls, sql_file: Path, *, user: str = "postgres") -> subprocess.CompletedProcess:
        from tests._pg_test_harness import run_pg_cmd

        return run_pg_cmd(
            [
                str(PG_BIN_DIR / "psql"),
                "-h",
                "127.0.0.1",
                "-p",
                str(cls.port),
                "-U",
                user,
                "-d",
                cls.db_name,
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                str(sql_file),
            ],
            timeout=30.0,
        )

    def setUp(self) -> None:
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        oe_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
        oe_mod._DB_SYNCED_BUDGET_RESERVATIONS.clear()
        oe_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()

    def _conn(self, *, autocommit: bool = True):
        c = pg8000.dbapi.connect(**self.dsn)
        c.autocommit = autocommit
        return c

    def _thread_safe_client_factory(self):
        tls = threading.local()
        created: list[_PostgrestAdapter] = []
        lock = threading.Lock()

        def _get() -> sbc._GuardedClient:
            inst = getattr(tls, "guarded", None)
            if inst is None:
                raw = _PostgrestAdapter(
                    base_url=self.base_url,
                    schema="public",
                    headers={
                        "Authorization": f"Bearer {self.svc_jwt}",
                        "Accept": "application/json",
                        "Content-Type": "application/json",
                    },
                    timeout=8.0,
                )
                with lock:
                    created.append(raw)
                inst = sbc._GuardedClient(raw)
                tls.guarded = inst
            return inst

        def _cleanup() -> None:
            for c in created:
                try:
                    c.session.close()
                except Exception:
                    pass

        self.addCleanup(_cleanup)
        return _get

    def _pgrst_env(self):
        return (
            patch("services.supabase_client.is_test_environment", return_value=False),
            patch.dict(os.environ, {"APP_ENV": "production"}),
            patch("services.supabase_client.get_client", side_effect=self._thread_safe_client_factory()),
        )

    def _seed(
        self,
        oid: str,
        *,
        symbol: str = "ETH_IDR",
        status: str = "NEW",
        entry_qty: str = "1.000",
        v1: bool = True,
        oco: str = "",
    ) -> None:
        c = self._conn()
        try:
            c.cursor().execute(
                """INSERT INTO public."Toko_Crypto_Spot"
                   (symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr, tp_price, sl_price,
                    entry_executed_qty, entry_executed_quote_idr, quantity_contract_version)
                   VALUES (%s, %s, %s, 'OPEN', %s, %s, 1000000, 1000000, 1050000, 970000, %s, %s, %s)""",
                (
                    symbol,
                    oid,
                    status,
                    oco,
                    entry_qty,
                    0 if v1 else None,
                    0 if v1 else None,
                    1 if v1 else None,
                ),
            )
        finally:
            c.close()

    def _row(self, oid: str) -> dict[str, Any] | None:
        c = self._conn()
        try:
            cur = c.cursor()
            cur.execute('SELECT * FROM public."Toko_Crypto_Spot" WHERE entry_order_id=%s', (oid,))
            r = cur.fetchone()
            return dict(zip([d[0] for d in cur.description], r)) if r else None
        finally:
            c.close()

    def _race(self, n: int, fn) -> list[Any]:
        barrier = threading.Barrier(n)
        out: list[Any] = []
        lock = threading.Lock()

        def _run(i: int) -> None:
            barrier.wait(timeout=10)
            try:
                res = fn(i)
            except Exception as exc:  # noqa: BLE001
                res = {"status": "EXC", "reason": str(exc)}
            with lock:
                out.append(res)

        ts = [threading.Thread(target=_run, args=(i,)) for i in range(n)]
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=30)
        return out

    # ------------------------------------------------------------------
    # 1. Section 4.1: Two workers enrolling the same entry simultaneously
    # ------------------------------------------------------------------
    def test_01_two_workers_enrolling_same_entry_simultaneously_cas_and_step4b(self) -> None:
        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3, patch("core.clients.tokocrypto_order_executor._send_toko_telegram"):
            # A. Two workers racing conditional CAS bind on the same SUBMITTING_% placeholder
            sbc.upsert_tokocrypto(
                {
                    "symbol": "ETH_IDR",
                    "entry_order_id": "SUBMITTING_CAS_RACE_01",
                    "entry_status": "ENTRY_SUBMISSION_PENDING",
                    "exit_status": "OPEN",
                    "oco_state": "ENTRY_SUBMISSION_PENDING",
                    "entry_qty": 1.0,
                    "entry_price": 1_000_000.0,
                    "entry_notional_idr": 1_000_000.0,
                }
            )

            def _bind(i: int) -> dict[str, Any]:
                sbc.update_tokocrypto_by_order_id(
                    "SUBMITTING_CAS_RACE_01",
                    {
                        "entry_order_id": f"CONF_CAS_01_{i}",
                        "entry_status": "NEW",
                        "exit_status": "OPEN",
                        "oco_state": "",
                        "quantity_contract_version": 1,
                        "entry_executed_qty": "0",
                        "entry_executed_quote_idr": "0",
                    },
                )
                return {"status": "BOUND", "oid": f"CONF_CAS_01_{i}"}

            cas_res = self._race(2, _bind)
            bound = [r for r in cas_res if r["status"] == "BOUND"]
            excs = [r for r in cas_res if r["status"] == "EXC"]
            self.assertEqual(len(bound), 1, cas_res)
            self.assertEqual(len(excs), 1, cas_res)
            winner_row = self._row(bound[0]["oid"])
            self.assertIsNotNone(winner_row)
            self.assertEqual(winner_row["quantity_contract_version"], 1)
            self.assertIsNone(self._row("SUBMITTING_CAS_RACE_01"))

            # B. Two workers calling _execute_entry_locked concurrently on AVAX_IDR (bypassing in-process lock
            #    to simulate two separate OS processes hitting PostgREST + PostgreSQL simultaneously!)
            post_counter = {"n": 0}
            post_lock = threading.Lock()

            def _worker_entry(i: int) -> Any:
                ex = _build_mock_exchange_client()

                def _post(_path: str, _payload: dict) -> dict:
                    with post_lock:
                        post_counter["n"] += 1
                    return {"code": 0, "data": {"orderId": f"AVAX_ORD_{i}"}}

                ex._signed_post.side_effect = _post
                ex_exec = TokocryptoOrderExecutor(ex, supervised=False, dry_run=False)
                cand = {
                    "symbol": "AVAX_IDR",
                    "entry_price": 500_000.0,
                    "tp_price": 525_000.0,
                    "tp1": 525_000.0,
                    "sl_price": 485_000.0,
                    "sl": 485_000.0,
                    "sl_stop_price": 485_000.0,
                    "sl_limit_price": 484_000.0,
                    "rr": 1.67,
                    "risk_pct": 3.0,
                }
                # Call _execute_entry_locked directly so in-process RLock does not mask DB race!
                return ex_exec._execute_entry_locked(cand, 200_000.0)

            entry_res = self._race(2, _worker_entry)
            self.assertLessEqual(post_counter["n"], 1, f"Duplicate POST occurred! res={entry_res}")

    # ------------------------------------------------------------------
    # 2 & 3. Sections 4.2 & 4.3: Concurrent OCO claim & Cancel claim
    # ------------------------------------------------------------------
    def test_02_concurrent_oco_and_cancel_claims_over_postgrest(self) -> None:
        self._seed("ADV_OCO_PGRST_1", status="FILLED", oco="OCO_NOT_ATTEMPTED")
        self._seed("ADV_CAN_PGRST_1", status="NEW", oco="")
        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3:
            oco_res = self._race(
                8,
                lambda i: sbc.claim_tokocrypto_oco_submission(
                    "ADV_OCO_PGRST_1", f"oco_tok_pgrst_{i:02d}", owner=f"w{i}"
                ),
            )
            self.assertEqual([r["status"] for r in oco_res].count("CLAIMED"), 1, oco_res)
            self.assertEqual([r["status"] for r in oco_res].count("ALREADY_CLAIMED"), 7, oco_res)

            can_res = self._race(
                8,
                lambda i: sbc.claim_tokocrypto_stale_entry_cancel("ADV_CAN_PGRST_1", f"w{i}", lease_ttl_sec=60),
            )
            self.assertEqual([r["status"] for r in can_res].count("CLAIMED"), 1, can_res)
            self.assertEqual([r["status"] for r in can_res].count("ALREADY_CLAIMED"), 7, can_res)
            for r in can_res:
                if r["status"] != "CLAIMED":
                    self.assertNotIn("cancel_token", r)

    # ------------------------------------------------------------------
    # 4. Sections 4.4, 4.5, 4.6: Lease expiry, takeover, and stale finalize
    # ------------------------------------------------------------------
    def test_03_expired_lease_write_blocked_new_takeover_and_stale_finalize_fenced(self) -> None:
        self._seed("ADV_LEASE_TAKEOVER_1")
        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3:
            c1 = sbc.claim_tokocrypto_stale_entry_cancel("ADV_LEASE_TAKEOVER_1", "worker-old", lease_ttl_sec=1)
            self.assertEqual(c1["status"], "CLAIMED")
            tok_old = c1["cancel_token"]

            time.sleep(1.2)

            # Scenario 4.4: Old lease holder verifying after TTL expiration -> LEASE_EXPIRED
            ver_exp = sbc.verify_tokocrypto_stale_entry_cancel(
                "ADV_LEASE_TAKEOVER_1", tok_old, min_remaining_sec=5
            )
            self.assertEqual(ver_exp["status"], "LEASE_EXPIRED")
            self.assertFalse(ver_exp.get("valid", False))

            # Scenario 4.5: New worker takes ownership while old worker is delayed
            rec = sbc.reclaim_tokocrypto_stale_entry_cancel(
                "ADV_LEASE_TAKEOVER_1", "worker-new", new_lease_ttl_sec=60
            )
            self.assertEqual(rec["status"], "RECLAIMED")
            tok_new = rec["cancel_token"]
            self.assertNotEqual(tok_new, tok_old)
            self.assertEqual(rec["reclaim_count"], 1)

            # Scenario 4.6: Old worker returns and attempts verify + finalize -> STALE_OWNER
            self.assertEqual(
                sbc.verify_tokocrypto_stale_entry_cancel("ADV_LEASE_TAKEOVER_1", tok_old)["status"],
                "STALE_OWNER",
            )
            stale_fin = sbc.finalize_tokocrypto_stale_entry_cancel(
                "ADV_LEASE_TAKEOVER_1",
                tok_old,
                "CANCELED",
                target_exit_status="CANCELED",
                executed_qty=0,
                executed_quote_idr=0,
                exchange_verified_zero_fill=True,
                exit_reason="STALE_WORKER_ATTEMPT",
            )
            self.assertEqual(stale_fin["status"], "STALE_OWNER")
            self.assertEqual(self._row("ADV_LEASE_TAKEOVER_1")["entry_status"], "ENTRY_CANCEL_PENDING")

            # New owner finalizes cleanly
            good_fin = sbc.finalize_tokocrypto_stale_entry_cancel(
                "ADV_LEASE_TAKEOVER_1",
                tok_new,
                "CANCELED",
                target_exit_status="CANCELED",
                executed_qty=0,
                executed_quote_idr=0,
                exchange_verified_zero_fill=True,
                exit_reason="NEW_OWNER_FINALIZED",
            )
            self.assertEqual(good_fin["status"], "FINALIZED")
            self.assertEqual(self._row("ADV_LEASE_TAKEOVER_1")["entry_status"], "CANCELED")

    # ------------------------------------------------------------------
    # 5. Sections 4.7, 4.8, 4.9: Concurrent partials, reconciliation vs monitor,
    #    duplicate RPC idempotency, and same-token concurrent finalize
    # ------------------------------------------------------------------
    def test_04_concurrent_partials_reconciliation_race_and_duplicate_rpc_idempotency(self) -> None:
        self._seed("ADV_PART_RACE_1", entry_qty="10.000")
        self._seed("ADV_RECON_RACE_1", entry_qty="1.000")
        self._seed("ADV_DUP_RPC_1", entry_qty="1.000")
        self._seed("ADV_SAME_TOK_1", entry_qty="1.000")

        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3:
            # 4.7: 8 concurrent partial-fill updates -> final state == max (8.000, 8,000,000)
            qtys = [1, 2, 3, 4, 5, 6, 7, 8]
            part_res = self._race(
                len(qtys),
                lambda i: sbc.transition_tokocrypto_phase_a_entry(
                    "ADV_PART_RACE_1",
                    ["NEW", "PARTIALLY_FILLED"],
                    "PARTIALLY_FILLED",
                    executed_qty=f"{qtys[i]}.000",
                    executed_quote_idr=str(qtys[i] * 1_000_000),
                    entry_fill_price="1000000",
                    entry_fill_time=1795000000000,
                    step_size="0.001",
                ),
            )
            for r in part_res:
                self.assertIn(r["status"], ("UPDATED", "ALREADY_APPLIED", "STALE_EXEC_QTY", "STALE_QUOTE_QTY"), r)
            row_p = self._row("ADV_PART_RACE_1")
            self.assertEqual(row_p["entry_executed_qty"], Decimal("8.000"))
            self.assertEqual(row_p["entry_executed_quote_idr"], Decimal("8000000"))

            # Out-of-order regressing qty and regressing quote rejected
            self.assertEqual(
                sbc.transition_tokocrypto_phase_a_entry(
                    "ADV_PART_RACE_1",
                    ["PARTIALLY_FILLED"],
                    "PARTIALLY_FILLED",
                    executed_qty="4.000",
                    executed_quote_idr="4000000",
                    entry_fill_price="1000000",
                    entry_fill_time=1795000000000,
                    step_size="0.001",
                )["status"],
                "STALE_EXEC_QTY",
            )

            # 4.8: Concurrent reconciliation escalation vs monitor partial-fill transition
            def _recon_vs_mon(i: int) -> dict[str, Any]:
                if i == 0:
                    return sbc.transition_tokocrypto_phase_a_entry(
                        "ADV_RECON_RACE_1",
                        ["NEW", "PARTIALLY_FILLED"],
                        "RECONCILIATION_REQUIRED",
                        target_oco_state="RECONCILIATION_REQUIRED",
                        exit_reason="AMBIGUOUS_EXCHANGE_STATE",
                    )
                return sbc.transition_tokocrypto_phase_a_entry(
                    "ADV_RECON_RACE_1",
                    ["NEW"],
                    "PARTIALLY_FILLED",
                    executed_qty="0.300",
                    executed_quote_idr="300000",
                    entry_fill_price="1000000",
                    entry_fill_time=1795000000000,
                    step_size="0.001",
                )

            self._race(2, _recon_vs_mon)
            # Regardless of which thread acquired FOR UPDATE first, once RECONCILIATION_REQUIRED runs it sticks!
            sbc.transition_tokocrypto_phase_a_entry(
                "ADV_RECON_RACE_1",
                ["NEW", "PARTIALLY_FILLED", "RECONCILIATION_REQUIRED"],
                "RECONCILIATION_REQUIRED",
                target_oco_state="RECONCILIATION_REQUIRED",
            )
            self.assertEqual(self._row("ADV_RECON_RACE_1")["entry_status"], "RECONCILIATION_REQUIRED")
            # Monitor cannot downgrade RECONCILIATION_REQUIRED to FILLED
            downgrade = sbc.transition_tokocrypto_phase_a_entry(
                "ADV_RECON_RACE_1",
                ["NEW", "PARTIALLY_FILLED"],
                "FILLED",
                target_oco_state="OCO_NOT_ATTEMPTED",
                executed_qty="1.000",
                executed_quote_idr="1000000",
                entry_fill_price="1000000",
                entry_fill_time=1795000000000,
                step_size="0.001",
                fee_verified=True,
            )
            self.assertEqual(downgrade["status"], "STATE_MISMATCH")
            # Monotonic Phase A.0 evidence update inside RECONCILIATION_REQUIRED succeeds
            ev_adv = sbc.transition_tokocrypto_phase_a_entry(
                "ADV_RECON_RACE_1",
                ["RECONCILIATION_REQUIRED"],
                "RECONCILIATION_REQUIRED",
                target_oco_state="RECONCILIATION_REQUIRED",
                executed_qty="0.500",
                executed_quote_idr="500000",
                entry_fill_price="1000000",
            )
            self.assertIn(ev_adv["status"], ("UPDATED", "RECONCILIATION_EVIDENCE_UPDATED"))
            self.assertEqual(self._row("ADV_RECON_RACE_1")["entry_executed_qty"], Decimal("0.500"))

            # 4.9: Duplicate RPC requests idempotent (0 double counting) + concurrent same-token finalize
            first = sbc.transition_tokocrypto_phase_a_entry(
                "ADV_DUP_RPC_1",
                ["NEW"],
                "PARTIALLY_FILLED",
                executed_qty="0.400",
                executed_quote_idr="400000",
                entry_fill_price="1000000",
                entry_fill_time=1795000000000,
                step_size="0.001",
            )
            self.assertEqual(first["status"], "UPDATED")
            for _ in range(3):
                dup = sbc.transition_tokocrypto_phase_a_entry(
                    "ADV_DUP_RPC_1",
                    ["NEW", "PARTIALLY_FILLED"],
                    "PARTIALLY_FILLED",
                    executed_qty="0.400",
                    executed_quote_idr="400000",
                    entry_fill_price="1000000",
                    entry_fill_time=1795000000000,
                    step_size="0.001",
                )
                self.assertEqual(dup["status"], "ALREADY_APPLIED")
            self.assertEqual(self._row("ADV_DUP_RPC_1")["entry_executed_qty"], Decimal("0.400"))

            tok_same = sbc.claim_tokocrypto_stale_entry_cancel("ADV_SAME_TOK_1", "w0", lease_ttl_sec=60)[
                "cancel_token"
            ]
            fin_race = self._race(
                6,
                lambda _i: sbc.finalize_tokocrypto_stale_entry_cancel(
                    "ADV_SAME_TOK_1",
                    tok_same,
                    "CANCELED",
                    target_exit_status="CANCELED",
                    executed_qty=0,
                    executed_quote_idr=0,
                    exchange_verified_zero_fill=True,
                ),
            )
            self.assertEqual([r["status"] for r in fin_race].count("FINALIZED"), 1, fin_race)
            self.assertEqual([r["status"] for r in fin_race].count("STALE_OWNER"), 5, fin_race)

    # ------------------------------------------------------------------
    # 6. Section 4.10: DB connection loss during concurrent lock contention
    # ------------------------------------------------------------------
    def test_05_db_connection_loss_during_concurrent_lock_rolls_back_cleanly(self) -> None:
        self._seed("ADV_CONN_LOSS_1", entry_qty="1.000")
        c_hold = self._conn(autocommit=False)
        try:
            cur_hold = c_hold.cursor()
            cur_hold.execute("SELECT pg_backend_pid()")
            hold_pid = int(cur_hold.fetchone()[0])
            # Lock the row in an open transaction and stage an uncommitted raw_entry_order write
            cur_hold.execute(
                """SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id='ADV_CONN_LOSS_1' FOR UPDATE"""
            )
            cur_hold.execute(
                """UPDATE public."Toko_Crypto_Spot" SET raw_entry_order='{"uncommitted":true}'::jsonb
                   WHERE entry_order_id='ADV_CONN_LOSS_1' AND quantity_contract_version=999"""
            )

            p1, p2, p3 = self._pgrst_env()
            contender_out: dict[str, Any] = {}

            def _contender() -> None:
                with p1, p2, p3:
                    contender_out["res"] = sbc.transition_tokocrypto_phase_a_entry(
                        "ADV_CONN_LOSS_1",
                        ["NEW"],
                        "PARTIALLY_FILLED",
                        executed_qty="0.250",
                        executed_quote_idr="250000",
                        entry_fill_price="1000000",
                        entry_fill_time=1795000000000,
                        step_size="0.001",
                    )

            t = threading.Thread(target=_contender)
            t.start()
            time.sleep(0.25)  # contender is now blocked on PostgreSQL row-level FOR UPDATE lock

            # Kill holder backend mid-transaction!
            c_kill = self._conn()
            try:
                c_kill.cursor().execute("SELECT pg_terminate_backend(%s)", (hold_pid,))
            finally:
                c_kill.close()

            t.join(timeout=10.0)
            self.assertEqual(contender_out["res"]["status"], "UPDATED", contender_out)
            row = self._row("ADV_CONN_LOSS_1")
            self.assertEqual(row["entry_status"], "PARTIALLY_FILLED")
            self.assertEqual(row["entry_executed_qty"], Decimal("0.250"))
        finally:
            try:
                c_hold.close()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 7. Section 6/7/8: Terminal exit immutability & transaction rollback
    # ------------------------------------------------------------------
    def test_06_terminal_exit_immutability_and_transaction_rollback(self) -> None:
        self._seed("ADV_TERM_IMM_1", status="FILLED", oco="OCO_NOT_ATTEMPTED")
        c = self._conn()
        try:
            cur = c.cursor()
            cur.execute(
                """UPDATE public."Toko_Crypto_Spot"
                   SET exit_status='TP_HIT', oco_state='TP_HIT', exit_reason='OCO_TRIGGERED',
                       exit_price=1050000, exit_time=1795000099000
                   WHERE entry_order_id='ADV_TERM_IMM_1'"""
            )
            for illegal in (
                "SET exit_status='SL_HIT', oco_state='SL_HIT'",
                "SET exit_status='OPEN'",
                "SET oco_state='RECONCILIATION_REQUIRED'",
                "SET exit_price=999",
                "SET exit_reason='OVERWRITTEN'",
            ):
                with self.assertRaises(Exception, msg=illegal) as ctx:
                    cur.execute(
                        f'UPDATE public."Toko_Crypto_Spot" {illegal} WHERE entry_order_id=\'ADV_TERM_IMM_1\''
                    )
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(ctx.exception))
        finally:
            c.close()

        # Multi-statement transaction rollback leaves earlier valid UPDATE uncommitted
        self._seed("ADV_TX_RB_1", status="FILLED", oco="OCO_NOT_ATTEMPTED")
        c_tx = self._conn(autocommit=False)
        try:
            cur_tx = c_tx.cursor()
            cur_tx.execute(
                """UPDATE public."Toko_Crypto_Spot" SET tp_order_id='TEMP_TP_RB'
                   WHERE entry_order_id='ADV_TX_RB_1'"""
            )
            with self.assertRaises(Exception):
                cur_tx.execute(
                    """UPDATE public."Toko_Crypto_Spot" SET entry_qty=999
                       WHERE entry_order_id='ADV_TX_RB_1'"""
                )
            c_tx.rollback()
        finally:
            c_tx.close()
        self.assertIsNone(self._row("ADV_TX_RB_1")["tp_order_id"])

    # ------------------------------------------------------------------
    # 8. Section 8: Non-superuser rerun idempotency, ACL/RLS, invalid RPC params
    # ------------------------------------------------------------------
    def test_07_section8_non_superuser_rerun_rls_grants_and_invalid_rpc_parameters(self) -> None:
        # 1. Rerun Phase A migration as non-superuser CREATEROLE admin -> idempotent 0 exit code
        rerun = self._run_psql(CHAIN[-1], user="phase_a_mig_admin")
        self.assertEqual(rerun.returncode, 0)

        # 2. Verify anon & authenticated HTTP RPC calls are rejected by PostgREST (401/403)
        for bad_jwt in (self.anon_jwt, self.auth_jwt):
            r = httpx.post(
                f"{self.base_url}/rpc/claim_tokocrypto_stale_entry_cancel",
                headers={"Authorization": f"Bearer {bad_jwt}", "Content-Type": "application/json"},
                json={"p_entry_order_id": "35", "p_owner": "attacker", "p_lease_ttl_sec": 60},
                timeout=3.0,
            )
            self.assertIn(r.status_code, (401, 403), r.text)

        # 3. Verify catalog invariants & invalid SQL RPC parameter handling directly in PostgreSQL
        self._seed("ADV_INVALID_PARAM_1")
        c = self._conn()
        try:
            cur = c.cursor()
            cur.execute(
                """SELECT relrowsecurity FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                   WHERE n.nspname='public' AND c.relname='Toko_Crypto_Spot'"""
            )
            self.assertTrue(cur.fetchone()[0])

            cur.execute(
                """SELECT rolcanlogin, rolinherit, rolbypassrls, rolsuper
                   FROM pg_roles WHERE rolname='tokocrypto_phase_a_writer'"""
            )
            self.assertEqual(tuple(cur.fetchone()), (False, False, False, False))

            # Invalid RPC parameters fail closed without mutating row
            for sql, expected_statuses in (
                ("SELECT public.claim_tokocrypto_stale_entry_cancel('', 'w', 60)", ("ERROR", "INVALID_STATE")),
                ("SELECT public.claim_tokocrypto_stale_entry_cancel('ADV_INVALID_PARAM_1', 'w', 0)", ("ERROR",)),
                ("SELECT public.claim_tokocrypto_stale_entry_cancel('ADV_INVALID_PARAM_1', 'w', 301)", ("ERROR",)),
                ("SELECT public.claim_tokocrypto_stale_entry_cancel('926294631', 'w', 60)", ("INVALID_STATE",)),
                ("SELECT public.claim_tokocrypto_stale_entry_cancel('SUBMITTING_X', 'w', 60)", ("INVALID_STATE",)),
                (
                    "SELECT public.transition_tokocrypto_phase_a_entry('ADV_INVALID_PARAM_1', ARRAY['NEW'],"
                    " 'PARTIALLY_FILLED', 'OPEN', NULL, -1, 100, 100, 1795000000000, 0.001, FALSE, FALSE)",
                    ("ERROR", "INVALID_STATE"),
                ),
                (
                    "SELECT public.transition_tokocrypto_phase_a_entry('ADV_INVALID_PARAM_1', ARRAY['NEW'],"
                    " 'PARTIALLY_FILLED', 'OPEN', NULL, 'NaN'::NUMERIC, 100, 100, 1795000000000, 0.001, FALSE, FALSE)",
                    ("ERROR", "INVALID_STATE"),
                ),
            ):
                cur.execute(sql)
                raw = cur.fetchone()[0]
                payload = raw if isinstance(raw, dict) else json.loads(raw)
                self.assertIn(payload["status"], expected_statuses, f"{sql} -> {payload}")

            row = self._row("ADV_INVALID_PARAM_1")
            self.assertEqual(row["entry_status"], "NEW")
            self.assertEqual(row["entry_executed_qty"], Decimal("0"))
        finally:
            c.close()

    # ------------------------------------------------------------------
    # 9. Section 7: Real PostgreSQL restart + PostgREST restart + worker recovery
    # ------------------------------------------------------------------
    def test_08_section7_real_postgres_and_postgrest_restart_durable_recovery(self) -> None:
        self._seed("ADV_RESTART_FILL", symbol="SOL_IDR", entry_qty="1.000")
        self._seed("ADV_RESTART_CANCEL", symbol="ETH_IDR", entry_qty="1.000")

        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3:
            self.assertEqual(
                sbc.transition_tokocrypto_phase_a_entry(
                    "ADV_RESTART_FILL",
                    ["NEW"],
                    "PARTIALLY_FILLED",
                    executed_qty="0.400",
                    executed_quote_idr="400000",
                    entry_fill_price="1000000",
                    entry_fill_time=1795000000000,
                    step_size="0.001",
                )["status"],
                "UPDATED",
            )
            self.assertEqual(
                sbc.claim_tokocrypto_stale_entry_cancel("ADV_RESTART_CANCEL", "pre-restart-worker", lease_ttl_sec=1)[
                    "status"
                ],
                "CLAIMED",
            )

        # Real PostgreSQL fast restart + real PostgREST stop & start!
        from tests._pg_test_harness import record_postmaster_shm_metadata, run_pg_cmd

        self._stop_postgrest()
        run_pg_cmd(
            [
                str(PG_BIN_DIR / "pg_ctl"),
                "-D",
                str(self.data),
                "-l",
                str(self.tmp / "pg.log"),
                "-m",
                "fast",
                "-w",
                "restart",
            ],
            timeout=30.0,
        )
        record_postmaster_shm_metadata(self.tmp, self.data)
        self._start_postgrest()
        time.sleep(1.15)  # ensure pre-restart 1s cancel lease has expired

        # Fresh worker resumes over restarted PostgREST + PostgreSQL
        p1b, p2b, p3b = self._pgrst_env()
        with p1b, p2b, p3b, patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_write_readiness",
            return_value=(True, "OK"),
        ), patch("core.executors.tokocrypto_position_monitor._send_toko_telegram"), patch(
            "core.clients.tokocrypto_order_executor._send_toko_telegram"
        ):
            ex = _build_mock_exchange_client()

            def _det_router(_sym: str, oid: str) -> dict[str, Any]:
                if oid == "ADV_RESTART_FILL":
                    return {
                        "orderId": "ADV_RESTART_FILL",
                        "symbol": "SOL_IDR",
                        "status": 2,
                        "executedQty": "1.000",
                        "executedPrice": "1000000",
                        "executedQuoteQty": "1000000",
                        "cfxFee": "0",
                        "taxFee": "0",
                        "taxFeeAsset": "IDR",
                        "createTime": 1795000000000,
                        "time": 1795000005000,
                    }
                return {"orderId": "ADV_RESTART_CANCEL", "status": 3, "executedQty": "0", "executedQuoteQty": "0"}

            ex.get_order_detail.side_effect = _det_router
            ex.get_order_trades.return_value = [
                {
                    "tradeId": "SOL_T1",
                    "orderId": "ADV_RESTART_FILL",
                    "symbol": "SOL_IDR",
                    "qty": "1.000",
                    "price": "1000000",
                    "commission": "0",
                    "commissionAsset": "IDR",
                    "isBuyer": True,
                }
            ]
            ex._signed_post.return_value = {
                "code": 0,
                "data": {
                    "bOrderListId": "RESTART_LIST_1",
                    "orders": [
                        {"orderId": "RESTART_TP_1", "type": 1, "price": "1050000", "stopPrice": "0"},
                        {"orderId": "RESTART_SL_1", "type": 4, "price": "968000", "stopPrice": "970000"},
                    ],
                },
            }
            exec_w = TokocryptoOrderExecutor(ex, supervised=False, dry_run=False)
            mon_w = TokocryptoPositionMonitor(ex, exec_w, owner_id="post-restart-worker")

            mon_w._check_one(self._row("ADV_RESTART_FILL"), verbose=False)
            mon_w._check_one(self._row("ADV_RESTART_CANCEL"), verbose=False)

        row_fill = self._row("ADV_RESTART_FILL")
        self.assertEqual(row_fill["entry_status"], "FILLED")
        self.assertEqual(row_fill["oco_state"], "EXECUTING")
        self.assertEqual(row_fill["tp_order_id"], "RESTART_TP_1")
        self.assertEqual(row_fill["sl_order_id"], "RESTART_SL_1")

        row_canc = self._row("ADV_RESTART_CANCEL")
        self.assertEqual(row_canc["entry_status"], "CANCELED")
        self.assertEqual(row_canc["exit_status"], "CANCELED")
        self.assertGreaterEqual(row_canc["entry_cancel_reclaim_count"], 1)
        self.assertIsNone(row_canc["entry_cancel_token"])

    # ------------------------------------------------------------------
    # 9. V3 Section 5: Pre-existing historical terminal & incomplete rows migration compatibility
    # ------------------------------------------------------------------
    def test_09_v3_historical_rows_migration_rerun_and_trigger_compatibility(self) -> None:
        hist_db = "toko_v3_hist_mig"
        admin = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database="postgres"
        )
        try:
            admin.autocommit = True
            admin.cursor().execute(f'DROP DATABASE IF EXISTS "{hist_db}"')
            admin.cursor().execute(f'CREATE DATABASE "{hist_db}" OWNER phase_a_mig_admin')
        finally:
            admin.close()

        def _run_hist_psql(sql_file: Path, *, user: str = "phase_a_mig_admin") -> None:
            proc = subprocess.run(
                [
                    str(PG_BIN_DIR / "psql"),
                    "-h",
                    "127.0.0.1",
                    "-p",
                    str(self.port),
                    "-U",
                    user,
                    "-d",
                    hist_db,
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-f",
                    str(sql_file),
                ],
                capture_output=True,
                text=True,
            )
            if proc.returncode != 0:
                raise RuntimeError(f"psql {sql_file.name} on {hist_db} failed:\n{proc.stderr}")

        hc = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=hist_db
        )
        try:
            hc.autocommit = True
            cur = hc.cursor()
            cur.execute(
                """
                ALTER SCHEMA public OWNER TO phase_a_mig_admin;
                GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
                """
            )
            # 1. Apply legacy pre-Stage-2 schema (first 3 migrations)
            for f in CHAIN[:3]:
                _run_hist_psql(f)

            # 2. Install a pre-existing BEFORE UPDATE trigger to verify co-existence
            cur.execute(
                """
                CREATE OR REPLACE FUNCTION public.legacy_touch_marker()
                RETURNS TRIGGER LANGUAGE plpgsql AS $$
                BEGIN
                    RETURN NEW;
                END;
                $$;
                CREATE TRIGGER trg_legacy_touch_marker
                BEFORE UPDATE ON public."Toko_Crypto_Spot"
                FOR EACH ROW EXECUTE FUNCTION public.legacy_touch_marker();
                """
            )

            # 3. Seed historical rows: terminal exit states + incomplete accounting + Trade #35
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    id, symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_fill_price, entry_notional_idr,
                    exit_price, realized_pnl_idr, updated_at
                ) VALUES
                    (11, 'BTC_IDR', 'HIST_TP_1', 'FILLED', 'TP_HIT', 'TP_HIT',
                     0.05, 950000000, 950000000, 47500000, 1000000000, 2500000, '2026-01-10T00:00:00Z'),
                    (12, 'ETH_IDR', 'HIST_SL_INCOMP', 'FILLED', 'SL_HIT', NULL,
                     0.50, 45000000, NULL, NULL, 43000000, -1000000, '2026-01-11T00:00:00Z'),
                    (13, 'SOL_IDR', 'HIST_CANC_NULL', 'CANCELED', 'CANCELED', NULL,
                     NULL, NULL, NULL, NULL, NULL, NULL, '2026-01-12T00:00:00Z'),
                    (14, 'XRP_IDR', 'HIST_MC_ZERO', 'FILLED', 'MANUAL_CLOSED', '',
                     0, 10000, NULL, NULL, 10500, 0, '2026-01-13T00:00:00Z'),
                    (15, 'ADA_IDR', 'HIST_CLOSED_1', 'FILLED', 'CLOSED', '',
                     100, 8000, 8000, 800000, 8200, 20000, '2026-01-14T00:00:00Z'),
                    (16, 'DOGE_IDR', 'HIST_OPEN_INCOMP', 'FILLED', 'OPEN', NULL,
                     0, 2000, NULL, NULL, NULL, NULL, '2026-01-15T00:00:00Z'),
                    (35, 'VIRTUAL_IDR', '926294631', 'FILLED', 'OPEN', 'RECONCILIATION_REQUIRED',
                     3.1, 9501.0, NULL, 29453.1, NULL, NULL, '2026-01-16T00:00:00Z');
                """
            )

            snap_sql = """
                SELECT id, symbol, entry_order_id, entry_status, exit_status, oco_state,
                       entry_qty, entry_price, entry_fill_price, entry_notional_idr,
                       exit_price, realized_pnl_idr, updated_at
                FROM public."Toko_Crypto_Spot"
                ORDER BY id
            """
            cur.execute(snap_sql)
            before_rows = [tuple(r) for r in cur.fetchall()]

            # 4. Run Stage 2 + Phase A ownership migrations AND re-run both to prove idempotency
            _run_hist_psql(CHAIN[3])
            _run_hist_psql(CHAIN[4])
            _run_hist_psql(CHAIN[3])
            _run_hist_psql(CHAIN[4])

            # 5. Zero silent modification of any historical row (exact column-for-column match)
            cur.execute(snap_sql)
            after_rows = [tuple(r) for r in cur.fetchall()]
            self.assertEqual(before_rows, after_rows)

            # Verify Phase A columns were added as NULL without synthesizing fake historical fills
            cur.execute(
                """
                SELECT count(*) FROM public."Toko_Crypto_Spot"
                WHERE quantity_contract_version IS NOT NULL
                   OR entry_executed_qty IS NOT NULL
                   OR entry_executed_quote_idr IS NOT NULL
                """
            )
            self.assertEqual(tuple(cur.fetchone())[0], 0)

            # Verify both legacy trigger and Phase A guard trigger coexist + RLS remains enabled
            cur.execute(
                """
                SELECT tgname FROM pg_trigger
                WHERE tgrelid = 'public."Toko_Crypto_Spot"'::regclass AND NOT tgisinternal
                """
            )
            trig_names = {r[0] for r in cur.fetchall()}
            self.assertIn("trg_legacy_touch_marker", trig_names)
            self.assertIn("trg_toko_spot_phase_a_immutability", trig_names)

            cur.execute(
                """SELECT relrowsecurity FROM pg_class WHERE oid = 'public."Toko_Crypto_Spot"'::regclass"""
            )
            self.assertTrue(bool(tuple(cur.fetchone())[0]))

            # Non-superuser service_role still blocked from mutating historical terminal exit rows,
            # while historical OPEN row remains eligible for legitimate manual/exit resolution!
            cur.execute('GRANT SELECT, INSERT, UPDATE ON public."Toko_Crypto_Spot" TO service_role')
            hc_tx = pg8000.dbapi.connect(
                host="127.0.0.1", port=self.port, user="postgres", database=hist_db
            )
            try:
                hc_tx.autocommit = False
                txc = hc_tx.cursor()
                txc.execute("SET LOCAL ROLE service_role")
                with self.assertRaises(Exception) as term_err:
                    txc.execute(
                        """UPDATE public."Toko_Crypto_Spot" SET exit_status='SL_HIT' WHERE entry_order_id='HIST_TP_1'"""
                    )
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(term_err.exception))
                hc_tx.rollback()

                txc = hc_tx.cursor()
                txc.execute("SET LOCAL ROLE service_role")
                txc.execute(
                    """UPDATE public."Toko_Crypto_Spot"
                       SET exit_status='MANUAL_CLOSED', oco_state='MANUAL_CLOSED', exit_price=2100
                       WHERE entry_order_id='HIST_OPEN_INCOMP'"""
                )
                hc_tx.commit()
            finally:
                hc_tx.close()
        finally:
            hc.close()
            admin2 = pg8000.dbapi.connect(
                host="127.0.0.1", port=self.port, user="postgres", database="postgres"
            )
            try:
                admin2.autocommit = True
                admin2.cursor().execute(f'DROP DATABASE IF EXISTS "{hist_db}"')
            finally:
                admin2.close()

    # ------------------------------------------------------------------
    # 10. V3-03: Real PostgreSQL verify_tokocrypto_oco_claim CLAIM_EXPIRED vs skewed host clock
    # ------------------------------------------------------------------
    def test_10_v3_db_oco_claim_expired_blocks_delayed_oco_despite_skewed_host_clock(self) -> None:
        self._seed("V3_OCO_EXP_1", status="FILLED", oco="OCO_NOT_ATTEMPTED")
        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3, patch("core.clients.tokocrypto_order_executor._send_toko_telegram"):
            claim = sbc.claim_tokocrypto_oco_submission(
                "V3_OCO_EXP_1", "tok_v3_exp_12345678", owner="worker-v3-1"
            )
            self.assertEqual(claim["status"], "CLAIMED")

            # 1. Valid before TTL (< 25s): CONFIRMED with authoritative numeric claim_age_sec
            fresh_ver = sbc.verify_tokocrypto_oco_claim("V3_OCO_EXP_1", "tok_v3_exp_12345678")
            self.assertEqual(fresh_ver["status"], "CONFIRMED")
            self.assertIsNotNone(fresh_ver.get("claim_age_sec"))
            self.assertGreaterEqual(float(fresh_ver["claim_age_sec"]), 0.0)
            self.assertLess(float(fresh_ver["claim_age_sec"]), 25.0)

            # 2. Exact TTL boundary (oco_claimed_at = clock_timestamp() - 25s): CLAIM_EXPIRED
            c = self._conn()
            try:
                c.cursor().execute(
                    """UPDATE public."Toko_Crypto_Spot"
                       SET oco_claimed_at = clock_timestamp() - INTERVAL '25 seconds'
                       WHERE entry_order_id = 'V3_OCO_EXP_1'"""
                )
            finally:
                c.close()

            boundary_ver = sbc.verify_tokocrypto_oco_claim("V3_OCO_EXP_1", "tok_v3_exp_12345678")
            self.assertEqual(boundary_ver["status"], "CLAIM_EXPIRED")
            self.assertEqual(
                boundary_ver["reason"], "OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP"
            )
            self.assertGreaterEqual(float(boundary_ver["claim_age_sec"]), 25.0)

            # 3. Past TTL (26s) + skewed host clock (shifted -60s so claimed_at would look future/fresh locally):
            #    DB clock_timestamp() remains authoritative -> CLAIM_EXPIRED & place_oco blocked!
            c = self._conn()
            try:
                c.cursor().execute(
                    """UPDATE public."Toko_Crypto_Spot"
                       SET oco_claimed_at = clock_timestamp() - INTERVAL '26 seconds'
                       WHERE entry_order_id = 'V3_OCO_EXP_1'"""
                )
            finally:
                c.close()

            exp_ver = sbc.verify_tokocrypto_oco_claim("V3_OCO_EXP_1", "tok_v3_exp_12345678")
            self.assertEqual(exp_ver["status"], "CLAIM_EXPIRED")
            self.assertGreaterEqual(float(exp_ver["claim_age_sec"]), 26.0)

            ex = _build_mock_exchange_client()
            exec_w = TokocryptoOrderExecutor(ex, supervised=False, dry_run=False)
            oco_trade = {
                **self._row("V3_OCO_EXP_1"),
                "verified_net_qty": "1.000",
                "reconciliation_status": "PROVEN_BASE",
                "reconciliation_verified": True,
            }
            res_exp = exec_w.place_oco(oco_trade)
            self.assertIsNone(res_exp)
            ex._signed_post.assert_not_called()

            # 4. Missing timestamp (oco_claimed_at IS NULL while OCO_SUBMISSION_PENDING):
            #    verify_tokocrypto_oco_claim returns CLAIM_EXPIRED (claim_age_sec=None) & blocks place_oco!
            c = self._conn()
            try:
                c.cursor().execute(
                    """UPDATE public."Toko_Crypto_Spot"
                       SET oco_claimed_at = NULL
                       WHERE entry_order_id = 'V3_OCO_EXP_1'"""
                )
            finally:
                c.close()

            null_ts_ver = sbc.verify_tokocrypto_oco_claim("V3_OCO_EXP_1", "tok_v3_exp_12345678")
            self.assertEqual(null_ts_ver["status"], "CLAIM_EXPIRED")
            self.assertEqual(
                null_ts_ver["reason"], "OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP"
            )
            self.assertIsNone(null_ts_ver.get("claim_age_sec"))

            oco_trade_null_ts = {
                **self._row("V3_OCO_EXP_1"),
                "verified_net_qty": "1.000",
                "reconciliation_status": "PROVEN_BASE",
                "reconciliation_verified": True,
            }
            res_null = exec_w.place_oco(oco_trade_null_ts)
            self.assertIsNone(res_null)
            ex._signed_post.assert_not_called()

            # 5. Authoritative PostgreSQL row check: zero OCO leg IDs persisted
            db_after = self._row("V3_OCO_EXP_1")
            self.assertEqual(db_after["oco_state"], "OCO_SUBMISSION_PENDING")
            self.assertIsNone(db_after["tp_order_id"])
            self.assertIsNone(db_after["sl_order_id"])
            self.assertIsNone(db_after["b_order_list_id"])

    # ------------------------------------------------------------------
    # 11. V3-02 & V3-04: Concurrent Phase A.00 CAS escalation & concurrent _resolve_exit over PostgREST
    # ------------------------------------------------------------------
    def test_11_v3_concurrent_phase_a00_cas_and_concurrent_exit_immutability_e2e(self) -> None:
        # Part A: Two monitors concurrently inspect an interrupted SUBMITTING_ row -> <= 1 alert!
        c = self._conn()
        try:
            c.cursor().execute(
                """INSERT INTO public."Toko_Crypto_Spot" (
                       symbol, entry_order_id, entry_status, exit_status, oco_state,
                       entry_qty, entry_price, entry_notional_idr, updated_at
                   ) VALUES (
                       'BTC_IDR', 'SUBMITTING_v3_cas_race', 'RECONCILIATION_REQUIRED', 'OPEN',
                       'ENTRY_SUBMISSION_UNKNOWN', 0.100, 1000000, 100000,
                       clock_timestamp() - INTERVAL '5 seconds'
                   )"""
            )
        finally:
            c.close()

        a00_alerts: list[str] = []
        a00_lock = threading.Lock()
        barrier_a = threading.Barrier(2)

        def _capture_a00_tg(msg: str) -> None:
            with a00_lock:
                a00_alerts.append(msg)

        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3, patch(
            "core.executors.tokocrypto_position_monitor._send_toko_telegram",
            side_effect=_capture_a00_tg,
        ):
            snap = dict(self._row("SUBMITTING_v3_cas_race"))
            snap["updated_at"] = snap["updated_at"].isoformat()

            def _mon_a00(wid: str) -> None:
                ex = _build_mock_exchange_client()
                ex.get_open_orders.return_value = [{"orderId": "LIVE_909"}]
                mon = TokocryptoPositionMonitor(
                    ex, TokocryptoOrderExecutor(ex, supervised=False, dry_run=False), owner_id=wid
                )
                barrier_a.wait(timeout=5)
                mon._check_one(dict(snap), verbose=False)

            ta1 = threading.Thread(target=_mon_a00, args=("m1",))
            ta2 = threading.Thread(target=_mon_a00, args=("m2",))
            ta1.start()
            ta2.start()
            ta1.join(timeout=8)
            ta2.join(timeout=8)

        self.assertEqual(len(a00_alerts), 1, f"Expected exactly 1 Phase A.00 alert, got {a00_alerts}")
        row_a00 = self._row("SUBMITTING_v3_cas_race")
        self.assertEqual(row_a00["oco_state"], "RECONCILIATION_REQUIRED")

        # Part B: Two monitors concurrently resolve exit (TP_HIT vs SL_HIT) on same FILLED row ->
        # PostgreSQL terminal trigger allows 1 winner; loser catches OWNERSHIP_CONTRACT_VIOLATION cleanly,
        # emits 0 duplicate alerts, and raises 0 unhandled exceptions!
        c = self._conn()
        try:
            c.cursor().execute(
                """INSERT INTO public."Toko_Crypto_Spot"
                   (symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr, tp_price, sl_price,
                    entry_executed_qty, entry_executed_quote_idr, entry_fill_price,
                    quantity_contract_version)
                   VALUES ('BTC_IDR', 'V3_CONC_EXIT_1', 'FILLED', 'OPEN', 'EXECUTING',
                           1.000, 1000000, 1000000, 1050000, 970000,
                           1.000, 1000000, 1000000, 1)"""
            )
        finally:
            c.close()
        oe_mod.mark_entry_submission_active("BTC_IDR")
        exit_alerts: list[str] = []
        exit_errors: list[Exception] = []
        barrier_b = threading.Barrier(2)

        def _capture_exit_tg(msg: str) -> None:
            with a00_lock:
                exit_alerts.append(msg)

        p4, p5, p6 = self._pgrst_env()
        with p4, p5, p6, patch(
            "core.executors.tokocrypto_position_monitor._send_toko_telegram",
            side_effect=_capture_exit_tg,
        ):
            base_trade = dict(self._row("V3_CONC_EXIT_1"))

            def _mon_exit(state_name: str, px: float) -> None:
                try:
                    ex = _build_mock_exchange_client()
                    mon = TokocryptoPositionMonitor(
                        ex, TokocryptoOrderExecutor(ex, supervised=False, dry_run=False)
                    )
                    barrier_b.wait(timeout=5)
                    mon._resolve_exit(
                        dict(base_trade),
                        {
                            "state": state_name,
                            "exit_price": px,
                            "raw_tp": {"executedQty": "0.998", "time": 1795000100000},
                            "raw_sl": {"executedQty": "0.998", "time": 1795000100000},
                        },
                    )
                except Exception as exc:
                    exit_errors.append(exc)

            tb1 = threading.Thread(target=_mon_exit, args=("TP_HIT", 1_050_000.0))
            tb2 = threading.Thread(target=_mon_exit, args=("SL_HIT", 970_000.0))
            tb1.start()
            tb2.start()
            tb1.join(timeout=8)
            tb2.join(timeout=8)

        self.assertEqual(exit_errors, [])
        self.assertEqual(len(exit_alerts), 1, f"Expected exactly 1 exit alert, got {exit_alerts}")
        self.assertNotIn("BTC_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)
        final_exit_row = self._row("V3_CONC_EXIT_1")
        self.assertIn(final_exit_row["exit_status"], ("TP_HIT", "SL_HIT"))
        if final_exit_row["exit_status"] == "TP_HIT":
            # 0.998 * 1,050,000 - 1,000,000 = +47,900.00 IDR
            self.assertAlmostEqual(float(final_exit_row["realized_pnl_idr"]), 47_900.0, places=2)
        else:
            # 0.998 * 970,000 - 1,000,000 = -31,940.00 IDR
            self.assertAlmostEqual(float(final_exit_row["realized_pnl_idr"]), -31_940.0, places=2)

    # ------------------------------------------------------------------
    # 12. V5-02 & V5-04: Real active-cluster SIGTERM cleanup + post-FOR-UPDATE OCO lease TTL
    # ------------------------------------------------------------------
    def test_12_v5_active_cluster_sigterm_and_post_lock_oco_claim_ttl(self) -> None:
        import signal as sig_mod
        from tests._pg_test_harness import (
            _is_pid_alive,
            _parse_ipcs_shm_rows,
            stop_and_cleanup_postgres,
        )

        # Part A: Spawn child Python process with a real active PostgreSQL 17 cluster,
        # terminate it with SIGTERM while active (Scenario #6), and verify 0 leaked
        # processes, 0 leftover directories, 0 leaked SysV segments, and idempotent 3x teardown.
        child_port = _free_port()
        child_code = f"""
import json, sys, tempfile, time
from pathlib import Path
sys.path.insert(0, {str(REPO)!r})
from tests._pg_test_harness import (
    LIGHTWEIGHT_PG_SERVER_FLAGS,
    prepare_pgdata_dir,
    record_postmaster_shm_metadata,
    run_pg_cmd,
)
pg_bin = Path({str(PG_BIN_DIR)!r})
tmp = Path(tempfile.mkdtemp(prefix="toko_adv_v2_pg_sigterm_"))
pgdata = tmp / "data"
ino = prepare_pgdata_dir(pgdata, tmpdir=tmp, pg_bin_dir=pg_bin)
run_pg_cmd([str(pg_bin / "initdb"), "-D", str(pgdata), "-U", "postgres", "-A", "trust", "--no-sync"], timeout=45.0)
run_pg_cmd([
    str(pg_bin / "pg_ctl"), "-D", str(pgdata), "-l", str(tmp / "pg.log"),
    "-o", f"-k {{tmp}} -h 127.0.0.1 -p {child_port} {{LIGHTWEIGHT_PG_SERVER_FLAGS}}",
    "-w", "start",
], timeout=30.0)
meta = record_postmaster_shm_metadata(tmp, pgdata)
print(json.dumps({{"tmpdir": str(tmp), "pgdata": str(pgdata), "pgdata_inode": ino, **meta}}), flush=True)
while True:
    time.sleep(0.2)
"""
        proc = subprocess.Popen(
            [sys.executable, "-c", child_code],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        child_info: dict[str, Any] = {}
        try:
            import select

            rlist, _, _ = select.select([proc.stdout], [], [], 25.0) if proc.stdout else ([], [], [])
            self.assertTrue(rlist, "Timed out waiting 25s for child cluster readiness JSON")
            ready_line = proc.stdout.readline().strip() if proc.stdout else ""
            if not ready_line:
                proc.wait(timeout=5.0)
                err_txt = proc.stderr.read() if proc.stderr else ""
                self.fail(f"Child failed to boot cluster: {err_txt}")
            child_info = json.loads(ready_line)
            pm_pid = int(child_info["postmaster_pid"])
            shm_id = int(child_info["shm_id"])
            child_tmp = Path(child_info["tmpdir"])
            child_pgdata = Path(child_info["pgdata"])

            self.assertTrue(_is_pid_alive(pm_pid))
            self.assertTrue(child_tmp.exists())
            ipcs_before = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, check=True)
            live_ids_before = {r["shmid"] for r in _parse_ipcs_shm_rows(ipcs_before.stdout)}
            self.assertIn(shm_id, live_ids_before)

            # Terminate child while cluster is active!
            proc.send_signal(sig_mod.SIGTERM)
            rc = proc.wait(timeout=15.0)
            self.assertEqual(rc, 128 + sig_mod.SIGTERM)

            self.assertFalse(_is_pid_alive(pm_pid), f"Postmaster {pm_pid} survived SIGTERM cleanup")
            self.assertFalse(child_tmp.exists(), f"Temp directory {child_tmp} survived SIGTERM cleanup")
            ipcs_after = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, check=True)
            live_ids_after = {r["shmid"] for r in _parse_ipcs_shm_rows(ipcs_after.stdout)}
            self.assertNotIn(shm_id, live_ids_after)

            # Scenario #7: Repeated cleanup calls (3x) must be completely idempotent
            for _ in range(3):
                stop_and_cleanup_postgres(
                    pg_bin_dir=PG_BIN_DIR,
                    pgdata=child_pgdata,
                    tmpdir=child_tmp,
                    pgdata_inode=int(child_info["pgdata_inode"]),
                )
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5.0)
            if child_info.get("tmpdir"):
                stop_and_cleanup_postgres(
                    pg_bin_dir=PG_BIN_DIR,
                    pgdata=Path(child_info["pgdata"]),
                    tmpdir=Path(child_info["tmpdir"]),
                    pgdata_inode=int(child_info["pgdata_inode"]),
                )

        # Part B (V5-04): Two-connection FOR UPDATE lock wait across the 25s OCO claim TTL boundary.
        # Claim starts at age ~24.45s (< 25s before lock wait), Conn 1 holds FOR UPDATE for 0.70s so
        # lock acquisition finishes at ~25.15s (>= 25s). Post-lock clock_timestamp() MUST reject as CLAIM_EXPIRED!
        c = self._conn()
        try:
            c.cursor().execute(
                """INSERT INTO public."Toko_Crypto_Spot"
                   (symbol, entry_order_id, entry_status, exit_status, oco_state,
                    oco_claim_token, oco_claim_owner, oco_claimed_at,
                    entry_qty, entry_price, entry_notional_idr, tp_price, sl_price,
                    entry_executed_qty, entry_executed_quote_idr, entry_fill_price,
                    quantity_contract_version)
                   VALUES ('BTC_IDR', 'V5_LOCK_WAIT_TTL_1', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                           'v5-lock-ttl-tok', 'worker-ttl', clock_timestamp() - INTERVAL '24.45 seconds',
                           1.000, 1000000, 1000000, 1050000, 970000,
                           1.000, 1000000, 1000000, 1)"""
            )
        finally:
            c.close()

        lock_acquired = threading.Event()
        verify_out: dict[str, Any] = {}

        def _hold_row_lock() -> None:
            conn_lock = self._conn(autocommit=False)
            try:
                cur = conn_lock.cursor()
                cur.execute(
                    'SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s FOR UPDATE',
                    ("V5_LOCK_WAIT_TTL_1",),
                )
                lock_acquired.set()
                time.sleep(0.75)
                conn_lock.commit()
            finally:
                conn_lock.close()

        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3:
            tl = threading.Thread(target=_hold_row_lock)
            tl.start()
            self.assertTrue(lock_acquired.wait(timeout=5.0))
            verify_out = sbc.verify_tokocrypto_oco_claim("V5_LOCK_WAIT_TTL_1", "v5-lock-ttl-tok")
            tl.join(timeout=5.0)

        self.assertEqual(verify_out["status"], "CLAIM_EXPIRED", f"Unexpected verify_out: {verify_out}")
        self.assertGreaterEqual(float(verify_out["claim_age_sec"]), 25.0)

    # ------------------------------------------------------------------
    # 13. V6-01 & V6-04: Real test-owned SysV IPC race/ownership + real PG OCO exact 25s & split-brain
    # ------------------------------------------------------------------
    def test_13_v6_real_sysv_ipc_ownership_and_oco_exact_25s_and_concurrent_finalize(self) -> None:
        import ctypes
        from datetime import datetime, timedelta, timezone
        import tests._pg_test_harness as harness

        # Part A: Real kernel SysV IPC segment (test-owned 56-byte segment via libc shmget/shmat/shmdt/shmctl)
        libc = ctypes.CDLL(None)
        libc.shmget.argtypes = [ctypes.c_long, ctypes.c_size_t, ctypes.c_int]
        libc.shmget.restype = ctypes.c_int
        libc.shmat.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_int]
        libc.shmat.restype = ctypes.c_void_p
        libc.shmdt.argtypes = [ctypes.c_void_p]
        libc.shmdt.restype = ctypes.c_int
        libc.shmctl.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        libc.shmctl.restype = ctypes.c_int

        IPC_CREAT = 0o1000
        IPC_EXCL = 0o2000
        IPC_RMID = 0

        ipcs_base = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, check=True)
        baseline_ids = {r["shmid"] for r in harness._parse_ipcs_shm_rows(ipcs_base.stdout)}

        with tempfile.TemporaryDirectory() as scan_root_str:
            scan_root = Path(scan_root_str)
            prev_override = harness._AUDIT_LOG_FILE_OVERRIDE
            harness._AUDIT_LOG_FILE_OVERRIDE = scan_root / "v6_real_ipc_audit.jsonl"
            cand = scan_root / "toko_adv_v2_pg_v6realipc"
            cand.mkdir(mode=0o700)
            pgd = cand / "data"
            pgdata_ino = harness.prepare_pgdata_dir(pgd, tmpdir=cand)

            # Allocate test-owned 56-byte SysV segment in a short-lived child process that exits
            # immediately so kernel `shmid_ds.shm_cpid` is a genuinely dead child PID (matching a
            # crashed `initdb` / `postmaster`), while also verifying a live `cpid` fails closed!
            alloc_res = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import ctypes, sys; libc = ctypes.CDLL(None); "
                        "libc.shmget.argtypes = [ctypes.c_long, ctypes.c_size_t, ctypes.c_int]; "
                        "libc.shmget.restype = ctypes.c_int; "
                        f"sid = libc.shmget({int(pgdata_ino)}, 56, {IPC_CREAT | IPC_EXCL | 0o600}); "
                        "print(sid); sys.exit(0 if sid >= 0 else 1)"
                    ),
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            shmid = int(alloc_res.stdout.strip())
            self.assertGreaterEqual(shmid, 0, "Failed to allocate test-owned 56-byte SysV segment")
            attached_ptr: int | None = None
            try:
                # Set dead creator_pid in metadata
                meta_p = cand / harness._META_FILENAME
                meta = json.loads(meta_p.read_text(encoding="utf-8"))
                meta["creator_pid"] = 999_999_977
                meta["creator_lstart"] = None
                harness._write_harness_metadata_atomic(cand, meta)

                # A1: While attached (`NATTCH == 1`), reclamation MUST NOT delete the segment!
                ptr = libc.shmat(shmid, None, 0)
                self.assertNotEqual(ptr, ctypes.c_void_p(-1).value)
                attached_ptr = ptr
                res_attached = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=scan_root)
                self.assertEqual(res_attached["reclaimed_shm"], 0)

                # A2: Detach (`NATTCH == 0`, `LPID != 0`, `ATIME != no-entry`): without `shm_id` in meta,
                # pre-postmaster virgin check (`LPID == 0`) MUST still refuse reclamation!
                self.assertEqual(libc.shmdt(ctypes.c_void_p(attached_ptr)), 0)
                attached_ptr = None
                # Re-create cand if A1 removed empty dir?Wait: A1 had no matched unattached row so A1 removed empty dir!
                cand.mkdir(mode=0o700, exist_ok=True)
                pgd.mkdir(mode=0o700, exist_ok=True)
                meta["tmpdir_inode"] = os.lstat(cand).st_ino
                meta["pgdata_inode"] = os.lstat(pgd).st_ino
                harness._write_harness_metadata_atomic(cand, meta)

                res_nonvirgin = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=scan_root)
                self.assertEqual(res_nonvirgin["reclaimed_shm"], 0)

                # A3: Once exact `(shm_key, shm_id)` from `postmaster.pid` is recorded in signed metadata
                # and both creator & postmaster are dead, reclamation removes ONLY `shmid`!
                cand.mkdir(mode=0o700, exist_ok=True)
                pgd.mkdir(mode=0o700, exist_ok=True)
                meta["tmpdir_inode"] = os.lstat(cand).st_ino
                meta["pgdata_inode"] = os.lstat(pgd).st_ino
                meta["shm_key"] = int(pgdata_ino)
                meta["shm_id"] = int(shmid)
                harness._write_harness_metadata_atomic(cand, meta)

                res_exact = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=scan_root)
                self.assertEqual(res_exact, {"reclaimed_shm": 1, "removed_empty_dirs": 1})
                shmid = -1  # reclaimed!

                ipcs_after = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, check=True)
                after_ids = {r["shmid"] for r in harness._parse_ipcs_shm_rows(ipcs_after.stdout)}
                # External IPC segments MUST be 100% identical to baseline!
                self.assertEqual(after_ids, baseline_ids)
            finally:
                harness._AUDIT_LOG_FILE_OVERRIDE = prev_override
                if attached_ptr is not None:
                    libc.shmdt(ctypes.c_void_p(attached_ptr))
                if shmid >= 0:
                    libc.shmctl(shmid, IPC_RMID, None)

        # Part B: Real PostgreSQL exact 25.0s boundary, clock-skewed peer monitor preservation,
        # concurrent finalize vs verify, and finalize on terminal closed row (`INVALID_STATE`).
        c = self._conn()
        try:
            cur = c.cursor()
            cur.execute(
                """INSERT INTO public."Toko_Crypto_Spot"
                   (symbol, entry_order_id, entry_status, exit_status, oco_state,
                    oco_claim_token, oco_claim_owner, oco_claimed_at,
                    entry_qty, entry_price, entry_notional_idr, tp_price, sl_price,
                    entry_executed_qty, entry_executed_quote_idr, entry_fill_price,
                    entry_fill_time, quantity_contract_version)
                   VALUES
                   ('BTC_IDR', 'V6_EXACT_25S', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_exact_25s', 'w1', pg_catalog.clock_timestamp() - INTERVAL '25 seconds',
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('ETH_IDR', 'V6_FRESH_LIVE', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_fresh_live', 'w_live', pg_catalog.clock_timestamp(),
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('SOL_IDR', 'V6_RACE_FIN_VER', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_race_fv', 'w_fv', pg_catalog.clock_timestamp(),
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('AVAX_IDR', 'V6_TERM_FIN', 'FILLED', 'TP_HIT', 'OCO_SUBMISSION_PENDING',
                    'tok_term_fin', 'w_term', pg_catalog.clock_timestamp(),
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1)"""
            )
        finally:
            c.close()

        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3, patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_write_readiness",
            return_value=(True, "OK"),
        ), patch("core.executors.tokocrypto_position_monitor._send_toko_telegram"):
            # B1: Exact 25s boundary -> CLAIM_EXPIRED
            v_25 = sbc.verify_tokocrypto_oco_claim("V6_EXACT_25S", "tok_exact_25s")
            self.assertEqual(v_25["status"], "CLAIM_EXPIRED")
            self.assertGreaterEqual(float(v_25["claim_age_sec"]), 25.0)

            # B2: Monitor with skewed snapshot timestamp (-45s) checks real PostgreSQL, sees CONFIRMED,
            # and preserves `tok_fresh_live`!
            ex = _build_mock_exchange_client()
            mon = TokocryptoPositionMonitor(
                ex, TokocryptoOrderExecutor(ex, supervised=False, dry_run=False), owner_id="skewed-peer"
            )
            skewed_snap = {
                **self._row("V6_FRESH_LIVE"),
                "oco_claimed_at": (datetime.now(timezone.utc) - timedelta(seconds=45)).isoformat(),
            }
            mon._check_one(skewed_snap, verbose=False)
            after_live = self._row("V6_FRESH_LIVE")
            self.assertEqual(after_live["oco_state"], "OCO_SUBMISSION_PENDING")
            self.assertEqual(after_live["oco_claim_token"], "tok_fresh_live")

            # B3: Concurrent finalize vs verify over PostgREST serializes cleanly via FOR UPDATE
            bar = threading.Barrier(2)
            out_fin: dict[str, Any] = {}
            out_ver: dict[str, Any] = {}

            def _do_fin() -> None:
                bar.wait(timeout=5.0)
                out_fin.update(
                    sbc.finalize_tokocrypto_oco_claim(
                        "V6_RACE_FIN_VER",
                        "tok_race_fv",
                        "EXECUTING",
                        b_order_list_id="V6_L1",
                        tp_order_id="V6_TP1",
                        sl_order_id="V6_SL1",
                    )
                )

            def _do_ver() -> None:
                bar.wait(timeout=5.0)
                out_ver.update(sbc.verify_tokocrypto_oco_claim("V6_RACE_FIN_VER", "tok_race_fv"))

            tf = threading.Thread(target=_do_fin)
            tv = threading.Thread(target=_do_ver)
            tf.start()
            tv.start()
            tf.join(timeout=8.0)
            tv.join(timeout=8.0)

            self.assertEqual(out_fin.get("status"), "FINALIZED")
            self.assertIn(out_ver.get("status"), ("CONFIRMED", "STALE_OR_UNCONFIRMED"))
            settled_fv = self._row("V6_RACE_FIN_VER")
            self.assertEqual(settled_fv["oco_state"], "EXECUTING")
            self.assertIsNone(settled_fv["oco_claim_token"])

            # B4: Finalize on already-terminal exit row returns deterministic INVALID_STATE
            term_fin = sbc.finalize_tokocrypto_oco_claim("V6_TERM_FIN", "tok_term_fin", "EXECUTING")
            self.assertEqual(term_fin["status"], "INVALID_STATE")
            self.assertEqual(term_fin["reason"], "ENTRY_NOT_FILLED_OR_EXIT_CLOSED")

    # ------------------------------------------------------------------
    # 14. V7-01 & V7-03: Multiprocess real SysV IPC reclamation + Complete 9-Scenario Real-PG OCO Race Matrix
    # ------------------------------------------------------------------
    def test_14_v7_oco_full_9_race_matrix_and_multiprocess_real_sysv_reclamation(self) -> None:
        import ctypes
        from datetime import datetime, timedelta, timezone
        import tests._pg_test_harness as harness

        libc = ctypes.CDLL(None)
        libc.shmctl.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        libc.shmctl.restype = ctypes.c_int
        IPC_CREAT = 0o1000
        IPC_EXCL = 0o2000
        IPC_RMID = 0

        # Part A: Concurrent two-process real SysV IPC reclamation (`fcntl.flock` serialized)
        ipcs_before = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, check=True)
        baseline_ids = {r["shmid"] for r in harness._parse_ipcs_shm_rows(ipcs_before.stdout)}
        repo_root = str(Path(__file__).resolve().parents[1])

        with tempfile.TemporaryDirectory() as mp_root_str:
            mp_root = Path(mp_root_str)
            lock_file = mp_root / "v7_mp_ipc.lock"
            audit_file = mp_root / "v7_mp_audit.jsonl"
            cand = mp_root / "toko_adv_v2_pg_v7mp"
            cand.mkdir(mode=0o700)
            pgd = cand / "data"
            pgdata_ino = harness.prepare_pgdata_dir(pgd, tmpdir=cand)
            harness._ACTIVE_CLUSTERS.pop(str(cand), None)

            # Dead-child test segment (56 bytes, mode 0600)
            alloc_mp = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import ctypes, sys; libc = ctypes.CDLL(None); "
                        "libc.shmget.argtypes = [ctypes.c_long, ctypes.c_size_t, ctypes.c_int]; "
                        "libc.shmget.restype = ctypes.c_int; "
                        f"sid = libc.shmget({int(pgdata_ino)}, 56, {IPC_CREAT | IPC_EXCL | 0o600}); "
                        "print(sid); sys.exit(0 if sid >= 0 else 1)"
                    ),
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            mp_shmid = int(alloc_mp.stdout.strip())
            try:
                meta = json.loads((cand / harness._META_FILENAME).read_text(encoding="utf-8"))
                meta["creator_pid"] = 999_999_961
                meta["creator_lstart"] = None
                meta["shm_key"] = int(pgdata_ino)
                meta["shm_id"] = int(mp_shmid)
                harness._write_harness_metadata_atomic(cand, meta)

                out1 = mp_root / "r1.json"
                out2 = mp_root / "r2.json"
                reclaim_script = (
                    "import json, pathlib, sys\n"
                    f"sys.path.insert(0, {repo_root!r})\n"
                    "import tests._pg_test_harness as h\n"
                    "h._IPC_LOCK_FILE_OVERRIDE = pathlib.Path(sys.argv[1])\n"
                    "h._AUDIT_LOG_FILE_OVERRIDE = pathlib.Path(sys.argv[2])\n"
                    "res = h.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=pathlib.Path(sys.argv[3]))\n"
                    "pathlib.Path(sys.argv[4]).write_text(json.dumps(res))\n"
                )
                p1_proc = subprocess.Popen(
                    [sys.executable, "-c", reclaim_script, str(lock_file), str(audit_file), str(mp_root), str(out1)]
                )
                p2_proc = subprocess.Popen(
                    [sys.executable, "-c", reclaim_script, str(lock_file), str(audit_file), str(mp_root), str(out2)]
                )
                self.assertEqual(p1_proc.wait(timeout=10.0), 0)
                self.assertEqual(p2_proc.wait(timeout=10.0), 0)

                r1 = json.loads(out1.read_text(encoding="utf-8"))
                r2 = json.loads(out2.read_text(encoding="utf-8"))
                self.assertEqual(r1["reclaimed_shm"] + r2["reclaimed_shm"], 1, f"Expected 1 total reclaim: {r1} vs {r2}")
                mp_shmid = -1
                audit_entries = [
                    json.loads(line)
                    for line in audit_file.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
                self.assertEqual(
                    [e for e in audit_entries if e.get("decision") == "RECLAIM_FAILED"],
                    [],
                    f"Concurrent processes raced ipcrm without serialization: {audit_entries}",
                )
                ipcs_after = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, check=True)
                self.assertEqual(
                    {r["shmid"] for r in harness._parse_ipcs_shm_rows(ipcs_after.stdout)},
                    baseline_ids,
                )
            finally:
                if mp_shmid >= 0:
                    libc.shmctl(mp_shmid, IPC_RMID, None)

        # Part B: All 9 V7 Section 3 OCO Claim & Terminal Exit Races on Real PostgreSQL 17 + PostgREST
        c = self._conn()
        try:
            cur = c.cursor()
            cur.execute(
                """INSERT INTO public."Toko_Crypto_Spot"
                   (symbol, entry_order_id, entry_status, exit_status, oco_state,
                    oco_claim_token, oco_claim_owner, oco_claimed_at,
                    entry_qty, entry_price, entry_notional_idr, tp_price, sl_price,
                    entry_executed_qty, entry_executed_quote_idr, entry_fill_price,
                    entry_fill_time, quantity_contract_version)
                   VALUES
                   ('BTC_IDR', 'V7_R1_CLAIM', 'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED',
                    NULL, NULL, NULL,
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('ETH_IDR', 'V7_R2_EXP_LOCK', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_r2_a', 'worker-a', pg_catalog.clock_timestamp() - INTERVAL '29.2 seconds',
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('SOL_IDR', 'V7_R3_NEG_SKEW', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_r3_neg', 'worker-crashed', pg_catalog.clock_timestamp() - INTERVAL '35 seconds',
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('ADA_IDR', 'V7_R4_UNFILLED', 'NEW', 'OPEN', '',
                    NULL, NULL, NULL,
                    10.0, 100000, 1000000, 106000, 96000, 0, 0, NULL, NULL, 1),
                   ('DOT_IDR', 'V7_R5_TERM_WAIT', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_r5_wait', 'worker-a', pg_catalog.clock_timestamp(),
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('XRP_IDR', 'V7_R6_FIN_VS_EXIT', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_r6_race', 'worker-a', pg_catalog.clock_timestamp(),
                    100.0, 10000, 1000000, 10600, 9700, 100.0, 1000000, 10000, 1795000000000, 1),
                   ('AVAX_IDR', 'V7_R7_STALE_TOK', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_r7_newer_b', 'worker-b', pg_catalog.clock_timestamp(),
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('LINK_IDR', 'V7_R8_NULL_TS', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_r8_null', 'worker-null', NULL,
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1),
                   ('NEAR_IDR', 'V7_R9_REPEAT_FIN', 'FILLED', 'OPEN', 'OCO_SUBMISSION_PENDING',
                    'tok_r9_once', 'worker-once', pg_catalog.clock_timestamp(),
                    1.0, 1000000, 1000000, 1050000, 970000, 1.0, 1000000, 1000000, 1795000000000, 1)"""
            )
        finally:
            c.close()

        p1, p2, p3 = self._pgrst_env()
        with p1, p2, p3, patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_write_readiness",
            return_value=(True, "OK"),
        ), patch("core.executors.tokocrypto_position_monitor._send_toko_telegram"):
            ex = _build_mock_exchange_client()
            mon = TokocryptoPositionMonitor(
                ex, TokocryptoOrderExecutor(ex, supervised=False, dry_run=False), owner_id="worker-b"
            )

            # Race 1: Worker A claims; Worker B verifies & attempts competing claim
            c_a = sbc.claim_tokocrypto_oco_submission("V7_R1_CLAIM", "tok_r1_a", owner="worker-a")
            self.assertEqual(c_a["status"], "CLAIMED")
            c_b = sbc.claim_tokocrypto_oco_submission("V7_R1_CLAIM", "tok_r1_b", owner="worker-b")
            self.assertEqual(c_b["status"], "ALREADY_CLAIMED")
            self.assertEqual(sbc.verify_tokocrypto_oco_claim("V7_R1_CLAIM", "tok_r1_a")["status"], "CONFIRMED")
            self.assertEqual(
                sbc.verify_tokocrypto_oco_claim("V7_R1_CLAIM", "tok_r1_b")["status"], "STALE_OR_UNCONFIRMED"
            )

            # Race 2: Worker A claim expires across 30s while Worker B checks under FOR UPDATE lock;
            # Monitor B escalates to RECONCILIATION_REQUIRED and fences Worker A!
            lock_conn_r2 = self._conn(autocommit=False)
            r2_locked = threading.Event()
            try:
                def _hold_r2():
                    cur2 = lock_conn_r2.cursor()
                    cur2.execute(
                        'SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s FOR UPDATE',
                        ("V7_R2_EXP_LOCK",),
                    )
                    r2_locked.set()
                    time.sleep(1.1)  # Pushes 29.2s -> >30.3s across FOR UPDATE wait!
                    lock_conn_r2.commit()

                th_r2 = threading.Thread(target=_hold_r2)
                th_r2.start()
                self.assertTrue(r2_locked.wait(timeout=3.0))
                mon._check_one(self._row("V7_R2_EXP_LOCK"), verbose=False)
                th_r2.join(timeout=5.0)
            finally:
                lock_conn_r2.close()
            self.assertEqual(self._row("V7_R2_EXP_LOCK")["oco_state"], "RECONCILIATION_REQUIRED")
            self.assertIsNone(self._row("V7_R2_EXP_LOCK")["oco_claim_token"])
            self.assertEqual(
                sbc.finalize_tokocrypto_oco_claim("V7_R2_EXP_LOCK", "tok_r2_a", "EXECUTING")["status"],
                "STALE_OWNER",
            )

            # Race 3: Negative local clock skew (-25s behind PostgreSQL: snapshot timestamp looks only
            # 10s old locally, while DB `oco_claimed_at` is 35s expired) -> Monitor B queries PostgreSQL
            # `verify_tokocrypto_oco_claim` and escalates to RECONCILIATION_REQUIRED!
            neg_skew_snap = {
                **self._row("V7_R3_NEG_SKEW"),
                "oco_claimed_at": (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat(),
            }
            mon._check_one(neg_skew_snap, verbose=False)
            self.assertEqual(self._row("V7_R3_NEG_SKEW")["oco_state"], "RECONCILIATION_REQUIRED")
            self.assertIsNone(self._row("V7_R3_NEG_SKEW")["oco_claim_token"])

            # Race 4: Entry changes from unfilled (`NEW`) -> `FILLED` during claim/verification
            pre_claim = sbc.claim_tokocrypto_oco_submission("V7_R4_UNFILLED", "tok_r4_early", owner="worker-a")
            self.assertEqual(pre_claim["status"], "INVALID_STATE")
            self.assertEqual(pre_claim["reason"], "ENTRY_NOT_FILLED_OR_EXIT_CLOSED")
            pre_ver = sbc.verify_tokocrypto_oco_claim("V7_R4_UNFILLED", "tok_r4_early")
            self.assertEqual(pre_ver["status"], "STALE_OR_UNCONFIRMED")

            tr_fill = sbc.transition_tokocrypto_phase_a_entry(
                "V7_R4_UNFILLED",
                ["NEW"],
                "FILLED",
                target_oco_state="OCO_NOT_ATTEMPTED",
                executed_qty="10.000",
                executed_quote_idr="1000000",
                entry_fill_price="100000",
                entry_fill_time=1795000001000,
                step_size="0.001",
                fee_verified=True,
            )
            self.assertEqual(tr_fill["status"], "UPDATED")
            post_claim = sbc.claim_tokocrypto_oco_submission("V7_R4_UNFILLED", "tok_r4_post", owner="worker-a")
            self.assertEqual(post_claim["status"], "CLAIMED")
            self.assertEqual(sbc.verify_tokocrypto_oco_claim("V7_R4_UNFILLED", "tok_r4_post")["status"], "CONFIRMED")

            # Race 5: Exit becomes terminal (`TP_HIT`) WHILE `finalize_tokocrypto_oco_claim` is blocked
            # waiting on PostgreSQL `SELECT ... FOR UPDATE`!
            lock_conn_r5 = self._conn(autocommit=False)
            r5_locked = threading.Event()
            r5_fin_out: dict[str, Any] = {}
            try:
                cur5 = lock_conn_r5.cursor()
                cur5.execute(
                    'SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s FOR UPDATE',
                    ("V7_R5_TERM_WAIT",),
                )
                cur5.execute(
                    """UPDATE public."Toko_Crypto_Spot"
                          SET exit_status = 'TP_HIT',
                              oco_state = 'TP_HIT',
                              oco_claim_token = NULL,
                              oco_claimed_at = NULL,
                              oco_claim_owner = NULL,
                              exit_price = 1050000,
                              realized_pnl_idr = 50000
                        WHERE entry_order_id = %s""",
                    ("V7_R5_TERM_WAIT",),
                )
                r5_locked.set()

                def _blocked_fin_r5():
                    r5_fin_out.update(
                        sbc.finalize_tokocrypto_oco_claim(
                            "V7_R5_TERM_WAIT",
                            "tok_r5_wait",
                            "EXECUTING",
                            b_order_list_id="L_R5",
                            tp_order_id="TP_R5",
                            sl_order_id="SL_R5",
                        )
                    )

                th_fin5 = threading.Thread(target=_blocked_fin_r5)
                th_fin5.start()
                time.sleep(0.2)  # Ensure PostgREST `finalize` is parked waiting on row lock
                lock_conn_r5.commit()
                th_fin5.join(timeout=8.0)
            finally:
                lock_conn_r5.close()

            self.assertIn(r5_fin_out.get("status"), ("STALE_OWNER", "INVALID_STATE"))
            row_r5 = self._row("V7_R5_TERM_WAIT")
            self.assertEqual(row_r5["exit_status"], "TP_HIT")
            self.assertEqual(row_r5["oco_state"], "TP_HIT")
            self.assertIsNone(row_r5["tp_order_id"])

            # Race 6: `finalize_tokocrypto_oco_claim('EXECUTING')` races concurrently with
            # terminal exit (`transition_tokocrypto_state(..., 'TP_HIT')`) on a Barrier(2) ->
            # regardless of lock order, terminal `TP_HIT` wins and can NEVER be reopened!
            bar6 = threading.Barrier(2)
            r6_fin: dict[str, Any] = {}
            r6_exit: list[bool] = []

            def _r6_do_fin():
                bar6.wait(timeout=5.0)
                r6_fin.update(
                    sbc.finalize_tokocrypto_oco_claim(
                        "V7_R6_FIN_VS_EXIT",
                        "tok_r6_race",
                        "EXECUTING",
                        b_order_list_id="L_R6",
                        tp_order_id="TP_R6",
                        sl_order_id="SL_R6",
                    )
                )

            def _r6_do_exit():
                bar6.wait(timeout=5.0)
                sbc.update_tokocrypto_by_order_id(
                    "V7_R6_FIN_VS_EXIT",
                    {
                        "exit_status": "TP_HIT",
                        "oco_state": "TP_HIT",
                        "exit_reason": "OCO_TRIGGERED",
                        "exit_price": 10_600.0,
                        "realized_pnl_idr": 60_000.0,
                    },
                )
                r6_exit.append(True)

            t6a = threading.Thread(target=_r6_do_fin)
            t6b = threading.Thread(target=_r6_do_exit)
            t6a.start()
            t6b.start()
            t6a.join(timeout=8.0)
            t6b.join(timeout=8.0)

            self.assertEqual(r6_exit, [True])
            self.assertIn(r6_fin.get("status"), ("FINALIZED", "STALE_OWNER", "INVALID_STATE"))
            row_r6 = self._row("V7_R6_FIN_VS_EXIT")
            self.assertEqual(row_r6["exit_status"], "TP_HIT")
            self.assertEqual(row_r6["oco_state"], "TP_HIT")
            # Attempt to reopen terminal row MUST fail closed!
            self.assertEqual(
                sbc.claim_tokocrypto_oco_submission("V7_R6_FIN_VS_EXIT", "tok_reopen", owner="worker-x")["status"],
                "INVALID_STATE",
            )

            # Race 7: Stale token attempts to finalize newer owner's active claim
            stale_r7 = sbc.finalize_tokocrypto_oco_claim(
                "V7_R7_STALE_TOK",
                "tok_r7_stale_a",
                "EXECUTING",
                b_order_list_id="BAD_LIST",
                tp_order_id="BAD_TP",
                sl_order_id="BAD_SL",
            )
            self.assertEqual(stale_r7["status"], "STALE_OWNER")
            row_r7 = self._row("V7_R7_STALE_TOK")
            self.assertEqual(row_r7["oco_claim_token"], "tok_r7_newer_b")
            self.assertEqual(row_r7["oco_state"], "OCO_SUBMISSION_PENDING")
            self.assertIsNone(row_r7["tp_order_id"])

            # Race 8: `oco_claimed_at` missing / NULL -> SQL returns CLAIM_EXPIRED and Monitor escalates
            ver_null = sbc.verify_tokocrypto_oco_claim("V7_R8_NULL_TS", "tok_r8_null")
            self.assertEqual(ver_null["status"], "CLAIM_EXPIRED")
            self.assertIsNone(ver_null["claim_age_sec"])
            mon._check_one(self._row("V7_R8_NULL_TS"), verbose=False)
            self.assertEqual(self._row("V7_R8_NULL_TS")["oco_state"], "RECONCILIATION_REQUIRED")
            self.assertIsNone(self._row("V7_R8_NULL_TS")["oco_claim_token"])

            # Race 9: Repeated `finalize_tokocrypto_oco_claim` calls (1st -> FINALIZED, 2nd & 3rd -> STALE_OWNER)
            f9_1 = sbc.finalize_tokocrypto_oco_claim(
                "V7_R9_REPEAT_FIN",
                "tok_r9_once",
                "EXECUTING",
                b_order_list_id="L_R9_1",
                tp_order_id="TP_R9_1",
                sl_order_id="SL_R9_1",
            )
            f9_2 = sbc.finalize_tokocrypto_oco_claim(
                "V7_R9_REPEAT_FIN",
                "tok_r9_once",
                "RECONCILIATION_REQUIRED",
            )
            f9_3 = sbc.finalize_tokocrypto_oco_claim(
                "V7_R9_REPEAT_FIN",
                "tok_r9_once",
                "EXECUTING",
                b_order_list_id="L_R9_OVERWRITE",
                tp_order_id="TP_R9_OVERWRITE",
                sl_order_id="SL_R9_OVERWRITE",
            )
            self.assertEqual(f9_1["status"], "FINALIZED")
            self.assertEqual(f9_2["status"], "STALE_OWNER")
            self.assertEqual(f9_3["status"], "STALE_OWNER")
            row_r9 = self._row("V7_R9_REPEAT_FIN")
            self.assertEqual(row_r9["oco_state"], "EXECUTING")
            self.assertEqual(row_r9["tp_order_id"], "TP_R9_1")
            self.assertIsNone(row_r9["oco_claim_token"])


if __name__ == "__main__":
    unittest.main()
