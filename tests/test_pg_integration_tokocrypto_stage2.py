"""
Stage 2.2 — Real PostgreSQL Integration Validation (Isolated Local Cluster).

Spins up a completely disposable local PostgreSQL 17 cluster in a temp
directory (`initdb` + `postgres` on localhost ephemeral port), creates synthetic
Supabase-like roles (`anon`, `authenticated`, `service_role`), creates synthetic
`public."Toko_Crypto_Spot"`, applies `scripts/add_tokocrypto_atomic_oco_claim.sql`
verbatim via `psql -v ON_ERROR_STOP=1`, and exercises real multi-connection
transactions, row locking, fencing, privileges, index preflight, and recovery.

STRICT SAFETY:
  - Zero production Supabase connections or credentials.
  - Zero production migrations.
  - Mocked Tokocrypto exchange HTTP layer only (zero live orders/cancellations).
"""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

import httpx
import pg8000.dbapi
from postgrest import SyncPostgrestClient

from core.clients.tokocrypto_client import (
    ExchangeBalance,
    ExchangeSymbol,
    TokocryptoClient,
    TokocryptoNetworkError,
)
from core.clients import tokocrypto_order_executor as exec_mod
from core.clients.tokocrypto_order_executor import TokocryptoOrderExecutor
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor

PG_BIN_DIR = Path("/opt/homebrew/opt/postgresql@17/bin")
POSTGREST_BIN = Path("/opt/homebrew/bin/postgrest")
REPO_ROOT = Path(__file__).resolve().parent.parent
SQL_BASE = REPO_ROOT / "scripts" / "migrate_trades_tokocrypto.sql"
SQL_RECONCILE = REPO_ROOT / "scripts" / "reconcile_tokocrypto_table_name.sql"
SQL_OCO_ATTEMPTS = REPO_ROOT / "scripts" / "add_oco_placement_attempts.sql"
MIGRATION_SQL = REPO_ROOT / "scripts" / "add_tokocrypto_atomic_oco_claim.sql"
SQL_PHASE_A = REPO_ROOT / "scripts" / "add_tokocrypto_phase_a_ownership.sql"
_SYNTHETIC_JWT_SECRET = "local-disposable-stage23-test-jwt-secret-not-production-0123456789"


def _make_hs256_jwt(role: str, secret: str = _SYNTHETIC_JWT_SECRET) -> str:
    """Create a synthetic HS256 JWT for local isolated PostgREST authentication."""
    def _b64url(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

    header = _b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8"))
    payload = _b64url(
        json.dumps(
            {
                "role": role,
                "iss": "local-stage23-test",
                "iat": int(time.time()) - 10,
                "exp": int(time.time()) + 3600,
            },
            separators=(",", ":"),
        ).encode("utf-8")
    )
    signing_input = f"{header}.{payload}".encode("ascii")
    sig = _b64url(hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest())
    return f"{header}.{payload}.{sig}"


class _PostgrestClientWithTable(SyncPostgrestClient):
    """Thin SyncPostgrestClient adapter matching supabase-py's `.table()` alias."""

    def table(self, table_name: str):
        return self.from_(table_name)

# Whitelisted columns of public."Toko_Crypto_Spot" for test PostgREST adapter
_TOKO_TABLE_COLUMNS = {
    "id",
    "symbol",
    "direction",
    "trading_phase",
    "supervised",
    "entry_order_id",
    "entry_b_order_id",
    "entry_status",
    "entry_price",
    "entry_fill_price",
    "entry_fill_time",
    "entry_qty",
    "entry_notional_idr",
    "slippage_pct",
    "slippage_flagged",
    "b_order_list_id",
    "tp_order_id",
    "sl_order_id",
    "tp_price",
    "sl_price",
    "sl_stop_price",
    "sl_limit_price",
    "oco_state",
    "oco_state_detected_at",
    "expired_leg_detected_at",
    "oco_placement_attempts",
    "oco_claim_token",
    "oco_claimed_at",
    "oco_claim_owner",
    "exit_status",
    "exit_reason",
    "exit_price",
    "exit_fill_slippage_pct",
    "exit_fill_slippage_flagged",
    "exit_time",
    "realized_pnl_idr",
    "realized_pnl_pct",
    "time_to_resolution_sec",
    "planned_rr",
    "risk_pct",
    "slot_size_idr",
    "max_slots_at_entry",
    "raw_entry_order",
    "raw_oco_response",
    "raw_exit_detail",
    "open_time",
    "created_at",
    "updated_at",
    "correlation_cluster_id",
    "entry_cancel_token",
    "entry_cancel_owner",
    "entry_cancel_claimed_at",
    "entry_cancel_ttl_sec",
    "entry_cancel_expires_at",
    "entry_cancel_reclaim_count",
    "entry_executed_qty",
    "entry_executed_quote_idr",
    "quantity_contract_version",
}


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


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


class _PGResponse:
    def __init__(self, data, count=None):
        self.data = data
        self.count = count


class _PGRpcQuery:
    def __init__(self, dsn: dict, fn: str, params: dict, role: str = "service_role"):
        self._dsn = dsn
        self._fn = fn
        self._params = params or {}
        self._role = role

    def execute(self) -> _PGResponse:
        conn = pg8000.dbapi.connect(**self._dsn)
        try:
            conn.autocommit = False
            cur = conn.cursor()
            if self._role:
                cur.execute(f"SET LOCAL ROLE {self._role}")

            if self._fn == "claim_tokocrypto_oco_submission":
                cur.execute(
                    "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s, %s, %s::text[])",
                    (
                        self._params.get("p_entry_order_id"),
                        self._params.get("p_claim_token"),
                        self._params.get("p_owner"),
                        int(self._params.get("p_max_attempts", 3)),
                        self._params.get("p_allowed_states"),
                    ),
                )
            elif self._fn == "finalize_tokocrypto_oco_claim":
                raw_meta = self._params.get("p_raw_entry_order")
                raw_json = json.dumps(raw_meta) if raw_meta is not None else None
                cur.execute(
                    "SELECT public.finalize_tokocrypto_oco_claim(%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s)",
                    (
                        self._params.get("p_entry_order_id"),
                        self._params.get("p_claim_token"),
                        self._params.get("p_next_oco_state"),
                        self._params.get("p_b_order_list_id"),
                        self._params.get("p_tp_order_id"),
                        self._params.get("p_sl_order_id"),
                        self._params.get("p_oco_placement_attempts"),
                        raw_json,
                        self._params.get("p_clear_claim", True),
                    ),
                )
            elif self._fn == "verify_tokocrypto_oco_claim":
                cur.execute(
                    "SELECT public.verify_tokocrypto_oco_claim(%s, %s)",
                    (
                        self._params.get("p_entry_order_id"),
                        self._params.get("p_claim_token"),
                    ),
                )
            elif self._fn == "backfill_tokocrypto_discovered_oco":
                cur.execute(
                    "SELECT public.backfill_tokocrypto_discovered_oco(%s, %s, %s, %s, %s, %s)",
                    (
                        self._params.get("p_entry_order_id"),
                        self._params.get("p_tp_order_id"),
                        self._params.get("p_sl_order_id"),
                        self._params.get("p_b_order_list_id"),
                        self._params.get("p_expected_oco_state"),
                        self._params.get("p_expected_claim_token"),
                    ),
                )
            else:
                raise ValueError(f"Unsupported RPC in test bridge: {self._fn}")

            row = cur.fetchone()
            conn.commit()
            payload = row[0] if row else None
            if isinstance(payload, str):
                payload = json.loads(payload)
            return _PGResponse(payload)
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


class _PGTableQuery:
    def __init__(self, dsn: dict, table_name: str, role: str = "service_role"):
        self._dsn = dsn
        self._table = table_name
        self._role = role
        self._op: str | None = None
        self._fields: dict = {}
        self._filters: list[tuple[str, str, object]] = []
        self._order_col: str | None = None

    def select(self, _cols: str = "*"):
        self._op = "select"
        return self

    def update(self, fields: dict):
        self._op = "update"
        self._fields = dict(fields)
        return self

    def eq(self, col: str, val: object):
        if col not in _TOKO_TABLE_COLUMNS:
            raise ValueError(f"Unexpected column {col}")
        self._filters.append((col, "=", val))
        return self

    def neq(self, col: str, val: object):
        if col not in _TOKO_TABLE_COLUMNS:
            raise ValueError(f"Unexpected column {col}")
        self._filters.append((col, "<>", val))
        return self

    def order(self, col: str):
        if col not in _TOKO_TABLE_COLUMNS:
            raise ValueError(f"Unexpected column {col}")
        self._order_col = col
        return self

    def execute(self) -> _PGResponse:
        conn = pg8000.dbapi.connect(**self._dsn)
        try:
            conn.autocommit = False
            cur = conn.cursor()
            if self._role:
                cur.execute(f"SET LOCAL ROLE {self._role}")

            where_clauses = []
            params = []
            for col, op, val in self._filters:
                if op == "<>" and val is not None:
                    where_clauses.append(f'("{col}" IS NULL OR "{col}" <> %s)')
                else:
                    where_clauses.append(f'"{col}" {op} %s')
                params.append(val)
            where_sql = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

            if self._op == "select":
                order_sql = f' ORDER BY "{self._order_col}"' if self._order_col else ""
                cur.execute(f'SELECT * FROM public."{self._table}"{where_sql}{order_sql}', tuple(params))
                cols = [d[0] for d in cur.description]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                conn.commit()
                return _PGResponse(rows, count=len(rows))

            if self._op == "update":
                set_parts = []
                set_params = []
                for k, v in self._fields.items():
                    if k not in _TOKO_TABLE_COLUMNS:
                        raise ValueError(f"Unexpected column {k}")
                    if k in ("raw_entry_order", "raw_oco_response", "raw_exit_detail") and v is not None:
                        set_parts.append(f'"{k}" = %s::jsonb')
                        set_params.append(json.dumps(v) if isinstance(v, (dict, list)) else v)
                    else:
                        set_parts.append(f'"{k}" = %s')
                        set_params.append(v)
                sql = (
                    f'UPDATE public."{self._table}" SET {", ".join(set_parts)}'
                    f"{where_sql} RETURNING *"
                )
                cur.execute(sql, tuple(set_params + params))
                cols = [d[0] for d in cur.description]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                conn.commit()
                return _PGResponse(rows, count=len(rows))

            raise ValueError(f"Unsupported operation {self._op}")
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


class _RealPostgresSupabaseClient:
    """Minimal PostgREST-compatible bridge targeting our local disposable PostgreSQL cluster."""

    def __init__(self, dsn: dict, role: str = "service_role"):
        self._dsn = dsn
        self._role = role

    def rpc(self, fn: str, params: dict | None = None):
        return _PGRpcQuery(self._dsn, fn, params or {}, role=self._role)

    def table(self, table_name: str):
        return _PGTableQuery(self._dsn, table_name, role=self._role)


class TestStage2RealPostgresIntegration(unittest.TestCase):
    tmpdir: Path
    pgdata: Path
    port: int
    dsn: dict
    pg_version: str = ""

    @classmethod
    def setUpClass(cls) -> None:
        from tests._pg_test_harness import (
            LIGHTWEIGHT_PG_SERVER_FLAGS,
            ensure_sysv_shm_ready_and_reclaim_verified_orphans,
            prepare_pgdata_dir,
            record_postmaster_shm_metadata,
            run_pg_cmd,
        )

        if not (PG_BIN_DIR / "initdb").exists():
            raise RuntimeError(f"PostgreSQL 17 binary not found at {PG_BIN_DIR}")

        ensure_sysv_shm_ready_and_reclaim_verified_orphans()
        cls.tmpdir = Path(tempfile.mkdtemp(prefix="toko_pg_stage2_"))
        cls.pgdata = cls.tmpdir / "data"
        cls.pgdata_inode = prepare_pgdata_dir(
            cls.pgdata, tmpdir=cls.tmpdir, pg_bin_dir=PG_BIN_DIR
        )
        cls.port = _find_free_port()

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
                    "--no-sync",
                ],
                timeout=45.0,
            )

            # Configure isolated localhost port & socket directory inside tmpdir
            pg_conf = cls.pgdata / "postgresql.conf"
            with pg_conf.open("a", encoding="utf-8") as f:
                f.write(
                    f"\nlisten_addresses = '127.0.0.1'\n"
                    f"port = {cls.port}\n"
                    f"unix_socket_directories = '{cls.tmpdir}'\n"
                    f"logging_collector = off\n"
                )

            run_pg_cmd(
                [
                    str(PG_BIN_DIR / "pg_ctl"),
                    "-D",
                    str(cls.pgdata),
                    "-l",
                    str(cls.tmpdir / "postgres.log"),
                    "-o",
                    f"-p {cls.port} -k {cls.tmpdir} {LIGHTWEIGHT_PG_SERVER_FLAGS}",
                    "-w",
                    "start",
                ],
                timeout=30.0,
            )
            record_postmaster_shm_metadata(cls.tmpdir, cls.pgdata)

            run_pg_cmd(
                [
                    str(PG_BIN_DIR / "createdb"),
                    "-h",
                    "127.0.0.1",
                    "-p",
                    str(cls.port),
                    "-U",
                    "postgres",
                    "toko_stage2_test",
                ],
                timeout=30.0,
            )

            cls.dsn = {
                "host": "127.0.0.1",
                "port": cls.port,
                "user": "postgres",
                "database": "toko_stage2_test",
            }

            conn = pg8000.dbapi.connect(**cls.dsn)
            try:
                conn.autocommit = True
                cur = conn.cursor()
                cur.execute("SELECT version()")
                cls.pg_version = cur.fetchone()[0]

                # Provision synthetic Supabase-compatible roles only; the table itself is
                # provisioned strictly via the committed 5-file migration chain below.
                cur.execute(
                    """
                    DO $$
                    BEGIN
                        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
                            CREATE ROLE anon NOLOGIN;
                        END IF;
                        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
                            CREATE ROLE authenticated NOLOGIN;
                        END IF;
                        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
                            CREATE ROLE service_role NOLOGIN BYPASSRLS;
                        END IF;
                        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'public_reader') THEN
                            CREATE ROLE public_reader NOLOGIN;
                        END IF;
                    END
                    $$;
                    """
                )
            finally:
                conn.close()

            # Apply the full committed 5-file migration sequence verbatim via psql ON_ERROR_STOP=1:
            #   1. scripts/migrate_trades_tokocrypto.sql
            #   2. scripts/reconcile_tokocrypto_table_name.sql
            #   3. scripts/add_oco_placement_attempts.sql
            #   4. scripts/add_tokocrypto_atomic_oco_claim.sql
            #   5. scripts/add_tokocrypto_phase_a_ownership.sql
            cls._run_psql_file(SQL_BASE)
            cls._run_psql_file(SQL_RECONCILE)
            cls._run_psql_file(SQL_OCO_ATTEMPTS)
            cls._run_psql_file(MIGRATION_SQL)
            cls._run_psql_file(SQL_PHASE_A)
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        from tests._pg_test_harness import stop_and_cleanup_postgres

        stop_and_cleanup_postgres(
            pg_bin_dir=PG_BIN_DIR,
            pgdata=getattr(cls, "pgdata", None),
            tmpdir=getattr(cls, "tmpdir", None),
            pgdata_inode=getattr(cls, "pgdata_inode", None),
        )

    @classmethod
    def _run_psql_file(cls, sql_file: Path, database: str = "toko_stage2_test") -> str:
        from tests._pg_test_harness import run_pg_cmd

        res = run_pg_cmd(
            [
                str(PG_BIN_DIR / "psql"),
                "-h",
                "127.0.0.1",
                "-p",
                str(cls.port),
                "-U",
                "postgres",
                "-d",
                database,
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                str(sql_file),
            ],
            timeout=30.0,
        )
        return res.stdout

    def setUp(self) -> None:
        exec_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        exec_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        exec_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()

        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute('TRUNCATE TABLE public."Toko_Crypto_Spot" RESTART IDENTITY')
        finally:
            conn.close()

    def _insert_synthetic_trade(
        self,
        *,
        row_id: int | None = None,
        symbol: str = "VIRTUAL_IDR",
        entry_order_id: str,
        entry_status: str = "FILLED",
        exit_status: str = "OPEN",
        oco_state: str = "OCO_NOT_ATTEMPTED",
        oco_placement_attempts: int = 0,
        oco_claim_token: str | None = None,
        oco_claimed_at: datetime | None = None,
        oco_claim_owner: str | None = None,
        tp_order_id: str = "",
        sl_order_id: str = "",
        b_order_list_id: str = "",
        entry_qty: float = 3.1,
        entry_price: float = 9501.0,
        tp_price: float = 10164.0,
        sl_price: float = 9315.0,
        entry_fill_time: int = 1791447974407,
    ) -> dict:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            if row_id is not None:
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        id, symbol, entry_order_id, entry_status, exit_status,
                        oco_state, oco_placement_attempts, oco_claim_token,
                        oco_claimed_at, oco_claim_owner, tp_order_id, sl_order_id,
                        b_order_list_id, entry_qty, entry_price, entry_fill_price,
                        entry_fill_time, tp_price, sl_price, entry_notional_idr
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    (
                        row_id,
                        symbol,
                        entry_order_id,
                        entry_status,
                        exit_status,
                        oco_state,
                        oco_placement_attempts,
                        oco_claim_token,
                        oco_claimed_at,
                        oco_claim_owner,
                        tp_order_id,
                        sl_order_id,
                        b_order_list_id,
                        entry_qty,
                        entry_price,
                        entry_price,
                        entry_fill_time,
                        tp_price,
                        sl_price,
                        entry_qty * entry_price,
                    ),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        symbol, entry_order_id, entry_status, exit_status,
                        oco_state, oco_placement_attempts, oco_claim_token,
                        oco_claimed_at, oco_claim_owner, tp_order_id, sl_order_id,
                        b_order_list_id, entry_qty, entry_price, entry_fill_price,
                        entry_fill_time, tp_price, sl_price, entry_notional_idr
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    (
                        symbol,
                        entry_order_id,
                        entry_status,
                        exit_status,
                        oco_state,
                        oco_placement_attempts,
                        oco_claim_token,
                        oco_claimed_at,
                        oco_claim_owner,
                        tp_order_id,
                        sl_order_id,
                        b_order_list_id,
                        entry_qty,
                        entry_price,
                        entry_price,
                        entry_fill_time,
                        tp_price,
                        sl_price,
                        entry_qty * entry_price,
                    ),
                )
        finally:
            conn.close()

        return {
            "id": row_id or 1,
            "symbol": symbol,
            "entry_order_id": entry_order_id,
            "entry_status": entry_status,
            "exit_status": exit_status,
            "oco_state": oco_state,
            "oco_placement_attempts": oco_placement_attempts,
            "oco_claim_token": oco_claim_token,
            "oco_claimed_at": oco_claimed_at.isoformat() if oco_claimed_at else None,
            "oco_claim_owner": oco_claim_owner,
            "tp_order_id": tp_order_id,
            "sl_order_id": sl_order_id,
            "b_order_list_id": b_order_list_id,
            "entry_qty": entry_qty,
            "entry_price": entry_price,
            "entry_fill_price": entry_price,
            "entry_fill_time": entry_fill_time,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "tp_price": tp_price,
            "sl_price": sl_price,
        }

    def _fetch_row_direct(self, entry_order_id: str) -> dict | None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            cur = conn.cursor()
            cur.execute(
                'SELECT * FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s',
                (entry_order_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            cols = [d[0] for d in cur.description]
            return dict(zip(cols, row))
        finally:
            conn.close()

    def _make_mock_exchange_client(self, *, fail_post: bool = False) -> MagicMock:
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
        if fail_post:
            client._signed_post.side_effect = TokocryptoNetworkError("Simulated exchange timeout")
        else:
            client._signed_post.return_value = {
                "code": 0,
                "data": {
                    "bOrderListId": "PG_OCO_LIST_1",
                    "orders": [
                        {"orderId": "PG_TP_1", "type": 1, "stopPrice": "0", "price": "10164"},
                        {"orderId": "PG_SL_1", "type": 4, "stopPrice": "9315", "price": "9296"},
                    ],
                },
            }
        return client

    @staticmethod
    def _parse_jsonb(val):
        return json.loads(val) if isinstance(val, str) else val

    # ------------------------------------------------------------------
    # Task 3: Real two-connection PostgreSQL concurrency tests
    # ------------------------------------------------------------------
    def test_01_real_pg_two_connections_simultaneous_claim_race(self):
        oid = "PG_RACE_1001"
        self._insert_synthetic_trade(entry_order_id=oid, oco_state="OCO_NOT_ATTEMPTED")

        barrier = threading.Barrier(2)
        results: list[tuple[str, dict]] = []
        res_lock = threading.Lock()

        def worker(worker_name: str, token: str):
            conn = pg8000.dbapi.connect(**self.dsn)
            try:
                conn.autocommit = False
                cur = conn.cursor()
                cur.execute("SET LOCAL ROLE service_role")
                barrier.wait(timeout=5)
                cur.execute(
                    "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s, %s, %s::text[])",
                    (oid, token, worker_name, 3, ["OCO_NOT_ATTEMPTED", "OCO_PLACEMENT_FAILED"]),
                )
                payload = self._parse_jsonb(cur.fetchone()[0])
                conn.commit()
                with res_lock:
                    results.append((worker_name, payload))
            finally:
                conn.close()

        t1 = threading.Thread(target=worker, args=("worker-A", "TOKEN_AAA_111111"))
        t2 = threading.Thread(target=worker, args=("worker-B", "TOKEN_BBB_222222"))
        t1.start()
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)

        self.assertEqual(len(results), 2)
        claimed = [r for r in results if r[1]["status"] == "CLAIMED"]
        rejected = [r for r in results if r[1]["status"] == "ALREADY_CLAIMED"]
        self.assertEqual(len(claimed), 1)
        self.assertEqual(len(rejected), 1)

        row = self._fetch_row_direct(oid)
        self.assertEqual(row["oco_state"], "OCO_SUBMISSION_PENDING")
        self.assertEqual(row["oco_claim_token"], claimed[0][1]["claim_token"])
        self.assertEqual(row["oco_claim_owner"], claimed[0][0])

    def test_02_real_pg_for_update_lock_blocks_and_independent_entries_proceed(self):
        oid_a = "PG_LOCK_A"
        oid_b = "PG_LOCK_B"
        self._insert_synthetic_trade(entry_order_id=oid_a, oco_state="OCO_NOT_ATTEMPTED")
        self._insert_synthetic_trade(entry_order_id=oid_b, oco_state="OCO_NOT_ATTEMPTED")

        c1 = pg8000.dbapi.connect(**self.dsn)
        c2 = pg8000.dbapi.connect(**self.dsn)
        c3 = pg8000.dbapi.connect(**self.dsn)
        try:
            c1.autocommit = False
            c2.autocommit = False
            c3.autocommit = False

            # Conn 1 acquires row lock & claims ORD_A, holding transaction open before COMMIT
            cur1 = c1.cursor()
            cur1.execute("SET LOCAL ROLE service_role")
            cur1.execute(
                "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s)",
                (oid_a, "TOK_LOCK_A_11111", "conn-1"),
            )
            self.assertEqual(self._parse_jsonb(cur1.fetchone()[0])["status"], "CLAIMED")

            # Conn 3 claims independent ORD_B without being blocked by Conn 1's lock on ORD_A
            cur3 = c3.cursor()
            cur3.execute("SET LOCAL ROLE service_role")
            cur3.execute(
                "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s)",
                (oid_b, "TOK_LOCK_B_22222", "conn-3"),
            )
            self.assertEqual(self._parse_jsonb(cur3.fetchone()[0])["status"], "CLAIMED")
            c3.commit()

            # Conn 2 attempts to claim ORD_A while Conn 1 holds FOR UPDATE -> must block until c1.commit()
            c2_done = threading.Event()
            c2_result: dict = {}

            def run_c2():
                cur2 = c2.cursor()
                cur2.execute("SET LOCAL ROLE service_role")
                cur2.execute(
                    "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s)",
                    (oid_a, "TOK_LOCK_A_COMPETE", "conn-2"),
                )
                c2_result["res"] = self._parse_jsonb(cur2.fetchone()[0])
                c2.commit()
                c2_done.set()

            t2 = threading.Thread(target=run_c2)
            t2.start()
            self.assertFalse(c2_done.wait(timeout=0.35), "Conn 2 must block on PostgreSQL FOR UPDATE lock")

            c1.commit()
            self.assertTrue(c2_done.wait(timeout=5))
            self.assertEqual(c2_result["res"]["status"], "ALREADY_CLAIMED")
            self.assertEqual(c2_result["res"]["claim_token"], "TOK_LOCK_A_11111")
        finally:
            c1.close()
            c2.close()
            c3.close()

    def test_03_real_pg_stale_finalization_concurrent_finalize_and_rollback_and_ambiguous_retry(self):
        # A. Transaction rollback leaves zero partial claim and allows subsequent claim
        oid_rb = "PG_ROLLBACK_1"
        self._insert_synthetic_trade(entry_order_id=oid_rb)
        conn_rb = pg8000.dbapi.connect(**self.dsn)
        try:
            conn_rb.autocommit = False
            cur = conn_rb.cursor()
            cur.execute("SET LOCAL ROLE service_role")
            cur.execute(
                "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s)",
                (oid_rb, "TOK_ROLLBACK_1234", "crash-before-commit"),
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "CLAIMED")
            conn_rb.rollback()
        finally:
            conn_rb.close()

        row_after_rb = self._fetch_row_direct(oid_rb)
        self.assertEqual(row_after_rb["oco_state"], "OCO_NOT_ATTEMPTED")
        self.assertIsNone(row_after_rb["oco_claim_token"])

        # B. Claim succeeds after rollback; ambiguous RPC retry gets ALREADY_CLAIMED
        c_claim = pg8000.dbapi.connect(**self.dsn)
        try:
            c_claim.autocommit = True
            cur = c_claim.cursor()
            cur.execute("SET LOCAL ROLE service_role")
            cur.execute(
                "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s)",
                (oid_rb, "TOK_REAL_OWNER_1111", "owner-1"),
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "CLAIMED")

            # Simulated retry after network/response ambiguity with new or same token
            for retry_tok in ("TOK_RETRY_NEW_2222", "TOK_REAL_OWNER_1111"):
                cur.execute(
                    "SELECT public.claim_tokocrypto_oco_submission(%s, %s, %s)",
                    (oid_rb, retry_tok, "owner-retry"),
                )
                self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "ALREADY_CLAIMED")

            # Stale/wrong token cannot verify or finalize
            cur.execute(
                "SELECT public.verify_tokocrypto_oco_claim(%s, %s)",
                (oid_rb, "WRONG_TOKEN_9999"),
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "STALE_OR_UNCONFIRMED")

            cur.execute(
                "SELECT public.finalize_tokocrypto_oco_claim(%s, %s, %s, %s, %s, %s)",
                (oid_rb, "WRONG_TOKEN_9999", "EXECUTING", "LIST_X", "TP_X", "SL_X"),
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "STALE_OWNER")
        finally:
            c_claim.close()

        # C. Concurrent finalization race using two connections with valid token -> exactly 1 wins
        fin_barrier = threading.Barrier(2)
        fin_outcomes: list[str] = []
        fin_lock = threading.Lock()

        def finalize_race(target_state: str):
            conn_f = pg8000.dbapi.connect(**self.dsn)
            try:
                conn_f.autocommit = False
                cur_f = conn_f.cursor()
                cur_f.execute("SET LOCAL ROLE service_role")
                fin_barrier.wait(timeout=5)
                cur_f.execute(
                    "SELECT public.finalize_tokocrypto_oco_claim(%s, %s, %s, %s, %s, %s)",
                    (oid_rb, "TOK_REAL_OWNER_1111", target_state, "LIST_1", "TP_1", "SL_1"),
                )
                status = self._parse_jsonb(cur_f.fetchone()[0])["status"]
                conn_f.commit()
                with fin_lock:
                    fin_outcomes.append(status)
            finally:
                conn_f.close()

        f1 = threading.Thread(target=finalize_race, args=("EXECUTING",))
        f2 = threading.Thread(target=finalize_race, args=("RECONCILIATION_REQUIRED",))
        f1.start()
        f2.start()
        f1.join(timeout=10)
        f2.join(timeout=10)

        self.assertEqual(sorted(fin_outcomes), ["FINALIZED", "STALE_OWNER"])
        final_row = self._fetch_row_direct(oid_rb)
        self.assertIn(final_row["oco_state"], ("EXECUTING", "RECONCILIATION_REQUIRED"))
        self.assertIsNone(final_row["oco_claim_token"])

    # ------------------------------------------------------------------
    # Task 3 + End-to-End Python <-> Real PostgreSQL concurrency & Stage 2.1 checks
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_04_two_independent_monitors_against_real_postgresql(self, _exec_tg, _mon_tg):
        oid = "PG_E2E_MON_1"
        snapshot = self._insert_synthetic_trade(entry_order_id=oid, oco_state="OCO_NOT_ATTEMPTED")
        pg_bridge = _RealPostgresSupabaseClient(self.dsn, role="service_role")

        client1 = self._make_mock_exchange_client()
        client2 = self._make_mock_exchange_client()
        exec1 = TokocryptoOrderExecutor(client1, supervised=False, dry_run=False)
        exec2 = TokocryptoOrderExecutor(client2, supervised=False, dry_run=False)
        mon1 = TokocryptoPositionMonitor(client1, exec1)
        mon2 = TokocryptoPositionMonitor(client2, exec2)

        tl = threading.local()
        proc_sets = {"m1": set(), "m2": set()}
        proc_locks = {"m1": threading.RLock(), "m2": threading.RLock()}

        def _proc_claim(entry_oid: str) -> bool:
            s = getattr(tl, "local_set")
            if entry_oid in s:
                return False
            s.add(entry_oid)
            return True

        def _proc_release(entry_oid: str) -> None:
            getattr(tl, "local_set").discard(entry_oid)

        def _proc_lock(_sym: str):
            return getattr(tl, "proc_lock")

        start_barrier = threading.Barrier(2)

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=pg_bridge), \
             patch("core.executors.tokocrypto_position_monitor.base_asset_lock", side_effect=_proc_lock), \
             patch("core.executors.tokocrypto_position_monitor.lifecycle_lock", side_effect=_proc_lock), \
             patch("core.clients.tokocrypto_order_executor.base_asset_lock", side_effect=_proc_lock), \
             patch("core.clients.tokocrypto_order_executor.lifecycle_lock", side_effect=_proc_lock), \
             patch("core.executors.tokocrypto_position_monitor.claim_oco_submission", side_effect=_proc_claim), \
             patch("core.executors.tokocrypto_position_monitor.release_oco_submission", side_effect=_proc_release), \
             patch.object(exec1, "place_oco", wraps=exec1.place_oco) as spy1, \
             patch.object(exec2, "place_oco", wraps=exec2.place_oco) as spy2:

            def run_m(name: str, mon: TokocryptoPositionMonitor):
                tl.local_set = proc_sets[name]
                tl.proc_lock = proc_locks[name]
                start_barrier.wait(timeout=5)
                mon._check_one(dict(snapshot), verbose=False)

            t1 = threading.Thread(target=run_m, args=("m1", mon1))
            t2 = threading.Thread(target=run_m, args=("m2", mon2))
            t1.start()
            t2.start()
            t1.join(timeout=10)
            t2.join(timeout=10)

            self.assertEqual(spy1.call_count + spy2.call_count, 1)
            self.assertEqual(client1._signed_post.call_count + client2._signed_post.call_count, 1)

            row = self._fetch_row_direct(oid)
            self.assertEqual(row["oco_state"], "EXECUTING")
            self.assertEqual(row["tp_order_id"], "PG_TP_1")
            self.assertEqual(row["sl_order_id"], "PG_SL_1")
            self.assertEqual(row["b_order_list_id"], "PG_OCO_LIST_1")
            self.assertIsNone(row["oco_claim_token"])

            # Direct unclaimed / forged / Trade #35 attempts against real PG verify RPC fail closed
            tl.proc_lock = proc_locks["m1"]
            tl.local_set = proc_sets["m1"]
            self.assertIsNone(exec1.place_oco(dict(snapshot)))
            forged = {**snapshot, "oco_state": "OCO_SUBMISSION_PENDING", "oco_claim_token": "FORGED_PG_123456"}
            self.assertIsNone(exec1.place_oco(forged))
            self.assertEqual(client1._signed_post.call_count + client2._signed_post.call_count, 1)

    # ------------------------------------------------------------------
    # Task 4: Migration safety, index preflight, idempotency, grants & SECURITY DEFINER
    # ------------------------------------------------------------------
    def test_05_real_pg_migration_preflight_idempotency_and_privileges(self):
        # 1. Verify repeated migration execution is cleanly idempotent
        self._run_psql_file(MIGRATION_SQL)
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()

            # 2. Verify required columns exist on public."Toko_Crypto_Spot"
            cur.execute(
                """
                SELECT column_name
                  FROM information_schema.columns
                 WHERE table_schema = 'public' AND table_name = 'Toko_Crypto_Spot'
                """
            )
            cols = {r[0] for r in cur.fetchall()}
            for req_col in (
                "id",
                "symbol",
                "entry_order_id",
                "entry_status",
                "exit_status",
                "oco_state",
                "oco_placement_attempts",
                "oco_claim_token",
                "oco_claimed_at",
                "oco_claim_owner",
                "tp_order_id",
                "sl_order_id",
                "b_order_list_id",
                "raw_entry_order",
            ):
                self.assertIn(req_col, cols)

            # 3. Verify single canonical unique index, RLS enabled, Stage 1 trigger active, and all Stage 1 CHECK constraints validated
            cur.execute(
                """
                SELECT indexname, indexdef
                  FROM pg_indexes
                 WHERE schemaname = 'public'
                   AND tablename = 'Toko_Crypto_Spot'
                   AND indexname IN ('idx_toko_entry_order', 'idx_toko_spot_entry_order_unique')
                """
            )
            idx_rows = cur.fetchall()
            self.assertEqual([r[0] for r in idx_rows], ["idx_toko_spot_entry_order_unique"])
            self.assertIn("CREATE UNIQUE INDEX", idx_rows[0][1])
            self.assertIn("entry_order_id", idx_rows[0][1])

            cur.execute(
                """
                SELECT tgenabled
                  FROM pg_trigger
                 WHERE tgrelid = 'public."Toko_Crypto_Spot"'::regclass
                   AND tgname = 'trg_toko_spot_phase_a_immutability'
                   AND NOT tgisinternal
                """
            )
            trg_row = cur.fetchone()
            self.assertIsNotNone(trg_row, "Stage 1 trigger trg_toko_spot_phase_a_immutability must be active")
            self.assertEqual(trg_row[0], "O")

            cur.execute(
                """
                SELECT conname, convalidated
                  FROM pg_constraint
                 WHERE conrelid = 'public."Toko_Crypto_Spot"'::regclass
                   AND contype = 'c'
                """
            )
            chk_map = {r[0]: r[1] for r in cur.fetchall()}
            for req_chk in (
                "chk_toko_spot_entry_cancel_reclaim_nonneg",
                "chk_toko_spot_entry_cancel_ttl_bounds",
                "chk_toko_spot_entry_executed_qty_valid",
                "chk_toko_spot_entry_executed_quote_valid",
                "chk_toko_spot_entry_executed_pair_integrity",
                "chk_toko_spot_quantity_contract_version_valid",
                "chk_toko_spot_entry_cancel_lease_coherence",
                "chk_toko_spot_contract_v1_qualification",
            ):
                self.assertIn(req_chk, chk_map, f"Missing Stage 1 constraint {req_chk}")
                self.assertTrue(chk_map[req_chk], f"Stage 1 constraint {req_chk} must be validated")

            cur.execute(
                """
                SELECT relrowsecurity
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'public' AND c.relname = 'Toko_Crypto_Spot'
                """
            )
            self.assertTrue(cur.fetchone()[0])

            # 4. Verify SECURITY DEFINER, search_path, and role privileges for all 4 RPCs
            fn_sigs = (
                "public.claim_tokocrypto_oco_submission(text,text,text,integer,text[])",
                "public.finalize_tokocrypto_oco_claim(text,text,text,text,text,text,integer,jsonb,boolean)",
                "public.verify_tokocrypto_oco_claim(text,text)",
                "public.backfill_tokocrypto_discovered_oco(text,text,text,text,text,text)",
            )
            for fn_name in (
                "claim_tokocrypto_oco_submission",
                "finalize_tokocrypto_oco_claim",
                "verify_tokocrypto_oco_claim",
                "backfill_tokocrypto_discovered_oco",
            ):
                cur.execute(
                    """
                    SELECT p.prosecdef, p.proconfig, pg_catalog.pg_get_userbyid(p.proowner)
                      FROM pg_proc p
                      JOIN pg_namespace n ON n.oid = p.pronamespace
                     WHERE n.nspname = 'public' AND p.proname = %s
                    """,
                    (fn_name,),
                )
                prosecdef, proconfig, owner = cur.fetchone()
                self.assertTrue(prosecdef, f"{fn_name} must be SECURITY DEFINER")
                self.assertNotEqual(owner, "tokocrypto_phase_a_writer", f"Stage 2 RPC {fn_name} must NOT be owned by Phase A writer role")
                self.assertIsNotNone(proconfig)
                self.assertTrue(
                    any("search_path=pg_catalog, public" in cfg for cfg in proconfig),
                    f"{fn_name} missing pinned search_path (got {proconfig!r})",
                )

            # Verify ONLY the 4 approved Phase A mutating RPCs are owned by tokocrypto_phase_a_writer
            cur.execute(
                """
                SELECT n.nspname || '.' || p.proname
                  FROM pg_catalog.pg_proc p
                  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                 WHERE p.proowner = 'tokocrypto_phase_a_writer'::regrole
                 ORDER BY 1
                """
            )
            self.assertEqual(
                [r[0] for r in cur.fetchall()],
                [
                    "public.claim_tokocrypto_stale_entry_cancel",
                    "public.finalize_tokocrypto_stale_entry_cancel",
                    "public.reclaim_tokocrypto_stale_entry_cancel",
                    "public.transition_tokocrypto_phase_a_entry",
                ],
            )

            for sig in fn_sigs:
                cur.execute(
                    """
                    SELECT has_function_privilege('public', %s, 'EXECUTE'),
                           has_function_privilege('anon', %s, 'EXECUTE'),
                           has_function_privilege('authenticated', %s, 'EXECUTE'),
                           has_function_privilege('public_reader', %s, 'EXECUTE'),
                           has_function_privilege('service_role', %s, 'EXECUTE')
                    """,
                    (sig, sig, sig, sig, sig),
                )
                pub_priv, anon_priv, auth_priv, reader_priv, svc_priv = cur.fetchone()
                self.assertFalse(pub_priv, f"PUBLIC must NOT execute {sig}")
                self.assertFalse(anon_priv, f"anon must NOT execute {sig}")
                self.assertFalse(auth_priv, f"authenticated must NOT execute {sig}")
                self.assertFalse(reader_priv, f"public_reader must NOT execute {sig}")
                self.assertTrue(svc_priv, f"service_role MUST execute {sig}")

            # 4b. Verify corrected ACL privilege inspection query (aclexplode + grantee=0 for PUBLIC)
            cur.execute(
                """
                WITH target_funcs AS (
                    SELECT
                        n.nspname AS schema_name,
                        p.proname AS function_name,
                        p.oid AS func_oid,
                        pg_get_function_identity_arguments(p.oid) AS identity_args,
                        pg_get_function_result(p.oid) AS return_type,
                        p.prosecdef AS is_security_definer,
                        p.proconfig AS function_config,
                        COALESCE(p.proacl, acldefault('f', p.proowner)) AS effective_acl
                    FROM pg_proc p
                    JOIN pg_namespace n ON n.oid = p.pronamespace
                    WHERE n.nspname = 'public'
                      AND p.proname IN (
                          'claim_tokocrypto_oco_submission',
                          'verify_tokocrypto_oco_claim',
                          'finalize_tokocrypto_oco_claim',
                          'backfill_tokocrypto_discovered_oco'
                      )
                )
                SELECT
                    f.function_name,
                    BOOL_OR(a.grantee = 0 AND a.privilege_type = 'EXECUTE') AS public_acl_exec,
                    BOOL_OR(r.rolname = 'anon' AND a.privilege_type = 'EXECUTE') AS anon_acl_exec,
                    BOOL_OR(r.rolname = 'authenticated' AND a.privilege_type = 'EXECUTE') AS authenticated_acl_exec,
                    BOOL_OR(r.rolname = 'service_role' AND a.privilege_type = 'EXECUTE') AS service_role_acl_exec,
                    CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon')
                         THEN has_function_privilege('anon', f.func_oid, 'EXECUTE') ELSE NULL END AS anon_effective_exec,
                    CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated')
                         THEN has_function_privilege('authenticated', f.func_oid, 'EXECUTE') ELSE NULL END AS authenticated_effective_exec,
                    CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role')
                         THEN has_function_privilege('service_role', f.func_oid, 'EXECUTE') ELSE NULL END AS service_role_effective_exec
                FROM target_funcs f
                LEFT JOIN LATERAL aclexplode(f.effective_acl) a ON TRUE
                LEFT JOIN pg_roles r ON r.oid = a.grantee
                GROUP BY f.function_name, f.func_oid
                ORDER BY f.function_name
                """
            )
            acl_rows = cur.fetchall()
            self.assertEqual(len(acl_rows), 4)
            for (
                fn_name,
                pub_acl,
                anon_acl,
                auth_acl,
                svc_acl,
                anon_eff,
                auth_eff,
                svc_eff,
            ) in acl_rows:
                self.assertFalse(bool(pub_acl), f"PUBLIC (grantee=0) must NOT have EXECUTE on {fn_name}")
                self.assertFalse(bool(anon_acl), f"anon ACL must NOT have EXECUTE on {fn_name}")
                self.assertFalse(bool(auth_acl), f"authenticated ACL must NOT have EXECUTE on {fn_name}")
                self.assertTrue(bool(svc_acl), f"service_role ACL MUST have EXECUTE on {fn_name}")
                self.assertFalse(bool(anon_eff), f"anon effective EXECUTE must be FALSE on {fn_name}")
                self.assertFalse(bool(auth_eff), f"authenticated effective EXECUTE must be FALSE on {fn_name}")
                self.assertTrue(bool(svc_eff), f"service_role effective EXECUTE must be TRUE on {fn_name}")

            # Prove aclexplode(COALESCE(proacl, acldefault('f', proowner))) detects default PUBLIC=EXECUTE when proacl IS NULL
            cur.execute("CREATE OR REPLACE FUNCTION public._tmp_default_acl_probe() RETURNS INT LANGUAGE sql AS 'SELECT 1'")
            cur.execute(
                """
                SELECT BOOL_OR(a.grantee = 0 AND a.privilege_type = 'EXECUTE')
                FROM pg_proc p
                JOIN pg_namespace n ON n.oid = p.pronamespace
                CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a
                WHERE n.nspname = 'public' AND p.proname = '_tmp_default_acl_probe'
                """
            )
            self.assertTrue(cur.fetchone()[0], "Default proacl=NULL must be detected as PUBLIC EXECUTE (grantee=0)")
            cur.execute("DROP FUNCTION public._tmp_default_acl_probe()")

            # 5. Runtime privilege enforcement test with SET LOCAL ROLE anon/authenticated
            for denied_role in ("anon", "authenticated", "public_reader"):
                for fn_call in (
                    "SELECT public.claim_tokocrypto_oco_submission('X', 'T')",
                    "SELECT public.finalize_tokocrypto_oco_claim('X', 'T', 'EXECUTING')",
                    "SELECT public.verify_tokocrypto_oco_claim('X', 'T')",
                    "SELECT public.backfill_tokocrypto_discovered_oco('X', 'TP', 'SL')",
                    'SELECT * FROM public."Toko_Crypto_Spot"',
                ):
                    cur.execute("BEGIN")
                    cur.execute(f"SET LOCAL ROLE {denied_role}")
                    with self.assertRaises(pg8000.dbapi.Error) as ctx:
                        cur.execute(fn_call)
                    self.assertIn("permission denied", str(ctx.exception).lower())
                    cur.execute("ROLLBACK")

            # 6. Synthetic duplicate entry_order_id preflight & unexpected index test in isolated schema
            cur.execute(
                """
                CREATE SCHEMA IF NOT EXISTS preflight_dup_test;
                CREATE TABLE preflight_dup_test."Toko_Crypto_Spot" (
                    id BIGSERIAL PRIMARY KEY,
                    entry_order_id TEXT
                );
                INSERT INTO preflight_dup_test."Toko_Crypto_Spot" (entry_order_id)
                VALUES ('DUP_1'), ('DUP_1');
                CREATE INDEX idx_unexpected_nonunique ON preflight_dup_test."Toko_Crypto_Spot" (entry_order_id);
                """
            )
            cur.execute(
                """
                SELECT entry_order_id, COUNT(*)
                  FROM preflight_dup_test."Toko_Crypto_Spot"
                 GROUP BY entry_order_id
                HAVING COUNT(*) > 1
                """
            )
            dups = [(r[0], r[1]) for r in cur.fetchall()]
            self.assertEqual(dups, [("DUP_1", 2)])

            with self.assertRaises(pg8000.dbapi.Error) as idx_ctx:
                cur.execute(
                    'CREATE UNIQUE INDEX idx_dup_fail ON preflight_dup_test."Toko_Crypto_Spot" (entry_order_id)'
                )
            self.assertIn("23505", str(idx_ctx.exception))
            cur.execute("DROP SCHEMA preflight_dup_test CASCADE")
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Task 5: Recovery behavior against Real PostgreSQL (mocked exchange only)
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_06_real_pg_recovery_paths_and_trade_35_exclusion(self, _mock_tg):
        pg_bridge = _RealPostgresSupabaseClient(self.dsn, role="service_role")

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=pg_bridge):
            # Case A: Fresh in-flight claim (< 30s) -> second monitor skips without clobbering
            oid_fresh = "PG_REC_FRESH"
            fresh_trade = self._insert_synthetic_trade(
                entry_order_id=oid_fresh,
                oco_state="OCO_SUBMISSION_PENDING",
                oco_claim_token="TOK_FRESH_IN_FLIGHT",
                oco_claimed_at=datetime.now(timezone.utc) - timedelta(seconds=2),
                oco_claim_owner="active-owner",
            )
            c_fresh = self._make_mock_exchange_client()
            e_fresh = TokocryptoOrderExecutor(c_fresh, supervised=False, dry_run=False)
            m_fresh = TokocryptoPositionMonitor(c_fresh, e_fresh)
            m_fresh._check_one(fresh_trade, verbose=False)
            c_fresh._signed_post.assert_not_called()
            self.assertEqual(self._fetch_row_direct(oid_fresh)["oco_state"], "OCO_SUBMISSION_PENDING")
            self.assertEqual(self._fetch_row_direct(oid_fresh)["oco_claim_token"], "TOK_FRESH_IN_FLIGHT")

            # Case B: Expired claim (> 30s) with empty open orders -> RECONCILIATION_REQUIRED, zero POST
            oid_exp = "PG_REC_EXPIRED"
            exp_trade = self._insert_synthetic_trade(
                entry_order_id=oid_exp,
                oco_state="OCO_SUBMISSION_PENDING",
                oco_claim_token="TOK_EXPIRED_CRASH",
                oco_claimed_at=datetime.now(timezone.utc) - timedelta(minutes=5),
                oco_claim_owner="dead-owner",
            )
            m_fresh._check_one(exp_trade, verbose=False)
            c_fresh._signed_post.assert_not_called()
            row_exp = self._fetch_row_direct(oid_exp)
            self.assertEqual(row_exp["oco_state"], "RECONCILIATION_REQUIRED")
            self.assertIsNone(row_exp["oco_claim_token"])

            # Case C: Existing OCO discovered during recovery -> backfill + EXECUTING, zero POST
            oid_disc = "PG_REC_DISCOVERED"
            disc_trade = self._insert_synthetic_trade(
                entry_order_id=oid_disc,
                oco_state="OCO_SUBMISSION_PENDING",
                oco_claim_token="TOK_CRASH_AFTER_POST",
                oco_claimed_at=datetime.now(timezone.utc) - timedelta(minutes=3),
            )
            c_disc = self._make_mock_exchange_client()
            c_disc.get_open_orders.return_value = [
                {"orderId": "TP_FOUND_9", "bOrderListId": "LIST_FOUND_9", "type": 1, "stopPrice": "0", "status": 0},
                {"orderId": "SL_FOUND_9", "bOrderListId": "LIST_FOUND_9", "type": 4, "stopPrice": "9315", "status": 0},
            ]
            c_disc.get_order_detail.side_effect = lambda _s, oid: (
                {"orderId": "TP_FOUND_9", "bOrderListId": "LIST_FOUND_9", "type": 1, "stopPrice": "0", "status": 0}
                if str(oid) == "TP_FOUND_9"
                else {"orderId": "SL_FOUND_9", "bOrderListId": "LIST_FOUND_9", "type": 4, "stopPrice": "9315", "status": 0}
            )
            e_disc = TokocryptoOrderExecutor(c_disc, supervised=False, dry_run=False)
            m_disc = TokocryptoPositionMonitor(c_disc, e_disc)
            m_disc._check_one(disc_trade, verbose=False)
            c_disc._signed_post.assert_not_called()
            row_disc = self._fetch_row_direct(oid_disc)
            self.assertEqual(row_disc["oco_state"], "EXECUTING")
            self.assertEqual(row_disc["tp_order_id"], "TP_FOUND_9")
            self.assertEqual(row_disc["sl_order_id"], "SL_FOUND_9")
            self.assertEqual(row_disc["b_order_list_id"], "LIST_FOUND_9")
            self.assertIsNone(row_disc["oco_claim_token"])

            # Case D: Ambiguous POST outcome -> RECONCILIATION_REQUIRED in PG; cycle 2 never blind retries
            oid_amb = "PG_REC_TIMEOUT"
            amb_trade = self._insert_synthetic_trade(entry_order_id=oid_amb, oco_state="OCO_NOT_ATTEMPTED")
            c_amb = self._make_mock_exchange_client(fail_post=True)
            e_amb = TokocryptoOrderExecutor(c_amb, supervised=False, dry_run=False)
            m_amb = TokocryptoPositionMonitor(c_amb, e_amb)
            m_amb._check_one(amb_trade, verbose=False)
            self.assertEqual(c_amb._signed_post.call_count, 1)
            row_amb = self._fetch_row_direct(oid_amb)
            self.assertEqual(row_amb["oco_state"], "RECONCILIATION_REQUIRED")
            self.assertIsNone(row_amb["oco_claim_token"])

            # Retry with fresh monitor reading persisted state -> zero additional POSTs
            exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
            m_amb2 = TokocryptoPositionMonitor(c_amb, e_amb)
            m_amb2._check_one({**amb_trade, "oco_state": row_amb["oco_state"]}, verbose=False)
            self.assertEqual(c_amb._signed_post.call_count, 1)

            # Case E: Trade #35 remains strictly excluded in SQL RPCs & monitor
            t35 = self._insert_synthetic_trade(
                row_id=35,
                symbol="VIRTUAL_IDR",
                entry_order_id="926294631",
                oco_state="OCO_NOT_ATTEMPTED",
            )
            c_35 = self._make_mock_exchange_client()
            e_35 = TokocryptoOrderExecutor(c_35, supervised=False, dry_run=False)
            m_35 = TokocryptoPositionMonitor(c_35, e_35)
            m_35._check_one(t35, verbose=False)
            c_35._signed_post.assert_not_called()

            conn = pg8000.dbapi.connect(**self.dsn)
            try:
                conn.autocommit = True
                cur = conn.cursor()
                cur.execute("SET LOCAL ROLE service_role")
                cur.execute("SELECT public.claim_tokocrypto_oco_submission('926294631', 'TOK_35_TEST')")
                self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "INVALID_STATE")
                cur.execute("SELECT public.verify_tokocrypto_oco_claim('926294631', 'TOK_35_TEST')")
                self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "INVALID_STATE")
            finally:
                conn.close()
            self.assertEqual(self._fetch_row_direct("926294631")["oco_state"], "OCO_NOT_ATTEMPTED")

    # ------------------------------------------------------------------
    # Stage 2.3 Task 1: Real PostgreSQL atomic backfill fencing & concurrency
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_07_real_pg_backfill_fencing_and_concurrency(self, _mock_tg):
        pg_bridge = _RealPostgresSupabaseClient(self.dsn, role="service_role")

        # Case 1: Stale snapshot (None or old token) CANNOT overwrite newer active claim owner
        oid_fenced = "PG_BF_FENCED_1"
        self._insert_synthetic_trade(
            entry_order_id=oid_fenced,
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="TOK_NEWER_OWNER_999",
            oco_claimed_at=datetime.now(timezone.utc),
            oco_claim_owner="newer-worker",
        )
        c1 = self._make_mock_exchange_client()
        c1.get_open_orders.return_value = [
            {"orderId": "TP_BF_1", "bOrderListId": "LIST_BF_1", "type": 1, "stopPrice": "0", "status": 0},
            {"orderId": "SL_BF_1", "bOrderListId": "LIST_BF_1", "type": 4, "stopPrice": "9315", "status": 0},
        ]
        c1.get_order_detail.side_effect = lambda _s, oid: (
            {"orderId": "TP_BF_1", "bOrderListId": "LIST_BF_1", "type": 1, "stopPrice": "0", "status": 0}
            if str(oid) == "TP_BF_1"
            else {"orderId": "SL_BF_1", "bOrderListId": "LIST_BF_1", "type": 4, "stopPrice": "9315", "status": 0}
        )
        e1 = TokocryptoOrderExecutor(c1, supervised=False, dry_run=False)
        m1 = TokocryptoPositionMonitor(c1, e1)

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client", return_value=pg_bridge):
            for stale_token in (None, "TOK_OLD_OWNER_111"):
                stale_snapshot = {
                    "id": 1,
                    "symbol": "VIRTUAL_IDR",
                    "entry_order_id": oid_fenced,
                    "entry_status": "FILLED",
                    "exit_status": "OPEN",
                    "oco_state": "OCO_SUBMISSION_PENDING" if stale_token else "OCO_NOT_ATTEMPTED",
                    "oco_claim_token": stale_token,
                    "b_order_list_id": "",
                    "tp_order_id": "",
                    "sl_order_id": "",
                    "entry_qty": 3.1,
                    "entry_price": 9501.0,
                    "entry_fill_price": 9501.0,
                    "entry_fill_time": 1791447974407,
                    "tp_price": 10164.0,
                    "sl_price": 9315.0,
                }
                m1._check_one(stale_snapshot, verbose=False)

            c1._signed_post.assert_not_called()
            row_intact = self._fetch_row_direct(oid_fenced)
            self.assertEqual(row_intact["oco_state"], "OCO_SUBMISSION_PENDING")
            self.assertEqual(row_intact["oco_claim_token"], "TOK_NEWER_OWNER_999")
            self.assertEqual(row_intact["tp_order_id"], "")

            # Matching owner token recovers cleanly -> BACKFILLED + EXECUTING + claim cleared
            fresh_snapshot = {
                "id": 1,
                "symbol": "VIRTUAL_IDR",
                "entry_order_id": oid_fenced,
                "entry_status": "FILLED",
                "exit_status": "OPEN",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "oco_claim_token": "TOK_NEWER_OWNER_999",
                "b_order_list_id": "",
                "tp_order_id": "",
                "sl_order_id": "",
                "entry_qty": 3.1,
                "entry_price": 9501.0,
                "entry_fill_price": 9501.0,
                "entry_fill_time": 1791447974407,
                "tp_price": 10164.0,
                "sl_price": 9315.0,
            }
            m1._check_one(fresh_snapshot, verbose=False)
            c1._signed_post.assert_not_called()
            row_bf = self._fetch_row_direct(oid_fenced)
            self.assertEqual(row_bf["oco_state"], "EXECUTING")
            self.assertEqual(row_bf["tp_order_id"], "TP_BF_1")
            self.assertEqual(row_bf["sl_order_id"], "SL_BF_1")
            self.assertIsNone(row_bf["oco_claim_token"])

        # Case 2: Idempotent repeat vs conflicting leg IDs vs closed trade vs Trade #35
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute("SET LOCAL ROLE service_role")

            # Identical leg IDs -> ALREADY_BACKFILLED
            cur.execute(
                "SELECT public.backfill_tokocrypto_discovered_oco(%s, %s, %s, %s)",
                (oid_fenced, "TP_BF_1", "SL_BF_1", "LIST_BF_1"),
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "ALREADY_BACKFILLED")

            # Conflicting leg IDs -> INVALID_STATE (zero overwrite)
            cur.execute(
                "SELECT public.backfill_tokocrypto_discovered_oco(%s, %s, %s, %s)",
                (oid_fenced, "TP_OTHER", "SL_OTHER", "LIST_OTHER"),
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "INVALID_STATE")
            self.assertEqual(self._fetch_row_direct(oid_fenced)["tp_order_id"], "TP_BF_1")

            # Closed position -> INVALID_STATE
            oid_closed = "PG_BF_CLOSED"
            self._insert_synthetic_trade(
                entry_order_id=oid_closed, exit_status="SL_HIT", oco_state="SL_HIT"
            )
            cur.execute(
                "SELECT public.backfill_tokocrypto_discovered_oco(%s, 'TP_C', 'SL_C')",
                (oid_closed,),
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "INVALID_STATE")

            # Trade #35 -> INVALID_STATE
            cur.execute(
                "SELECT public.backfill_tokocrypto_discovered_oco('926294631', 'TP_35', 'SL_35')"
            )
            self.assertEqual(self._parse_jsonb(cur.fetchone()[0])["status"], "INVALID_STATE")
        finally:
            conn.close()

        # Case 3: Real two-connection race (backfill vs backfill -> 1 BACKFILLED + 1 ALREADY_BACKFILLED)
        oid_race = "PG_BF_RACE_2"
        self._insert_synthetic_trade(
            entry_order_id=oid_race,
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="TOK_BF_RACE_1234",
            oco_claimed_at=datetime.now(timezone.utc) - timedelta(minutes=2),
        )
        bf_barrier = threading.Barrier(2)
        bf_statuses: list[str] = []
        bf_lock = threading.Lock()

        def bf_worker():
            c_w = pg8000.dbapi.connect(**self.dsn)
            try:
                c_w.autocommit = False
                cur_w = c_w.cursor()
                cur_w.execute("SET LOCAL ROLE service_role")
                bf_barrier.wait(timeout=5)
                cur_w.execute(
                    "SELECT public.backfill_tokocrypto_discovered_oco(%s, 'TP_R2', 'SL_R2', 'LIST_R2', 'OCO_SUBMISSION_PENDING', 'TOK_BF_RACE_1234')",
                    (oid_race,),
                )
                st = self._parse_jsonb(cur_w.fetchone()[0])["status"]
                c_w.commit()
                with bf_lock:
                    bf_statuses.append(st)
            finally:
                c_w.close()

        t_a = threading.Thread(target=bf_worker)
        t_b = threading.Thread(target=bf_worker)
        t_a.start()
        t_b.start()
        t_a.join(timeout=10)
        t_b.join(timeout=10)
        self.assertEqual(sorted(bf_statuses), ["ALREADY_BACKFILLED", "BACKFILLED"])

        # Case 4: Real two-connection race (backfill vs stale/concurrent finalize)
        oid_race2 = "PG_BF_VS_FIN"
        self._insert_synthetic_trade(
            entry_order_id=oid_race2,
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="TOK_RACE_BF_FIN",
            oco_claimed_at=datetime.now(timezone.utc) - timedelta(minutes=2),
        )
        bf_fin_barrier = threading.Barrier(2)
        race2_res: dict[str, str] = {}
        race2_lock = threading.Lock()

        def run_bf():
            c_w = pg8000.dbapi.connect(**self.dsn)
            try:
                c_w.autocommit = False
                cur_w = c_w.cursor()
                cur_w.execute("SET LOCAL ROLE service_role")
                bf_fin_barrier.wait(timeout=5)
                cur_w.execute(
                    "SELECT public.backfill_tokocrypto_discovered_oco(%s, 'TP_BF_WIN', 'SL_BF_WIN', 'LIST_BF_WIN', 'OCO_SUBMISSION_PENDING', 'TOK_RACE_BF_FIN')",
                    (oid_race2,),
                )
                st = self._parse_jsonb(cur_w.fetchone()[0])["status"]
                c_w.commit()
                with race2_lock:
                    race2_res["backfill"] = st
            finally:
                c_w.close()

        def run_fin():
            c_w = pg8000.dbapi.connect(**self.dsn)
            try:
                c_w.autocommit = False
                cur_w = c_w.cursor()
                cur_w.execute("SET LOCAL ROLE service_role")
                bf_fin_barrier.wait(timeout=5)
                cur_w.execute(
                    "SELECT public.finalize_tokocrypto_oco_claim(%s, 'TOK_RACE_BF_FIN', 'OCO_PLACEMENT_FAILED', NULL, NULL, NULL, 1)",
                    (oid_race2,),
                )
                st = self._parse_jsonb(cur_w.fetchone()[0])["status"]
                c_w.commit()
                with race2_lock:
                    race2_res["finalize"] = st
            finally:
                c_w.close()

        t_bf = threading.Thread(target=run_bf)
        t_fin = threading.Thread(target=run_fin)
        t_bf.start()
        t_fin.start()
        t_bf.join(timeout=10)
        t_fin.join(timeout=10)

        # Serialized cleanly by FOR UPDATE:
        # Either backfill wins first -> finalize gets STALE_OWNER;
        # Or finalize clears claim to OCO_PLACEMENT_FAILED -> backfill still recovers active OCO cleanly.
        self.assertEqual(race2_res["backfill"], "BACKFILLED")
        self.assertIn(race2_res["finalize"], ("STALE_OWNER", "FINALIZED"))
        row_r2 = self._fetch_row_direct(oid_race2)
        self.assertEqual(row_r2["oco_state"], "EXECUTING")
        self.assertEqual(row_r2["tp_order_id"], "TP_BF_WIN")
        self.assertEqual(row_r2["sl_order_id"], "SL_BF_WIN")
        self.assertIsNone(row_r2["oco_claim_token"])

    # ------------------------------------------------------------------
    # Stage 2.3 Task 2: Real PostgREST 16.5 HTTP -> PostgreSQL 17.11 integration
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_08_real_postgrest_http_rpc_auth_concurrency_and_timeout(self, _mock_tg):
        if not POSTGREST_BIN.exists():
            self.fail(f"Expected PostgREST binary at {POSTGREST_BIN}")

        # Provision isolated PostgREST authenticator role in disposable PG cluster
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticator') THEN
                        CREATE ROLE authenticator LOGIN NOINHERIT PASSWORD 'local_test_auth_pw';
                    END IF;
                END
                $$;
                GRANT anon, authenticated, service_role TO authenticator;
                GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
                """
            )
        finally:
            conn.close()

        pgrst_port = _find_free_port()
        pgrst_conf = self.tmpdir / "postgrest.conf"
        pgrst_conf.write_text(
            f'db-uri = "postgres://authenticator:local_test_auth_pw@127.0.0.1:{self.port}/toko_stage2_test"\n'
            f'db-schemas = "public"\n'
            f'db-anon-role = "anon"\n'
            f'jwt-secret = "{_SYNTHETIC_JWT_SECRET}"\n'
            f'server-host = "127.0.0.1"\n'
            f'server-port = {pgrst_port}\n',
            encoding="utf-8",
        )

        pgrst_log = (self.tmpdir / "postgrest.log").open("w", encoding="utf-8")
        pgrst_proc = subprocess.Popen(
            [str(POSTGREST_BIN), str(pgrst_conf)],
            stdout=pgrst_log,
            stderr=subprocess.STDOUT,
        )
        base_url = f"http://127.0.0.1:{pgrst_port}"
        svc_jwt = _make_hs256_jwt("service_role")
        anon_jwt = _make_hs256_jwt("anon")
        auth_jwt = _make_hs256_jwt("authenticated")

        try:
            # Wait for PostgREST HTTP listener readiness
            ready = False
            deadline = time.time() + 10.0
            while time.time() < deadline:
                try:
                    r = httpx.get(
                        f"{base_url}/",
                        headers={"Authorization": f"Bearer {svc_jwt}"},
                        timeout=1.0,
                    )
                    if r.status_code in (200, 404):
                        ready = True
                        break
                except Exception:
                    time.sleep(0.1)
            self.assertTrue(ready, f"PostgREST failed to start on {base_url}")

            # 1. Verify anon, authenticated, and unauthenticated HTTP requests are DENIED on all 4 RPCs + table
            for label, hdrs in (
                ("unauthenticated", {}),
                ("anon", {"Authorization": f"Bearer {anon_jwt}"}),
                ("authenticated", {"Authorization": f"Bearer {auth_jwt}"}),
            ):
                r_tbl = httpx.get(f"{base_url}/Toko_Crypto_Spot", headers=hdrs, timeout=3.0)
                self.assertIn(r_tbl.status_code, (401, 403), f"{label} must be denied table SELECT")
                for rpc_path, body in (
                    ("/rpc/claim_tokocrypto_oco_submission", {"p_entry_order_id": "X", "p_claim_token": "T12345678"}),
                    ("/rpc/verify_tokocrypto_oco_claim", {"p_entry_order_id": "X", "p_claim_token": "T12345678"}),
                    ("/rpc/finalize_tokocrypto_oco_claim", {"p_entry_order_id": "X", "p_claim_token": "T12345678", "p_next_oco_state": "EXECUTING"}),
                    ("/rpc/backfill_tokocrypto_discovered_oco", {"p_entry_order_id": "X", "p_tp_order_id": "TP1", "p_sl_order_id": "SL1"}),
                ):
                    r_rpc = httpx.post(f"{base_url}{rpc_path}", json=body, headers=hdrs, timeout=3.0)
                    self.assertIn(
                        r_rpc.status_code,
                        (401, 403),
                        f"{label} must be denied {rpc_path} (got {r_rpc.status_code}: {r_rpc.text})",
                    )

            # 2. Verify actual services/supabase_client.py wrappers over REAL PostgREST HTTP with service_role JWT
            from services.supabase_client import (
                backfill_tokocrypto_discovered_oco,
                claim_tokocrypto_oco_submission,
                finalize_tokocrypto_oco_claim,
                verify_tokocrypto_oco_claim,
            )

            def _make_svc_client(timeout_sec: float = 5.0) -> _PostgrestClientWithTable:
                return _PostgrestClientWithTable(
                    base_url=base_url,
                    schema="public",
                    headers={
                        "Authorization": f"Bearer {svc_jwt}",
                        "Accept": "application/json",
                        "Content-Type": "application/json",
                    },
                    timeout=timeout_sec,
                )

            oid_http = "PGRST_HTTP_101"
            self._insert_synthetic_trade(entry_order_id=oid_http, oco_state="OCO_NOT_ATTEMPTED")

            with patch("services.supabase_client._assert_safe_write_environment"), \
                 patch("services.supabase_client.get_client", side_effect=lambda: _make_svc_client(5.0)):
                # Claim -> CLAIMED
                c_ok = claim_tokocrypto_oco_submission(oid_http, "HTTP_TOK_111111", owner="http-w1")
                self.assertEqual(c_ok["status"], "CLAIMED")

                # Verify valid token -> CONFIRMED; wrong token -> STALE_OR_UNCONFIRMED
                v_ok = verify_tokocrypto_oco_claim(oid_http, "HTTP_TOK_111111")
                self.assertEqual(v_ok["status"], "CONFIRMED")
                v_bad = verify_tokocrypto_oco_claim(oid_http, "HTTP_TOK_WRONG")
                self.assertEqual(v_bad["status"], "STALE_OR_UNCONFIRMED")

                # Stale finalize -> STALE_OWNER; valid finalize -> FINALIZED; replay finalize -> STALE_OWNER
                f_bad = finalize_tokocrypto_oco_claim(oid_http, "HTTP_TOK_WRONG", "EXECUTING", tp_order_id="TP_W", sl_order_id="SL_W")
                self.assertEqual(f_bad["status"], "STALE_OWNER")
                f_ok = finalize_tokocrypto_oco_claim(
                    oid_http,
                    "HTTP_TOK_111111",
                    "EXECUTING",
                    b_order_list_id="HTTP_LIST_1",
                    tp_order_id="HTTP_TP_1",
                    sl_order_id="HTTP_SL_1",
                )
                self.assertEqual(f_ok["status"], "FINALIZED")
                f_replay = finalize_tokocrypto_oco_claim(oid_http, "HTTP_TOK_111111", "RECONCILIATION_REQUIRED")
                self.assertEqual(f_replay["status"], "STALE_OWNER")

                # Backfill over HTTP: stale owner blocked, matching owner succeeds
                oid_http_bf = "PGRST_HTTP_BF"
                self._insert_synthetic_trade(
                    entry_order_id=oid_http_bf,
                    oco_state="OCO_SUBMISSION_PENDING",
                    oco_claim_token="HTTP_BF_TOK_1",
                    oco_claimed_at=datetime.now(timezone.utc) - timedelta(minutes=2),
                )
                bf_stale = backfill_tokocrypto_discovered_oco(
                    oid_http_bf, "TP_HBF", "SL_HBF", expected_claim_token="WRONG_TOK"
                )
                self.assertEqual(bf_stale["status"], "STALE_OWNER")
                bf_ok = backfill_tokocrypto_discovered_oco(
                    oid_http_bf, "TP_HBF", "SL_HBF", b_order_list_id="LIST_HBF", expected_claim_token="HTTP_BF_TOK_1"
                )
                self.assertEqual(bf_ok["status"], "BACKFILLED")

                # Real two-thread HTTP concurrency race through PostgREST -> PostgreSQL
                oid_http_race = "PGRST_HTTP_RACE"
                self._insert_synthetic_trade(entry_order_id=oid_http_race, oco_state="OCO_NOT_ATTEMPTED")
                http_barrier = threading.Barrier(2)
                http_outcomes: list[str] = []
                http_lock = threading.Lock()

                def http_racer(tok: str, owner: str):
                    http_barrier.wait(timeout=5)
                    res = claim_tokocrypto_oco_submission(oid_http_race, tok, owner=owner)
                    with http_lock:
                        http_outcomes.append(res["status"])

                th1 = threading.Thread(target=http_racer, args=("HTTP_RACE_A_1111", "http-A"))
                th2 = threading.Thread(target=http_racer, args=("HTTP_RACE_B_2222", "http-B"))
                th1.start()
                th2.start()
                th1.join(timeout=10)
                th2.join(timeout=10)
                self.assertEqual(sorted(http_outcomes), ["ALREADY_CLAIMED", "CLAIMED"])

            # 3. Real HTTP ReadTimeout against held PostgreSQL FOR UPDATE lock -> UNKNOWN -> blocks place_oco()
            oid_http_to = "PGRST_HTTP_TIMEOUT"
            to_trade = self._insert_synthetic_trade(entry_order_id=oid_http_to, oco_state="OCO_NOT_ATTEMPTED")
            blocker = pg8000.dbapi.connect(**self.dsn)
            try:
                blocker.autocommit = False
                b_cur = blocker.cursor()
                b_cur.execute(
                    'SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s FOR UPDATE',
                    (oid_http_to,),
                )
                self.assertIsNotNone(b_cur.fetchone())

                ex_client = self._make_mock_exchange_client()
                ex_exec = TokocryptoOrderExecutor(ex_client, supervised=False, dry_run=False)
                ex_mon = TokocryptoPositionMonitor(ex_client, ex_exec)

                with patch("services.supabase_client._assert_safe_write_environment"), \
                     patch("services.supabase_client.get_client", side_effect=lambda: _make_svc_client(0.25)), \
                     patch.object(ex_exec, "place_oco") as spy_place:
                    timeout_res = claim_tokocrypto_oco_submission(oid_http_to, "HTTP_TIMEOUT_TOK1", owner="http-to")
                    self.assertEqual(timeout_res["status"], "UNKNOWN")

                    ex_mon._check_one(dict(to_trade), verbose=False)
                    spy_place.assert_not_called()
                ex_client._signed_post.assert_not_called()
            finally:
                blocker.rollback()
                blocker.close()

            # 4. Real PostgREST HTTP conditional escalation fencing (Task A) & timeout
            from services.supabase_client import transition_tokocrypto_to_reconciliation_required

            # 4a. Stale snapshot (OCO_NOT_ATTEMPTED) vs active OCO_SUBMISSION_PENDING claim -> STALE_STATE
            oid_cond_owned = "PGRST_COND_OWNED"
            self._insert_synthetic_trade(
                entry_order_id=oid_cond_owned,
                oco_state="OCO_SUBMISSION_PENDING",
                oco_claim_token="HTTP_ACTIVE_OWNER_TOK",
                oco_claimed_at=datetime.now(timezone.utc),
                oco_claim_owner="worker-active-http",
            )
            # 4b. Unowned OCO_NOT_ATTEMPTED -> UPDATED
            oid_cond_ok = "PGRST_COND_OK"
            self._insert_synthetic_trade(entry_order_id=oid_cond_ok, oco_state="OCO_NOT_ATTEMPTED")
            # 4c. Legacy NULL oco_state -> UPDATED via .or_("oco_state.is.null,oco_state.eq.")
            oid_cond_null = "PGRST_COND_NULL"
            self._insert_synthetic_trade(entry_order_id=oid_cond_null, oco_state=None)
            # 4d. Legacy tokenless OCO_SUBMISSION_PENDING -> UPDATED when allow_tokenless_pending=True
            oid_cond_tokless = "PGRST_COND_TOKLESS"
            self._insert_synthetic_trade(
                entry_order_id=oid_cond_tokless,
                oco_state="OCO_SUBMISSION_PENDING",
                oco_claim_token=None,
            )

            with patch("services.supabase_client._assert_safe_write_environment"), \
                 patch("services.supabase_client.get_client", side_effect=lambda: _make_svc_client(5.0)):
                r_stale = transition_tokocrypto_to_reconciliation_required(
                    oid_cond_owned, expected_oco_state="OCO_NOT_ATTEMPTED"
                )
                self.assertEqual(r_stale["status"], "STALE_STATE")
                r_stale_pending = transition_tokocrypto_to_reconciliation_required(
                    oid_cond_owned,
                    expected_oco_state="OCO_SUBMISSION_PENDING",
                    allow_tokenless_pending=True,
                )
                self.assertEqual(r_stale_pending["status"], "STALE_STATE")

                row_owned = self._fetch_row_direct(oid_cond_owned)
                self.assertEqual(row_owned["oco_state"], "OCO_SUBMISSION_PENDING")
                self.assertEqual(row_owned["oco_claim_token"], "HTTP_ACTIVE_OWNER_TOK")
                self.assertEqual(row_owned["oco_claim_owner"], "worker-active-http")
                self.assertIsNotNone(row_owned["oco_claimed_at"])

                r_ok = transition_tokocrypto_to_reconciliation_required(
                    oid_cond_ok,
                    expected_oco_state="OCO_NOT_ATTEMPTED",
                    extra_fields={"raw_entry_order": {"reason": "fee_missing"}},
                )
                self.assertEqual(r_ok["status"], "UPDATED")
                self.assertEqual(self._fetch_row_direct(oid_cond_ok)["oco_state"], "RECONCILIATION_REQUIRED")

                r_null = transition_tokocrypto_to_reconciliation_required(
                    oid_cond_null, expected_oco_state=None
                )
                self.assertEqual(r_null["status"], "UPDATED")
                self.assertEqual(self._fetch_row_direct(oid_cond_null)["oco_state"], "RECONCILIATION_REQUIRED")

                r_tokless = transition_tokocrypto_to_reconciliation_required(
                    oid_cond_tokless,
                    expected_oco_state="OCO_SUBMISSION_PENDING",
                    allow_tokenless_pending=True,
                )
                self.assertEqual(r_tokless["status"], "UPDATED")
                self.assertEqual(self._fetch_row_direct(oid_cond_tokless)["oco_state"], "RECONCILIATION_REQUIRED")

            # 4e. Real PostgREST HTTP ReadTimeout on conditional escalation -> UNKNOWN
            oid_cond_to = "PGRST_COND_TIMEOUT"
            self._insert_synthetic_trade(entry_order_id=oid_cond_to, oco_state="OCO_NOT_ATTEMPTED")
            blocker2 = pg8000.dbapi.connect(**self.dsn)
            try:
                blocker2.autocommit = False
                b2_cur = blocker2.cursor()
                b2_cur.execute(
                    'SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s FOR UPDATE',
                    (oid_cond_to,),
                )
                self.assertIsNotNone(b2_cur.fetchone())
                with patch("services.supabase_client._assert_safe_write_environment"), \
                     patch("services.supabase_client.get_client", side_effect=lambda: _make_svc_client(0.25)):
                    r_to = transition_tokocrypto_to_reconciliation_required(
                        oid_cond_to, expected_oco_state="OCO_NOT_ATTEMPTED"
                    )
                self.assertEqual(r_to["status"], "UNKNOWN")
            finally:
                blocker2.rollback()
                blocker2.close()

            # 5. Direct PostgREST HTTP PATCH attack as service_role against Phase A contract-v1 & FILLED rows MUST BE REJECTED
            oid_pgrst_v1 = "PGRST_DIRECT_V1_ATTACK"
            conn_seed = pg8000.dbapi.connect(**self.dsn)
            try:
                conn_seed.autocommit = True
                c_seed = conn_seed.cursor()
                c_seed.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                    ) VALUES (
                        'SOL_IDR', %s, 'NEW', 'OPEN', '',
                        2.0, 1000000.0, 2000000.0, 1
                    )
                    """,
                    (oid_pgrst_v1,),
                )
            finally:
                conn_seed.close()

            r_direct_patch = httpx.patch(
                f"{base_url}/Toko_Crypto_Spot?entry_order_id=eq.{oid_pgrst_v1}",
                headers={
                    "Authorization": f"Bearer {svc_jwt}",
                    "Content-Type": "application/json",
                },
                json={
                    "entry_status": "FILLED",
                    "oco_state": "OCO_NOT_ATTEMPTED",
                    "entry_executed_qty": 2.0,
                    "entry_executed_quote_idr": 2000000.0,
                    "entry_fill_price": 1000000.0,
                },
                timeout=3.0,
            )
            self.assertGreaterEqual(r_direct_patch.status_code, 400)
            self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", r_direct_patch.text)
            row_unmutated = self._fetch_row_direct(oid_pgrst_v1)
            self.assertEqual(row_unmutated["entry_status"], "NEW")
            self.assertEqual(row_unmutated["oco_state"], "")
            self.assertIsNone(row_unmutated["entry_executed_qty"])
            self.assertIsNone(row_unmutated["entry_executed_quote_idr"])

            # Direct PostgREST HTTP PATCH attempting to mutate Phase A evidence on a FILLED row MUST BE REJECTED
            r_filled_patch = httpx.patch(
                f"{base_url}/Toko_Crypto_Spot?entry_order_id=eq.{oid_http}",
                headers={
                    "Authorization": f"Bearer {svc_jwt}",
                    "Content-Type": "application/json",
                },
                json={"entry_fill_price": 12345.0},
                timeout=3.0,
            )
            self.assertGreaterEqual(r_filled_patch.status_code, 400)
            self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", r_filled_patch.text)
        finally:
            pgrst_proc.terminate()
            try:
                pgrst_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pgrst_proc.kill()
                pgrst_proc.wait(timeout=3)
            pgrst_log.close()


if __name__ == "__main__":
    unittest.main()
