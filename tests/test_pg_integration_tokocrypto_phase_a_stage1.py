"""
Stage 1 / 1.2 PostgreSQL Integration Tests — Phase A SQL Migration & Ownership Contract (V3.5.6).

Spins up an isolated, disposable local PostgreSQL 17.11 cluster (`initdb` + `pg_ctl` on an
ephemeral localhost port), executes the actual committed repository migration chain from a
clean database without any test-only rename SQL, and verifies:
  1. Clean empty-DB migration chain (`migrate_trades_tokocrypto.sql` ->
     `reconcile_tokocrypto_table_name.sql` -> `add_oco_placement_attempts.sql` ->
     `add_tokocrypto_atomic_oco_claim.sql` -> `add_tokocrypto_phase_a_ownership.sql`)
     + out-of-order preflight rejection + idempotency.
  2. All four table-name scenarios (only `trades_tokocrypto`, only `"Toko_Crypto_Spot"`,
     both exist -> fail closed, neither exists -> fail closed) + duplicate unique index
     prevention (`idx_toko_entry_order` vs `idx_toko_spot_entry_order_unique`).
  3. Representative legacy rows preserved without auto-upgrade + universal qty/quote pair
     integrity across ALL rows (including legacy rows where `quantity_contract_version IS NULL`).
  4. Contract-v1 placeholder (`SUBMITTING_%`, `PLACEHOLDER%`, `DRY_%`, empty) rejection +
     legitimate pre-submission placeholder-to-real-order-ID workflow.
  5. Trigger-enforced immutability, co-monotonic direct-UPDATE execution evidence pairing,
     active cancel-lease tamper protection, direct state-machine bypass protection, actual
     database role privilege verification (`service_role`, `authenticated`, `anon`, `postgres`),
     and Trade #35 (`926294631` / `VIRTUAL_IDR`) protection.
  6. V3.5.6 quantity/quote evidence pairing cases + one-sided quote rejection against
     existing pairs in BOTH `transition_tokocrypto_phase_a_entry` and
     `finalize_tokocrypto_stale_entry_cancel` with zero mutation of stored fields on rejection.
  7. Real two-connection `FOR UPDATE` claim race and lock-wait `clock_timestamp()` reclaim
     race using `claim_tokocrypto_stale_entry_cancel(..., p_lease_ttl_sec = 1)` without
     direct SQL timestamp manipulation.
  8. Unrelated trade data, Stage 2 atomic OCO claim RPCs, and Phase B exit updates remain
     compatible and unaffected.

STRICT SAFETY:
  - Local disposable PostgreSQL cluster only (127.0.0.1 ephemeral port).
  - Zero production Supabase connections or credentials.
  - Zero live Tokocrypto API calls.
"""

from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest

import pg8000.dbapi

PG_BIN_DIR = Path("/opt/homebrew/opt/postgresql@17/bin")
REPO_ROOT = Path(__file__).resolve().parent.parent
SQL_BASE = REPO_ROOT / "scripts" / "migrate_trades_tokocrypto.sql"
SQL_RECONCILE_TABLE = REPO_ROOT / "scripts" / "reconcile_tokocrypto_table_name.sql"
SQL_OCO_ATTEMPTS = REPO_ROOT / "scripts" / "add_oco_placement_attempts.sql"
SQL_STAGE2_OCO = REPO_ROOT / "scripts" / "add_tokocrypto_atomic_oco_claim.sql"
SQL_PHASE_A = REPO_ROOT / "scripts" / "add_tokocrypto_phase_a_ownership.sql"


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _bootstrap_roles_sql() -> str:
    return """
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


@unittest.skipUnless(
    (PG_BIN_DIR / "initdb").exists() and (PG_BIN_DIR / "pg_ctl").exists(),
    "Local PostgreSQL 17 binaries not found",
)
class TestPhaseAStage1MigrationAndOwnershipContract(unittest.TestCase):
    """Real PostgreSQL 17.11 integration tests for Phase A V3.5.6 Stage 1 / Stage 1.2."""

    @classmethod
    def setUpClass(cls) -> None:
        from tests._pg_test_harness import (
            LIGHTWEIGHT_PG_SERVER_FLAGS,
            ensure_sysv_shm_ready_and_reclaim_verified_orphans,
            prepare_pgdata_dir,
            record_postmaster_shm_metadata,
            run_pg_cmd,
        )

        ensure_sysv_shm_ready_and_reclaim_verified_orphans()
        cls.tmpdir = Path(tempfile.mkdtemp(prefix="toko_phase_a_stage1_pg_"))
        cls.pgdata = cls.tmpdir / "pgdata"
        cls.pgdata_inode = prepare_pgdata_dir(
            cls.pgdata, tmpdir=cls.tmpdir, pg_bin_dir=PG_BIN_DIR
        )
        cls.logfile = cls.tmpdir / "postgres.log"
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
                    str(cls.logfile),
                    "-o",
                    f"-k {cls.tmpdir} -h 127.0.0.1 -p {cls.port} {LIGHTWEIGHT_PG_SERVER_FLAGS}",
                    "-w",
                    "start",
                ],
                timeout=30.0,
            )
            record_postmaster_shm_metadata(cls.tmpdir, cls.pgdata)

            cls.db_name = "toko_phase_a_stage1_test"
            cls._create_db(cls.db_name)

            cls.dsn = {
                "host": "127.0.0.1",
                "port": cls.port,
                "user": "postgres",
                "database": cls.db_name,
            }

            conn = pg8000.dbapi.connect(**cls.dsn)
            try:
                conn.autocommit = True
                cur = conn.cursor()
                cur.execute("SELECT version()")
                cls.pg_version = cur.fetchone()[0]
                cur.execute(_bootstrap_roles_sql())
            finally:
                conn.close()

            # Execute the committed repository migration sequence in its documented order
            # with ZERO test-only rename SQL:
            # 1. scripts/migrate_trades_tokocrypto.sql
            cls._run_psql_file(SQL_BASE)
            # 2. scripts/reconcile_tokocrypto_table_name.sql (run twice to verify idempotency)
            cls._run_psql_file(SQL_RECONCILE_TABLE)
            cls._run_psql_file(SQL_RECONCILE_TABLE)
            # 3. scripts/add_oco_placement_attempts.sql
            cls._run_psql_file(SQL_OCO_ATTEMPTS)
            # 4. scripts/add_tokocrypto_atomic_oco_claim.sql
            cls._run_psql_file(SQL_STAGE2_OCO)
            # 5. scripts/add_tokocrypto_phase_a_ownership.sql (run twice to verify idempotency)
            cls._run_psql_file(SQL_PHASE_A)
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
    def _create_db(cls, db_name: str) -> None:
        from tests._pg_test_harness import run_pg_cmd

        run_pg_cmd(
            [
                str(PG_BIN_DIR / "createdb"),
                "-h",
                "127.0.0.1",
                "-p",
                str(cls.port),
                "-U",
                "postgres",
                db_name,
            ],
            timeout=30.0,
        )

    @classmethod
    def _run_psql_file(
        cls, sql_file: Path, database: str | None = None, check: bool = True
    ) -> subprocess.CompletedProcess:
        cmd = [
            str(PG_BIN_DIR / "psql"),
            "-h",
            "127.0.0.1",
            "-p",
            str(cls.port),
            "-U",
            "postgres",
            "-d",
            database or cls.db_name,
            "-v",
            "ON_ERROR_STOP=1",
            "-f",
            str(sql_file),
        ]
        return subprocess.run(
            cmd,
            check=check,
            capture_output=True,
            text=True,
            timeout=30.0,
        )

    def setUp(self) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute('TRUNCATE TABLE public."Toko_Crypto_Spot" RESTART IDENTITY')
        finally:
            conn.close()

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

    def _call_rpc(self, conn, sql: str, params: tuple = ()) -> dict:
        cur = conn.cursor()
        cur.execute(sql, params)
        raw = cur.fetchone()[0]
        if isinstance(raw, dict):
            return raw
        return json.loads(raw)

    # ------------------------------------------------------------------
    # Test 1: Clean-DB migration chain without test-only rename SQL,
    #         sequence/PK integrity & out-of-order preflight guard
    # ------------------------------------------------------------------
    def test_01_clean_database_migration_chain_and_preflight_guard(self) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()

            # Legacy table name must not exist after reconciliation; canonical table must exist
            cur.execute(
                """
                SELECT to_regclass('public.trades_tokocrypto'),
                       to_regclass('public."Toko_Crypto_Spot"'),
                       to_regclass('public."Toko_Crypto_Spot_id_seq"')
                """
            )
            legacy_tbl, canon_tbl, canon_seq = cur.fetchone()
            self.assertIsNone(legacy_tbl)
            self.assertIsNotNone(canon_tbl)
            self.assertIsNotNone(canon_seq)

            # Verify sequence default and ownership works on INSERT without explicit id
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot"
                    (symbol, entry_order_id, entry_status, exit_status, entry_qty, entry_price, entry_notional_idr)
                VALUES ('SOL_IDR', 'SEQ_TEST_1', 'NEW', 'OPEN', 1.0, 1000000, 1000000)
                RETURNING id
                """
            )
            inserted_id = cur.fetchone()[0]
            self.assertEqual(inserted_id, 1)

            cur.execute(
                """
                SELECT column_name, data_type, is_nullable
                  FROM information_schema.columns
                 WHERE table_schema = 'public'
                   AND table_name = 'Toko_Crypto_Spot'
                """
            )
            cols = {r[0]: (r[1], r[2]) for r in cur.fetchall()}

            expected_new_cols = {
                "entry_cancel_token": ("text", "YES"),
                "entry_cancel_owner": ("text", "YES"),
                "entry_cancel_claimed_at": ("timestamp with time zone", "YES"),
                "entry_cancel_ttl_sec": ("integer", "YES"),
                "entry_cancel_expires_at": ("timestamp with time zone", "YES"),
                "entry_cancel_reclaim_count": ("integer", "NO"),
                "entry_executed_qty": ("numeric", "YES"),
                "entry_executed_quote_idr": ("numeric", "YES"),
                "quantity_contract_version": ("smallint", "YES"),
            }
            for col_name, (exp_type, exp_null) in expected_new_cols.items():
                self.assertIn(col_name, cols, f"Missing column {col_name}")
                self.assertEqual(cols[col_name], (exp_type, exp_null))

            # Verify unconstrained NUMERIC (null precision/scale) on entry_executed_qty & entry_executed_quote_idr
            cur.execute(
                """
                SELECT column_name, numeric_precision, numeric_scale
                  FROM information_schema.columns
                 WHERE table_schema = 'public'
                   AND table_name = 'Toko_Crypto_Spot'
                   AND column_name IN ('entry_executed_qty', 'entry_executed_quote_idr')
                """
            )
            for col_name, prec, scale in cur.fetchall():
                self.assertIsNone(prec, f"{col_name} must be unconstrained NUMERIC")
                self.assertIsNone(scale, f"{col_name} must be unconstrained NUMERIC")
        finally:
            conn.close()

        # Verify out-of-order migration fails closed on a separate clean DB missing prerequisites
        bad_db = "toko_phase_a_missing_prereq_test"
        self._create_db(bad_db)
        res = self._run_psql_file(SQL_PHASE_A, database=bad_db, check=False)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("PREFLIGHT_FAILED", res.stderr)

    # ------------------------------------------------------------------
    # Test 2: Four table-name scenarios & duplicate unique index prevention
    # ------------------------------------------------------------------
    def test_02_migration_table_name_scenarios_and_duplicate_index_prevention(self) -> None:
        # 1. Verify on the main migrated DB that only ONE unique index on (entry_order_id) exists
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            cur = conn.cursor()
            cur.execute(
                """
                SELECT indexname
                  FROM pg_indexes
                 WHERE schemaname = 'public'
                   AND tablename = 'Toko_Crypto_Spot'
                   AND indexname IN ('idx_toko_entry_order', 'idx_toko_spot_entry_order_unique')
                """
            )
            idx_names = [r[0] for r in cur.fetchall()]
            self.assertEqual(idx_names, ["idx_toko_spot_entry_order_unique"])
        finally:
            conn.close()

        # 2. Scenario: Neither table exists -> reconcile_tokocrypto_table_name.sql fails closed
        db_neither = "toko_reconcile_neither_test"
        self._create_db(db_neither)
        res_neither = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_neither, check=False)
        self.assertNotEqual(res_neither.returncode, 0)
        self.assertIn("MIGRATION_TABLE_MISSING", res_neither.stderr)

        # 3. Scenario: Already-canonical table ("Toko_Crypto_Spot") exists + pre-existing duplicate unique indexes
        db_canon = "toko_reconcile_already_canonical_test"
        self._create_db(db_canon)
        self._run_psql_file(SQL_BASE, database=db_canon)
        c_canon = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_canon
        )
        try:
            c_canon.autocommit = True
            cur = c_canon.cursor()
            # Simulate an environment that already renamed the table manually in the past
            # and had BOTH idx_toko_entry_order and idx_toko_spot_entry_order_unique created
            cur.execute('ALTER TABLE public.trades_tokocrypto RENAME TO "Toko_Crypto_Spot"')
            cur.execute(
                'CREATE UNIQUE INDEX idx_toko_spot_entry_order_unique ON public."Toko_Crypto_Spot" (entry_order_id)'
            )
            cur.execute(
                """
                SELECT COUNT(*)
                  FROM pg_indexes
                 WHERE schemaname = 'public'
                   AND tablename = 'Toko_Crypto_Spot'
                   AND indexname IN ('idx_toko_entry_order', 'idx_toko_spot_entry_order_unique')
                """
            )
            self.assertEqual(cur.fetchone()[0], 2)

            # Run canonical migration chain from reconcile_tokocrypto_table_name.sql onward
            self._run_psql_file(SQL_RECONCILE_TABLE, database=db_canon)
            self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_canon)
            self._run_psql_file(SQL_STAGE2_OCO, database=db_canon)
            self._run_psql_file(SQL_PHASE_A, database=db_canon)

            cur.execute(
                """
                SELECT indexname
                  FROM pg_indexes
                 WHERE schemaname = 'public'
                   AND tablename = 'Toko_Crypto_Spot'
                   AND indexname IN ('idx_toko_entry_order', 'idx_toko_spot_entry_order_unique')
                """
            )
            self.assertEqual([r[0] for r in cur.fetchall()], ["idx_toko_spot_entry_order_unique"])
        finally:
            c_canon.close()

        # 4. Scenario: Both public.trades_tokocrypto and public."Toko_Crypto_Spot" exist -> fail closed
        db_both = "toko_reconcile_both_tables_test"
        self._create_db(db_both)
        self._run_psql_file(SQL_BASE, database=db_both)
        self._run_psql_file(SQL_RECONCILE_TABLE, database=db_both)
        self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_both)
        self._run_psql_file(SQL_STAGE2_OCO, database=db_both)
        # Re-run SQL_BASE so public.trades_tokocrypto ALSO exists alongside public."Toko_Crypto_Spot"
        self._run_psql_file(SQL_BASE, database=db_both)

        res_both_rec = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_both, check=False)
        self.assertNotEqual(res_both_rec.returncode, 0)
        self.assertIn("MIGRATION_TABLE_CONFLICT", res_both_rec.stderr)

        res_both_pa = self._run_psql_file(SQL_PHASE_A, database=db_both, check=False)
        self.assertNotEqual(res_both_pa.returncode, 0)
        self.assertIn("PREFLIGHT_FAILED", res_both_pa.stderr)

        # Confirm neither table was dropped by the fail-closed check
        c_both = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_both
        )
        try:
            cur = c_both.cursor()
            cur.execute(
                "SELECT to_regclass('public.trades_tokocrypto'), to_regclass('public.\"Toko_Crypto_Spot\"')"
            )
            t1, t2 = cur.fetchone()
            self.assertIsNotNone(t1)
            self.assertIsNotNone(t2)
        finally:
            c_both.close()

        # 5. Scenario: Non-equivalent idx_toko_entry_order (on wrong column) -> fail closed without dropping
        db_bad_idx = "toko_reconcile_non_equivalent_idx_test"
        self._create_db(db_bad_idx)
        self._run_psql_file(SQL_BASE, database=db_bad_idx)
        c_bad_idx = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_bad_idx
        )
        try:
            c_bad_idx.autocommit = True
            cur = c_bad_idx.cursor()
            cur.execute("DROP INDEX public.idx_toko_entry_order")
            cur.execute("CREATE UNIQUE INDEX idx_toko_entry_order ON public.trades_tokocrypto (symbol)")
        finally:
            c_bad_idx.close()
        res_bad_idx = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_bad_idx, check=False)
        self.assertNotEqual(res_bad_idx.returncode, 0)
        self.assertIn("INDEX_RECONCILIATION_FAILED", res_bad_idx.stderr)

        # 6. Scenario: Canonical table missing required base columns -> fail closed (MIGRATION_PREFLIGHT_FAILED)
        db_missing_cols = "toko_reconcile_missing_cols_test"
        self._create_db(db_missing_cols)
        c_mc = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_missing_cols
        )
        try:
            c_mc.autocommit = True
            cur = c_mc.cursor()
            cur.execute('CREATE TABLE public."Toko_Crypto_Spot" (id BIGSERIAL PRIMARY KEY, symbol TEXT NOT NULL)')
        finally:
            c_mc.close()
        res_mc = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_missing_cols, check=False)
        self.assertNotEqual(res_mc.returncode, 0)
        self.assertIn("MIGRATION_PREFLIGHT_FAILED", res_mc.stderr)

        # 7. Scenario: Both sequence names existing simultaneously -> fail closed (MIGRATION_SEQUENCE_CONFLICT)
        db_dual_seq = "toko_reconcile_dual_seq_test"
        self._create_db(db_dual_seq)
        self._run_psql_file(SQL_BASE, database=db_dual_seq)
        c_ds = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_dual_seq
        )
        try:
            c_ds.autocommit = True
            cur = c_ds.cursor()
            cur.execute('CREATE SEQUENCE public."Toko_Crypto_Spot_id_seq"')
        finally:
            c_ds.close()
        res_ds = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_dual_seq, check=False)
        self.assertNotEqual(res_ds.returncode, 0)
        self.assertIn("MIGRATION_SEQUENCE_CONFLICT", res_ds.stderr)

        # 8. Scenario: IDENTITY column schema (GENERATED BY DEFAULT AS IDENTITY) -> reconciles cleanly without OWNED BY failure
        db_ident = "toko_reconcile_identity_col_test"
        self._create_db(db_ident)
        c_id = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_ident
        )
        try:
            c_id.autocommit = True
            cur = c_id.cursor()
            cur.execute(
                """
                CREATE TABLE public."Toko_Crypto_Spot" (
                    id                          BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                    symbol                      TEXT NOT NULL,
                    direction                   TEXT NOT NULL DEFAULT 'long',
                    trading_phase               TEXT,
                    supervised                  BOOLEAN NOT NULL DEFAULT TRUE,
                    entry_order_id              TEXT,
                    entry_b_order_id            TEXT,
                    entry_status                TEXT,
                    entry_price                 NUMERIC(30, 10),
                    entry_fill_price            NUMERIC(30, 10),
                    entry_fill_time             BIGINT,
                    entry_qty                   NUMERIC(30, 10),
                    entry_notional_idr          NUMERIC(30, 4),
                    b_order_list_id             TEXT,
                    tp_order_id                 TEXT,
                    sl_order_id                 TEXT,
                    oco_state                   TEXT,
                    exit_status                 TEXT,
                    exit_reason                 TEXT,
                    raw_entry_order             JSONB,
                    raw_exit_detail             JSONB,
                    updated_at                  TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )
            # Run reconciliation TWICE (verifies IDENTITY handling + repeat idempotency) + full downstream chain
            self._run_psql_file(SQL_RECONCILE_TABLE, database=db_ident)
            self._run_psql_file(SQL_RECONCILE_TABLE, database=db_ident)
            self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_ident)
            self._run_psql_file(SQL_STAGE2_OCO, database=db_ident)
            self._run_psql_file(SQL_PHASE_A, database=db_ident)

            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot"
                    (symbol, entry_order_id, entry_status, exit_status, entry_qty, entry_price, entry_notional_idr)
                VALUES ('SOL_IDR', 'IDENT_ORD_1', 'NEW', 'OPEN', 1.0, 1000000, 1000000)
                RETURNING id
                """
            )
            self.assertEqual(cur.fetchone()[0], 1)
        finally:
            c_id.close()

        # 9. Scenario: Unexpected catalog/constraint dependency on idx_toko_entry_order -> fail closed without dropping
        db_idx_dep = "toko_reconcile_idx_dep_test"
        self._create_db(db_idx_dep)
        self._run_psql_file(SQL_BASE, database=db_idx_dep)
        c_dep = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_idx_dep
        )
        try:
            c_dep.autocommit = True
            cur = c_dep.cursor()
            # Create a foreign key referencing trades_tokocrypto(entry_order_id), which binds pg_constraint.conindid
            # AND pg_depend directly to idx_toko_entry_order while keeping its name idx_toko_entry_order
            cur.execute(
                "CREATE TABLE public.child_order_refs (ref_oid TEXT REFERENCES public.trades_tokocrypto (entry_order_id))"
            )
        finally:
            c_dep.close()
        res_dep = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_idx_dep, check=False)
        self.assertNotEqual(res_dep.returncode, 0)
        self.assertIn("INDEX_RECONCILIATION_FAILED", res_dep.stderr)
        # Verify idx_toko_entry_order was NOT dropped
        c_dep2 = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_idx_dep
        )
        try:
            cur = c_dep2.cursor()
            cur.execute("SELECT to_regclass('public.idx_toko_entry_order')")
            self.assertIsNotNone(cur.fetchone()[0])
        finally:
            c_dep2.close()

        # 10. Scenario: Unexpected third index/constraint name on (entry_order_id) -> fail closed
        db_unexp_idx = "toko_reconcile_unexpected_idx_test"
        self._create_db(db_unexp_idx)
        self._run_psql_file(SQL_BASE, database=db_unexp_idx)
        c_unexp = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=db_unexp_idx
        )
        try:
            c_unexp.autocommit = True
            cur = c_unexp.cursor()
            cur.execute(
                "ALTER TABLE public.trades_tokocrypto ADD CONSTRAINT uq_custom_entry_order UNIQUE USING INDEX idx_toko_entry_order"
            )
        finally:
            c_unexp.close()
        res_unexp = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_unexp_idx, check=False)
        self.assertNotEqual(res_unexp.returncode, 0)
        self.assertIn("INDEX_RECONCILIATION_FAILED", res_unexp.stderr)

    # ------------------------------------------------------------------
    # Test 3: Legacy rows preserved & universal execution qty/quote pair
    #         integrity across ALL rows (legacy and contract-v1)
    # ------------------------------------------------------------------
    def test_03_legacy_rows_preserved_and_universal_pair_integrity(self) -> None:
        fresh_db = "toko_phase_a_legacy_upgrade_test"
        self._create_db(fresh_db)
        self._run_psql_file(SQL_BASE, database=fresh_db)
        self._run_psql_file(SQL_RECONCILE_TABLE, database=fresh_db)
        self._run_psql_file(SQL_OCO_ATTEMPTS, database=fresh_db)
        self._run_psql_file(SQL_STAGE2_OCO, database=fresh_db)

        conn = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="postgres", database=fresh_db
        )
        try:
            conn.autocommit = True
            cur = conn.cursor()

            # Insert representative pre-Phase-A legacy rows BEFORE applying SQL_PHASE_A:
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot"
                    (id, symbol, entry_order_id, entry_status, exit_status, oco_state, entry_qty, entry_price, entry_notional_idr)
                VALUES
                    (10, 'SOL_IDR', 'LEG_NEW_1', 'NEW', 'OPEN', '', 0.02, 1250000, 25000),
                    (11, 'ADA_IDR', 'LEG_PART_1', 'PARTIALLY_FILLED', 'OPEN', '', 4.0, 5000, 50000),
                    (12, 'AVAX_IDR', 'LEG_FILL_1', 'FILLED', 'OPEN', 'EXECUTING', 0.24, 115010, 27602.4),
                    (35, 'VIRTUAL_IDR', '926294631', 'FILLED', 'OPEN', 'RECONCILIATION_REQUIRED', 3.1, 9501, 29453.1)
                """
            )

            # Apply Phase A migration on top of populated legacy data
            self._run_psql_file(SQL_PHASE_A, database=fresh_db)

            cur.execute(
                """
                SELECT entry_order_id, entry_status, entry_qty, quantity_contract_version,
                       entry_executed_qty, entry_executed_quote_idr, entry_cancel_reclaim_count
                  FROM public."Toko_Crypto_Spot"
                 ORDER BY id
                """
            )
            rows = cur.fetchall()
            self.assertEqual(len(rows), 4)
            for oid, _st, _eqty, ver, ex_q, ex_quote, rc_cnt in rows:
                self.assertIsNone(ver, f"Legacy row {oid} must NOT be upgraded to contract-v1")
                self.assertIsNone(ex_q, f"Legacy row {oid} must NOT fabricate entry_executed_qty")
                self.assertIsNone(ex_quote, f"Legacy row {oid} must NOT fabricate entry_executed_quote_idr")
                self.assertEqual(rc_cnt, 0)

            # Attempt to upgrade legacy row to quantity_contract_version = 1 via UPDATE -> must fail
            with self.assertRaises(Exception) as ctx:
                cur.execute(
                    """
                    UPDATE public."Toko_Crypto_Spot"
                       SET quantity_contract_version = 1
                     WHERE entry_order_id = 'LEG_NEW_1'
                    """
                )
            self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(ctx.exception))

            # Universal pair integrity on LEGACY rows (quantity_contract_version IS NULL) and contract-v1 rows:
            # 1) Rejected INSERT shapes for both version=NULL and version=1
            rejected_pairs = [
                ("NULL_QTY_POS_QUOTE", None, Decimal("100")),
                ("NULL_QTY_ZERO_QUOTE", None, Decimal("0")),
                ("ZERO_QTY_POS_QUOTE", Decimal("0"), Decimal("100")),
                ("POS_QTY_ZERO_QUOTE", Decimal("10"), Decimal("0")),
                ("POS_QTY_NEG_QUOTE", Decimal("10"), Decimal("-5")),
                ("NEG_QTY_POS_QUOTE", Decimal("-1"), Decimal("100")),
                ("NEG_QTY_NULL_QUOTE", Decimal("-1"), None),
            ]
            for label, bad_qty, bad_quote in rejected_pairs:
                for ver in (None, 1):
                    with self.assertRaises(
                        Exception,
                        msg=f"INSERT should reject ({bad_qty}, {bad_quote}) with version={ver} ({label})",
                    ):
                        cur.execute(
                            """
                            INSERT INTO public."Toko_Crypto_Spot" (
                                symbol, entry_order_id, entry_status, exit_status, oco_state,
                                entry_qty, entry_price, entry_notional_idr,
                                entry_executed_qty, entry_executed_quote_idr, quantity_contract_version
                            ) VALUES (
                                'SOL_IDR', %s, 'NEW', 'OPEN', '',
                                10, 1000, 10000, %s, %s, %s
                            )
                            """,
                            (f"BAD_{label}_{ver}", bad_qty, bad_quote, ver),
                        )

            # 2) Rejected direct UPDATE shapes on legacy row LEG_NEW_1 (quantity_contract_version IS NULL)
            cur.execute('SELECT * FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s', ("LEG_NEW_1",))
            leg_new_before = cur.fetchone()
            for label, bad_qty, bad_quote in rejected_pairs:
                with self.assertRaises(
                    Exception,
                    msg=f"UPDATE on legacy row should reject ({bad_qty}, {bad_quote}) ({label})",
                ) as upd_ctx:
                    cur.execute(
                        """
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_executed_qty = %s,
                               entry_executed_quote_idr = %s
                         WHERE entry_order_id = 'LEG_NEW_1'
                        """,
                        (bad_qty, bad_quote),
                    )
                self.assertIn("chk_toko_spot_", str(upd_ctx.exception))
                cur.execute('SELECT * FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s', ("LEG_NEW_1",))
                self.assertEqual(cur.fetchone(), leg_new_before)

            # 3) Accepted shapes on legacy rows (quantity_contract_version IS NULL):
            #    - (NULL, NULL)
            #    - (0, 0)
            #    - (10, NULL) in RECONCILIATION_REQUIRED
            #    - (10, 100)
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr,
                    entry_executed_qty, entry_executed_quote_idr, quantity_contract_version
                ) VALUES
                    ('SOL_IDR', 'LEG_OK_NULLS', 'NEW', 'OPEN', '', 10, 1000, 10000, NULL, NULL, NULL),
                    ('SOL_IDR', 'LEG_OK_ZEROS', 'CANCELED', 'CANCELED', '', 10, 1000, 10000, 0, 0, NULL),
                    ('SOL_IDR', 'LEG_OK_RECON', 'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED', 10, 1000, 10000, 4, NULL, NULL),
                    ('SOL_IDR', 'LEG_OK_PAIRED', 'PARTIALLY_FILLED', 'OPEN', '', 10, 1000, 10000, 4, 4000, NULL)
                """
            )
            # Verify legacy row contract version stayed NULL
            cur.execute(
                """
                SELECT COUNT(*) FROM public."Toko_Crypto_Spot"
                 WHERE entry_order_id LIKE 'LEG_OK_%' AND quantity_contract_version IS NOT NULL
                """
            )
            self.assertEqual(cur.fetchone()[0], 0)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Test 4: Contract-v1 placeholder rejection & legitimate placeholder workflow
    # ------------------------------------------------------------------
    def test_04_contract_v1_placeholder_rejection_and_legitimate_workflow(self) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()

            # 1. Reject quantity_contract_version = 1 on INSERT for empty, whitespace, SUBMITTING_%, PLACEHOLDER%, DRY_%,
            #    and unconfirmed submission states
            invalid_v1_inserts = [
                ("EMPTY_OID", "", "NEW", ""),
                ("SPACE_OID", "   ", "NEW", ""),
                ("SUBMITTING_UPPER", "SUBMITTING_abc123", "NEW", ""),
                ("SUBMITTING_LOWER", "submitting_abc123", "NEW", ""),
                ("PLACEHOLDER_OID", "PLACEHOLDER_99", "NEW", ""),
                ("DRY_OID", "DRY_1795000000", "NEW", ""),
                ("PENDING_STATUS", "990099", "ENTRY_SUBMISSION_PENDING", ""),
                ("UNKNOWN_STATUS", "990100", "ENTRY_SUBMISSION_UNKNOWN", ""),
                ("PENDING_OCO", "990101", "NEW", "ENTRY_SUBMISSION_PENDING"),
            ]
            for label, bad_oid, bad_entry_st, bad_oco_st in invalid_v1_inserts:
                with self.assertRaises(
                    Exception,
                    msg=f"Contract-v1 INSERT must reject {label} (oid={bad_oid!r}, st={bad_entry_st!r})",
                ):
                    cur.execute(
                        """
                        INSERT INTO public."Toko_Crypto_Spot" (
                            symbol, entry_order_id, entry_status, exit_status, oco_state,
                            entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                        ) VALUES (
                            'MANTA_IDR', %s, %s, 'OPEN', %s,
                            37.15, 727.0, 27008.05, 1
                        )
                        """,
                        (bad_oid, bad_entry_st, bad_oco_st),
                    )

            # 2. Legitimate placeholder workflow:
            #    Step A: Insert SUBMITTING_% placeholder with quantity_contract_version = NULL
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                ) VALUES
                    ('MANTA_IDR', 'SUBMITTING_ok_1', 'ENTRY_SUBMISSION_PENDING', 'OPEN', 'ENTRY_SUBMISSION_PENDING', 37.15, 727.0, 27008.05, NULL),
                    ('MANTA_IDR', 'SUBMITTING_ambig_1', 'ENTRY_SUBMISSION_PENDING', 'OPEN', 'ENTRY_SUBMISSION_PENDING', 20.0, 727.0, 14540.0, NULL)
                """
            )

            #    Reject upgrading SUBMITTING_ok_1 to quantity_contract_version = 1 while entry_order_id is still SUBMITTING_%
            sub_before = self._fetch_row("SUBMITTING_ok_1")
            with self.assertRaises(Exception) as ctx_sub1:
                cur.execute(
                    """
                    UPDATE public."Toko_Crypto_Spot"
                       SET quantity_contract_version = 1
                     WHERE entry_order_id = 'SUBMITTING_ok_1'
                    """
                )
            self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(ctx_sub1.exception))
            self.assertEqual(self._fetch_row("SUBMITTING_ok_1"), sub_before)

            #    Reject upgrading SUBMITTING_ok_1 to quantity_contract_version = 1 if entry_qty is altered during binding
            with self.assertRaises(Exception) as ctx_sub2:
                cur.execute(
                    """
                    UPDATE public."Toko_Crypto_Spot"
                       SET entry_order_id = '990001',
                           entry_status = 'NEW',
                           oco_state = '',
                           entry_qty = 10.0,
                           quantity_contract_version = 1
                     WHERE entry_order_id = 'SUBMITTING_ok_1'
                    """
                )
            self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(ctx_sub2.exception))
            self.assertEqual(self._fetch_row("SUBMITTING_ok_1"), sub_before)

            #    Step B1: Legitimate binding of SUBMITTING_ok_1 -> confirmed real orderId '990001' with quantity_contract_version = 1
            cur.execute(
                """
                UPDATE public."Toko_Crypto_Spot"
                   SET entry_order_id = '990001',
                       entry_status = 'NEW',
                       oco_state = '',
                       quantity_contract_version = 1
                 WHERE entry_order_id = 'SUBMITTING_ok_1'
                """
            )
            row_ok = self._fetch_row("990001")
            self.assertIsNotNone(row_ok)
            self.assertEqual(row_ok["quantity_contract_version"], 1)
            self.assertEqual(Decimal(str(row_ok["entry_qty"])), Decimal("37.15"))

            #    Step B2: Legitimate ambiguous-POST transition of SUBMITTING_ambig_1 -> RECONCILIATION_REQUIRED (remains legacy NULL)
            cur.execute(
                """
                UPDATE public."Toko_Crypto_Spot"
                   SET entry_status = 'RECONCILIATION_REQUIRED',
                       oco_state = 'ENTRY_SUBMISSION_UNKNOWN'
                 WHERE entry_order_id = 'SUBMITTING_ambig_1'
                """
            )
            row_ambig = self._fetch_row("SUBMITTING_ambig_1")
            self.assertIsNotNone(row_ambig)
            self.assertIsNone(row_ambig["quantity_contract_version"])
            self.assertEqual(row_ambig["entry_status"], "RECONCILIATION_REQUIRED")
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Test 5: Direct UPDATE co-monotonicity, active lease tamper protection,
    #         state-machine bypass protection, actual DB role privileges,
    #         and Trade #35 protection
    # ------------------------------------------------------------------
    def test_05_direct_update_hardening_role_privileges_and_trade35_protection(self) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    id, symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr,
                    entry_executed_qty, entry_executed_quote_idr, entry_fill_price,
                    quantity_contract_version
                ) VALUES
                    (20, 'AVAX_IDR', 'ORD_V1_NEW', 'NEW', 'OPEN', '', 10.0, 100000.0, 1000000.0, NULL, NULL, NULL, 1),
                    (21, 'AVAX_IDR', 'ORD_V1_PART', 'PARTIALLY_FILLED', 'OPEN', '', 10.0, 100000.0, 1000000.0, 4.0, 400000.0, 100000.0, 1),
                    (22, 'AVAX_IDR', 'ORD_LEG_PART', 'PARTIALLY_FILLED', 'OPEN', '', 10.0, 100000.0, 1000000.0, 4.0, 400000.0, 100000.0, NULL),
                    (23, 'AVAX_IDR', 'ORD_LEG_RECON', 'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED', 10.0, 100000.0, 1000000.0, 4.0, NULL, 100000.0, NULL),
                    (35, 'VIRTUAL_IDR', '926294631', 'FILLED', 'OPEN', 'RECONCILIATION_REQUIRED', 3.1, 9501.0, 29453.1, NULL, NULL, 9501.0, NULL)
                """
            )

            # Claim a real cancel lease on ORD_V1_NEW via RPC so we can test direct-UPDATE lease tampering
            claim_res = self._call_rpc(
                conn,
                "SELECT public.claim_tokocrypto_stale_entry_cancel('ORD_V1_NEW', 'worker-1', 60)",
            )
            self.assertEqual(claim_res["status"], "CLAIMED")

            # 1. Direct UPDATE cannot create hybrid execution pairs, regress qty/quote, or mutate fill price illegally
            snap_leg_part = self._fetch_row("ORD_LEG_PART")
            snap_v1_part = self._fetch_row("ORD_V1_PART")
            snap_leg_recon = self._fetch_row("ORD_LEG_RECON")
            hybrid_and_regression_updates = [
                # Qty increases while quote stays unchanged: (4, 400000) -> (5, 400000) on legacy row
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_qty = 5.0 WHERE entry_order_id = \'ORD_LEG_PART\''),
                # Quote increases while qty stays unchanged: (4, 400000) -> (4, 500000) on legacy row
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_quote_idr = 500000.0 WHERE entry_order_id = \'ORD_LEG_PART\''),
                # Qty decreases while quote stays unchanged: (4, 400000) -> (3, 400000) [P2 closure]
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_qty = 3.0 WHERE entry_order_id = \'ORD_LEG_PART\''),
                # Quote decreases while qty stays unchanged: (4, 400000) -> (4, 300000) [P2 closure]
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_quote_idr = 300000.0 WHERE entry_order_id = \'ORD_LEG_PART\''),
                # Qty decreases proportionally: (4, 400000) -> (3, 300000)
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_qty = 3.0, entry_executed_quote_idr = 300000.0 WHERE entry_order_id = \'ORD_LEG_PART\''),
                # Quote cleared to NULL after being set
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_quote_idr = NULL WHERE entry_order_id = \'ORD_LEG_PART\''),
                # Fill price changes while (qty, quote) stays unchanged on paired legacy row
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_fill_price = 105000.0 WHERE entry_order_id = \'ORD_LEG_PART\''),
                # R1-1: Clearing entry_fill_price to NULL on advancing execution (4, 400000, 100000) -> (5, 500000, NULL)
                ("ORD_LEG_PART", snap_leg_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_qty = 5.0, entry_executed_quote_idr = 500000.0, entry_fill_price = NULL WHERE entry_order_id = \'ORD_LEG_PART\''),
                # R1-1: Fill price changing on incomplete reconciliation row (4, NULL, 100000) -> (4, NULL, 999999)
                ("ORD_LEG_RECON", snap_leg_recon, 'UPDATE public."Toko_Crypto_Spot" SET entry_fill_price = 999999.0 WHERE entry_order_id = \'ORD_LEG_RECON\''),
                # Qty increases while quote stays unchanged on contract-v1 row
                ("ORD_V1_PART", snap_v1_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_qty = 5.0 WHERE entry_order_id = \'ORD_V1_PART\''),
                # Quote increases while qty stays unchanged on contract-v1 row
                ("ORD_V1_PART", snap_v1_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_executed_quote_idr = 500000.0 WHERE entry_order_id = \'ORD_V1_PART\''),
            ]
            for target_oid, snap_before, stmt in hybrid_and_regression_updates:
                with self.assertRaises(Exception, msg=f"Should have rejected hybrid/regressive UPDATE: {stmt}") as h_ctx:
                    cur.execute(stmt)
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(h_ctx.exception))
                self.assertEqual(self._fetch_row(target_oid), snap_before)

            # Legitimate co-monotonic direct UPDATE on legacy row (4, 400000) -> (5, 500000) is preserved
            cur.execute(
                """
                UPDATE public."Toko_Crypto_Spot"
                   SET entry_executed_qty = 5.0,
                       entry_executed_quote_idr = 500000.0
                 WHERE entry_order_id = 'ORD_LEG_PART'
                """
            )
            leg_after = self._fetch_row("ORD_LEG_PART")
            self.assertEqual(
                (leg_after["entry_executed_qty"], leg_after["entry_executed_quote_idr"]),
                (Decimal("5.0"), Decimal("500000.0")),
            )

            # 2. Direct UPDATE cannot tamper with active cancel lease on ORD_V1_NEW (or claim a lease on ORD_LEG_PART)
            snap_v1_new = self._fetch_row("ORD_V1_NEW")
            snap_leg_part2 = self._fetch_row("ORD_LEG_PART")
            lease_tamper_updates = [
                ("ORD_V1_NEW", snap_v1_new, 'UPDATE public."Toko_Crypto_Spot" SET entry_cancel_expires_at = NOW() + INTERVAL \'120 seconds\' WHERE entry_order_id = \'ORD_V1_NEW\''),
                ("ORD_V1_NEW", snap_v1_new, 'UPDATE public."Toko_Crypto_Spot" SET entry_cancel_claimed_at = NOW() - INTERVAL \'59 seconds\', entry_cancel_expires_at = NOW() + INTERVAL \'1 second\' WHERE entry_order_id = \'ORD_V1_NEW\''),
                ("ORD_V1_NEW", snap_v1_new, 'UPDATE public."Toko_Crypto_Spot" SET entry_cancel_token = \'forged-token-123\' WHERE entry_order_id = \'ORD_V1_NEW\''),
                ("ORD_V1_NEW", snap_v1_new, 'UPDATE public."Toko_Crypto_Spot" SET entry_cancel_owner = \'attacker\' WHERE entry_order_id = \'ORD_V1_NEW\''),
                ("ORD_V1_NEW", snap_v1_new, 'UPDATE public."Toko_Crypto_Spot" SET entry_cancel_reclaim_count = entry_cancel_reclaim_count + 1 WHERE entry_order_id = \'ORD_V1_NEW\''),
                ("ORD_V1_NEW", snap_v1_new, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'CANCELED\', exit_status = \'CANCELED\', entry_cancel_token = NULL, entry_cancel_owner = NULL, entry_cancel_claimed_at = NULL, entry_cancel_ttl_sec = NULL, entry_cancel_expires_at = NULL WHERE entry_order_id = \'ORD_V1_NEW\''),
                ("ORD_LEG_PART", snap_leg_part2, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'ENTRY_CANCEL_PENDING\', entry_cancel_token = \'direct-tok\', entry_cancel_owner = \'w1\', entry_cancel_claimed_at = NOW(), entry_cancel_ttl_sec = 60, entry_cancel_expires_at = NOW() + INTERVAL \'60 seconds\' WHERE entry_order_id = \'ORD_LEG_PART\''),
            ]
            for target_oid, snap_before, stmt in lease_tamper_updates:
                with self.assertRaises(Exception, msg=f"Should have rejected lease tamper UPDATE: {stmt}") as l_ctx:
                    cur.execute(stmt)
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(l_ctx.exception))
                self.assertEqual(self._fetch_row(target_oid), snap_before)

            # 2b. R2-1 Adversarial RPC Spoofing Attacks executed against PostgreSQL 17.11:
            # Attack A: Direct UPDATE after SET LOCAL of expected GUC (both postgres and service_role)
            for attack_role in (None, "service_role"):
                conn.autocommit = False
                try:
                    if attack_role:
                        cur.execute(f"SET LOCAL ROLE {attack_role}")
                    cur.execute("SET LOCAL tokocrypto.phase_a_rpc_active = 'reclaim_tokocrypto_stale_entry_cancel'")
                    with self.assertRaises(Exception) as atk_a:
                        cur.execute(
                            """
                            UPDATE public."Toko_Crypto_Spot"
                               SET entry_cancel_token = 'spoofed-tok',
                                   entry_cancel_reclaim_count = entry_cancel_reclaim_count + 1
                             WHERE entry_order_id = 'ORD_V1_NEW'
                            """
                        )
                    self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(atk_a.exception))
                finally:
                    conn.rollback()
                    conn.autocommit = True
            self.assertEqual(self._fetch_row("ORD_V1_NEW"), snap_v1_new)

            # Attack B: DO $$ block setting GUC AND embedding RPC name in SQL statement text (both postgres and service_role)
            for attack_role in (None, "service_role"):
                conn.autocommit = False
                try:
                    if attack_role:
                        cur.execute(f"SET LOCAL ROLE {attack_role}")
                    with self.assertRaises(Exception) as atk_b:
                        cur.execute(
                            """
                            DO $$
                            BEGIN
                                PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
                                UPDATE public."Toko_Crypto_Spot"
                                   SET entry_status = 'FILLED',
                                       oco_state = 'OCO_NOT_ATTEMPTED',
                                       entry_executed_qty = 10.0,
                                       entry_executed_quote_idr = 1000000.0
                                 WHERE entry_order_id = 'ORD_V1_PART'
                                   AND 'transition_tokocrypto_phase_a_entry' IS NOT NULL;
                            END;
                            $$;
                            """
                        )
                    self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(atk_b.exception))
                finally:
                    conn.rollback()
                    conn.autocommit = True
            self.assertEqual(self._fetch_row("ORD_V1_PART"), snap_v1_part)

            # Attack C: Caller-created function in pg_temp as service_role attempting to spoof exact RPC name/signature
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                cur.execute(
                    """
                    CREATE FUNCTION pg_temp.transition_tokocrypto_phase_a_entry(
                        TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB
                    ) RETURNS VOID LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_status = 'FILLED',
                               oco_state = 'OCO_NOT_ATTEMPTED',
                               entry_executed_qty = 10.0,
                               entry_executed_quote_idr = 1000000.0
                         WHERE entry_order_id = 'ORD_V1_PART';
                    END;
                    $$;
                    """
                )
                with self.assertRaises(Exception) as atk_c1:
                    cur.execute(
                        "SELECT pg_temp.transition_tokocrypto_phase_a_entry('ORD_V1_PART', ARRAY['PARTIALLY_FILLED'], 'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED', 10, 1000000, 100000, 1795000000000, 0.1, TRUE, FALSE, NULL, NULL, NULL)"
                    )
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(atk_c1.exception))
            finally:
                conn.rollback()
                conn.autocommit = True
            self.assertEqual(self._fetch_row("ORD_V1_PART"), snap_v1_part)

            # Attack D: Caller-created function in alternate schema spoof_rpc as postgres attempting to spoof exact RPC name/signature
            conn.autocommit = False
            try:
                cur.execute("CREATE SCHEMA spoof_rpc")
                cur.execute(
                    """
                    CREATE FUNCTION spoof_rpc.transition_tokocrypto_phase_a_entry(
                        TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB
                    ) RETURNS VOID LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_status = 'FILLED',
                               oco_state = 'OCO_NOT_ATTEMPTED',
                               entry_executed_qty = 10.0,
                               entry_executed_quote_idr = 1000000.0
                         WHERE entry_order_id = 'ORD_V1_PART';
                    END;
                    $$;
                    """
                )
                with self.assertRaises(Exception) as atk_d:
                    cur.execute(
                        "SELECT spoof_rpc.transition_tokocrypto_phase_a_entry('ORD_V1_PART', ARRAY['PARTIALLY_FILLED'], 'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED', 10, 1000000, 100000, 1795000000000, 0.1, TRUE, FALSE, NULL, NULL, NULL)"
                    )
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(atk_d.exception))
            finally:
                conn.rollback()
                conn.autocommit = True
            self.assertEqual(self._fetch_row("ORD_V1_PART"), snap_v1_part)

            # Attack E: service_role cannot create functions in schema public (REVOKE CREATE ON SCHEMA public)
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                with self.assertRaises(Exception) as atk_e:
                    cur.execute("CREATE FUNCTION public._service_role_spoof() RETURNS INT LANGUAGE sql AS 'SELECT 1'")
                self.assertIn("permission denied", str(atk_e.exception).lower())
            finally:
                conn.rollback()
                conn.autocommit = True

            # 3. Direct UPDATE cannot bypass protected Phase A state transitions & R1-2 zero-fill terminal consistency
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr,
                    entry_fill_time, quantity_contract_version
                ) VALUES
                    ('SOL_IDR', 'LEG_WITH_FILL_TIME', 'NEW', 'OPEN', '', 1.0, 1000000.0, 1000000.0, 1795000000000, NULL),
                    ('SOL_IDR', 'LEG_NEW_FOR_MON', 'NEW', 'OPEN', '', 1.0, 1000000.0, 1000000.0, NULL, NULL),
                    ('SOL_IDR', 'LEG_EMPTY_PX', 'NEW', 'OPEN', '', 1.0, 1000000.0, 1000000.0, NULL, NULL)
                """
            )
            snap_fill_time = self._fetch_row("LEG_WITH_FILL_TIME")
            snap_leg_new_mon = self._fetch_row("LEG_NEW_FOR_MON")
            snap_leg_empty_px = self._fetch_row("LEG_EMPTY_PX")
            snap_t35 = self._fetch_row("926294631")

            state_bypass_updates = [
                # Contract-v1 row ORD_V1_PART cannot transition to FILLED via direct table UPDATE
                ("ORD_V1_PART", snap_v1_part, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'FILLED\', oco_state = \'OCO_NOT_ATTEMPTED\', entry_executed_qty = 10.0, entry_executed_quote_idr = 1000000.0 WHERE entry_order_id = \'ORD_V1_PART\''),
                # R1-2: Legacy PARTIALLY_FILLED + positive qty + exit_status=CANCELED (contradictory zero-fill terminal)
                ("ORD_LEG_PART", snap_leg_part2, 'UPDATE public."Toko_Crypto_Spot" SET exit_status = \'CANCELED\' WHERE entry_order_id = \'ORD_LEG_PART\''),
                # R1-2: Legacy PARTIALLY_FILLED cannot transition to zero-fill CANCELED
                ("ORD_LEG_PART", snap_leg_part2, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'CANCELED\', exit_status = \'CANCELED\', exit_reason = \'TRY_CANCEL\' WHERE entry_order_id = \'ORD_LEG_PART\''),
                # R1-2: NEW + entry_fill_time + terminal CANCELED rejected even when qty/quote are NULL
                ("LEG_WITH_FILL_TIME", snap_fill_time, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'CANCELED\', exit_status = \'CANCELED\', exit_reason = \'STALE\' WHERE entry_order_id = \'LEG_WITH_FILL_TIME\''),
                # R1-2: Contradictory entry_status=CANCELED + exit_status=OPEN rejected
                ("LEG_NEW_FOR_MON", snap_leg_new_mon, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'CANCELED\', exit_reason = \'STALE\' WHERE entry_order_id = \'LEG_NEW_FOR_MON\''),
                # R1-1: Introducing positive fill_price on empty NEW row (NULL, NULL, NULL) -> (NULL, NULL, 10) rejected
                ("LEG_EMPTY_PX", snap_leg_empty_px, 'UPDATE public."Toko_Crypto_Spot" SET entry_fill_price = 10.0 WHERE entry_order_id = \'LEG_EMPTY_PX\''),
                # R2-2: Legacy direct status bypasses without required verification:
                #   a) NEW -> FILLED / OCO_NOT_ATTEMPTED without entry_fill_time
                ("LEG_NEW_FOR_MON", snap_leg_new_mon, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'FILLED\', oco_state = \'OCO_NOT_ATTEMPTED\', entry_fill_price = 1000000.0 WHERE entry_order_id = \'LEG_NEW_FOR_MON\''),
                #   b) NEW -> FILLED / EXECUTING (skipping OCO claim)
                ("LEG_NEW_FOR_MON", snap_leg_new_mon, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'FILLED\', oco_state = \'EXECUTING\', entry_fill_price = 1000000.0, entry_fill_time = 1795000000000 WHERE entry_order_id = \'LEG_NEW_FOR_MON\''),
                #   c) NEW -> CANCELED without exit_reason
                ("LEG_NEW_FOR_MON", snap_leg_new_mon, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'CANCELED\', exit_status = \'CANCELED\' WHERE entry_order_id = \'LEG_NEW_FOR_MON\''),
                # Row in RECONCILIATION_REQUIRED (ORD_LEG_RECON) cannot escape to FILLED or NEW via direct UPDATE
                ("ORD_LEG_RECON", snap_leg_recon, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'FILLED\', oco_state = \'OCO_NOT_ATTEMPTED\' WHERE entry_order_id = \'ORD_LEG_RECON\''),
                ("ORD_LEG_RECON", snap_leg_recon, 'UPDATE public."Toko_Crypto_Spot" SET entry_status = \'NEW\', oco_state = \'\' WHERE entry_order_id = \'ORD_LEG_RECON\''),
                # Mutating Trade #35 directly
                ("926294631", snap_t35, 'UPDATE public."Toko_Crypto_Spot" SET oco_state = \'OCO_NOT_ATTEMPTED\' WHERE entry_order_id = \'926294631\''),
            ]
            for target_oid, snap_before, stmt in state_bypass_updates:
                with self.assertRaises(Exception, msg=f"Should have rejected state-machine bypass: {stmt}") as s_ctx:
                    cur.execute(stmt)
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(s_ctx.exception))
                self.assertEqual(self._fetch_row(target_oid), snap_before)

            # R2-2: Legacy NEW -> legitimate existing runtime monitor transition -> FILLED -> Phase B OCO/TP_HIT succeeds,
            #       and once FILLED, legacy execution evidence is permanently immutable!
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                cur.execute(
                    """
                    UPDATE public."Toko_Crypto_Spot"
                       SET entry_status = 'FILLED',
                           oco_state = 'OCO_NOT_ATTEMPTED',
                           entry_fill_price = 1000000.0,
                           entry_fill_time = 1795000000000,
                           updated_at = NOW()
                     WHERE entry_order_id = 'LEG_NEW_FOR_MON'
                    """
                )
                conn.commit()
            finally:
                conn.autocommit = True

            leg_filled = self._fetch_row("LEG_NEW_FOR_MON")
            self.assertEqual(leg_filled["entry_status"], "FILLED")
            self.assertIsNone(leg_filled["quantity_contract_version"])

            # Legacy FILLED -> execution evidence mutation MUST BE REJECTED (zero mutation)
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                with self.assertRaises(Exception) as lf_ctx:
                    cur.execute(
                        """
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_fill_price = 999999.0
                         WHERE entry_order_id = 'LEG_NEW_FOR_MON'
                        """
                    )
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(lf_ctx.exception))
            finally:
                conn.rollback()
                conn.autocommit = True
            self.assertEqual(self._fetch_row("LEG_NEW_FOR_MON"), leg_filled)

            # Legacy FILLED -> legitimate Phase B OCO + TP_HIT resolution succeeds
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                cur.execute(
                    """
                    UPDATE public."Toko_Crypto_Spot"
                       SET oco_state = 'TP_HIT',
                           exit_status = 'TP_HIT',
                           exit_reason = 'OCO_TRIGGERED',
                           exit_price = 1100000.0,
                           updated_at = NOW()
                     WHERE entry_order_id = 'LEG_NEW_FOR_MON'
                    """
                )
                conn.commit()
            finally:
                conn.autocommit = True
            self.assertEqual(self._fetch_row("LEG_NEW_FOR_MON")["exit_status"], "TP_HIT")

            # 4. Test actual database roles: anon, authenticated, and service_role
            for unpriv_role in ("anon", "authenticated"):
                conn.autocommit = False
                try:
                    cur.execute(f"SET LOCAL ROLE {unpriv_role}")
                    with self.assertRaises(Exception):
                        cur.execute('SELECT COUNT(*) FROM public."Toko_Crypto_Spot"')
                    conn.rollback()

                    cur.execute(f"SET LOCAL ROLE {unpriv_role}")
                    with self.assertRaises(Exception):
                        cur.execute(
                            'UPDATE public."Toko_Crypto_Spot" SET updated_at = NOW() WHERE entry_order_id = \'ORD_LEG_PART\''
                        )
                    conn.rollback()

                    cur.execute(f"SET LOCAL ROLE {unpriv_role}")
                    with self.assertRaises(Exception):
                        cur.execute(
                            "SELECT public.claim_tokocrypto_stale_entry_cancel('ORD_V1_PART', 'anon-w', 60)"
                        )
                    conn.rollback()
                finally:
                    conn.rollback()
                    conn.autocommit = True

            # Test as service_role (the actual runtime PostgREST role):
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                # service_role is blocked from direct Phase A contract-v1 bypass
                with self.assertRaises(Exception):
                    cur.execute(
                        """
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_status = 'FILLED',
                               oco_state = 'OCO_NOT_ATTEMPTED',
                               entry_executed_qty = 10.0,
                               entry_executed_quote_idr = 1000000.0
                         WHERE entry_order_id = 'ORD_V1_PART'
                        """
                    )
                conn.rollback()

                # service_role is blocked from direct cancel lease tampering
                cur.execute("SET LOCAL ROLE service_role")
                with self.assertRaises(Exception):
                    cur.execute(
                        """
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_cancel_expires_at = NOW() + INTERVAL '300 seconds'
                         WHERE entry_order_id = 'ORD_V1_NEW'
                        """
                    )
                conn.rollback()

                # service_role CAN transition ORD_V1_PART via the authorized Phase A RPC
                cur.execute("SET LOCAL ROLE service_role")
                rpc_res = self._call_rpc(
                    conn,
                    """
                    SELECT public.transition_tokocrypto_phase_a_entry(
                        'ORD_V1_PART', ARRAY['PARTIALLY_FILLED'],
                        'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED',
                        10.0, 1000000.0, 100000.0, 1795000000000, 0.1, TRUE, FALSE
                    )
                    """,
                )
                self.assertEqual(rpc_res["status"], "UPDATED")
                conn.commit()
            finally:
                conn.autocommit = True

            # Once ORD_V1_PART is FILLED, even service_role cannot mutate its Phase A execution evidence directly
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                with self.assertRaises(Exception):
                    cur.execute(
                        """
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_status = 'NEW'
                         WHERE entry_order_id = 'ORD_V1_PART'
                        """
                    )
                conn.rollback()
            finally:
                conn.autocommit = True

            # 5. Verify Trade #35 is rejected by all 5 Phase A RPCs and remains completely unmodified
            r1 = self._call_rpc(
                conn,
                "SELECT public.transition_tokocrypto_phase_a_entry('926294631', ARRAY['FILLED'], 'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED')",
            )
            r2 = self._call_rpc(
                conn,
                "SELECT public.claim_tokocrypto_stale_entry_cancel('926294631', 'worker-1', 60)",
            )
            r3 = self._call_rpc(
                conn,
                "SELECT public.verify_tokocrypto_stale_entry_cancel('926294631', 'tok-1', 15)",
            )
            r4 = self._call_rpc(
                conn,
                "SELECT public.reclaim_tokocrypto_stale_entry_cancel('926294631', 'worker-2', 60)",
            )
            r5 = self._call_rpc(
                conn,
                "SELECT public.finalize_tokocrypto_stale_entry_cancel('926294631', 'tok-1', 'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED')",
            )
            for res in (r1, r2, r3, r4, r5):
                self.assertEqual(res["status"], "INVALID_STATE")
                self.assertEqual(res["reason"], "EXCLUDED_TRADE")

            t35 = self._fetch_row("926294631")
            self.assertEqual(t35["id"], 35)
            self.assertEqual(t35["symbol"], "VIRTUAL_IDR")
            self.assertEqual(t35["entry_status"], "FILLED")
            self.assertEqual(t35["oco_state"], "RECONCILIATION_REQUIRED")
            self.assertIsNone(t35["quantity_contract_version"])
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Test 6: V3.5.6 quantity/quote pairing cases & one-sided quote
    #         rejection in BOTH transition and finalize RPCs
    # ------------------------------------------------------------------
    def test_06_v356_pairing_cases_and_one_sided_quote_rejection_in_both_rpcs(self) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()

            def _seed_entry(
                oid: str, st: str, oco: str, q_db, quote_db, price_db=Decimal("10")
            ) -> None:
                cur.execute('DELETE FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s', (oid,))
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr,
                        entry_executed_qty, entry_executed_quote_idr, entry_fill_price,
                        quantity_contract_version
                    ) VALUES (
                        'MANTA_IDR', %s, %s, 'OPEN', %s,
                        20.0, 10.0, 200.0,
                        %s, %s, %s, 1
                    )
                    """,
                    (oid, st, oco, q_db, quote_db, price_db if q_db is not None else None),
                )

            def _seed_cancel_pending(
                oid: str, token: str, q_db, quote_db, price_db=Decimal("10")
            ) -> None:
                cur.execute('DELETE FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s', (oid,))
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr,
                        entry_executed_qty, entry_executed_quote_idr, entry_fill_price,
                        entry_cancel_token, entry_cancel_owner, entry_cancel_claimed_at,
                        entry_cancel_ttl_sec, entry_cancel_expires_at,
                        quantity_contract_version
                    ) VALUES (
                        'MANTA_IDR', %s, 'ENTRY_CANCEL_PENDING', 'OPEN', '',
                        20.0, 10.0, 200.0,
                        %s, %s, %s,
                        %s, 'worker-1', NOW(), 60, NOW() + INTERVAL '60 seconds',
                        1
                    )
                    """,
                    (oid, q_db, quote_db, price_db if q_db is not None else None, token),
                )

            # --------------------------------------------------------------
            # A. transition_tokocrypto_phase_a_entry one-sided & pairing matrix
            # --------------------------------------------------------------
            # 1) Existing (10, 100, price=10) + incoming (10, NULL, price=12.5) -> REJECTED
            _seed_entry("TR_SAME_QTY_NULL_QUOTE", "PARTIALLY_FILLED", "", Decimal("10"), Decimal("100"))
            tr_same_null = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'TR_SAME_QTY_NULL_QUOTE', ARRAY['PARTIALLY_FILLED'],
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    10, NULL, 12.5, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(tr_same_null["status"], "INVALID_STATE")
            self.assertEqual(tr_same_null["reason"], "MISSING_PAIRED_QUOTE_FOR_EXISTING_PAIR")
            r_tr1 = self._fetch_row("TR_SAME_QTY_NULL_QUOTE")
            self.assertEqual(r_tr1["entry_status"], "PARTIALLY_FILLED")
            self.assertEqual(r_tr1["entry_executed_qty"], Decimal("10"))
            self.assertEqual(r_tr1["entry_executed_quote_idr"], Decimal("100"))
            self.assertEqual(r_tr1["entry_fill_price"], Decimal("10"))

            # Also verify if row is ALREADY in RECONCILIATION_REQUIRED with (10, 100), incoming (10, NULL, price=12.5) is REJECTED
            _seed_entry(
                "TR_RECON_SAME_QTY_NULL_QUOTE",
                "RECONCILIATION_REQUIRED",
                "RECONCILIATION_REQUIRED",
                Decimal("10"),
                Decimal("100"),
            )
            tr_recon_same_null = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'TR_RECON_SAME_QTY_NULL_QUOTE', ARRAY['RECONCILIATION_REQUIRED'],
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    10, NULL, 12.5, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(tr_recon_same_null["status"], "INVALID_STATE")
            self.assertEqual(tr_recon_same_null["reason"], "MISSING_PAIRED_QUOTE_FOR_EXISTING_PAIR")
            r_tr1b = self._fetch_row("TR_RECON_SAME_QTY_NULL_QUOTE")
            self.assertEqual(r_tr1b["entry_executed_qty"], Decimal("10"))
            self.assertEqual(r_tr1b["entry_executed_quote_idr"], Decimal("100"))
            self.assertEqual(r_tr1b["entry_fill_price"], Decimal("10"))

            # 2) Existing (10, 100, price=10) + incoming (11, NULL, price=11.5) -> REJECTED (Case 1)
            _seed_entry("PAIR_C1", "PARTIALLY_FILLED", "", Decimal("10"), Decimal("100"))
            c1 = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_C1', ARRAY['PARTIALLY_FILLED'], 'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    11, NULL, 11.5, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c1["status"], "INVALID_STATE")
            self.assertEqual(c1["reason"], "MISSING_PAIRED_QUOTE_FOR_QTY_ADVANCE")
            row_c1 = self._fetch_row("PAIR_C1")
            self.assertEqual(row_c1["entry_status"], "PARTIALLY_FILLED")
            self.assertEqual(
                (row_c1["entry_executed_qty"], row_c1["entry_executed_quote_idr"], row_c1["entry_fill_price"]),
                (Decimal("10"), Decimal("100"), Decimal("10")),
            )

            # 3) Existing (10, 100) + incoming (NULL, 110) -> REJECTED (Case 2)
            _seed_entry("PAIR_C2", "PARTIALLY_FILLED", "", Decimal("10"), Decimal("100"))
            c2 = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_C2', ARRAY['PARTIALLY_FILLED'], 'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    NULL, 110, 10, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c2["status"], "INVALID_STATE")
            self.assertEqual(c2["reason"], "UNPAIRED_QUOTE_WITHOUT_QTY")
            row_c2 = self._fetch_row("PAIR_C2")
            self.assertEqual(row_c2["entry_status"], "PARTIALLY_FILLED")
            self.assertEqual(
                (row_c2["entry_executed_qty"], row_c2["entry_executed_quote_idr"]),
                (Decimal("10"), Decimal("100")),
            )

            # 4) Existing (10, 100) + incoming (11, 110) -> ACCEPTED (Case 3)
            _seed_entry("PAIR_C3", "PARTIALLY_FILLED", "", Decimal("10"), Decimal("100"))
            c3 = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_C3', ARRAY['PARTIALLY_FILLED'], 'PARTIALLY_FILLED', 'OPEN', '',
                    11, 110, 10, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c3["status"], "UPDATED")
            row_c3 = self._fetch_row("PAIR_C3")
            self.assertEqual(
                (row_c3["entry_executed_qty"], row_c3["entry_executed_quote_idr"]),
                (Decimal("11"), Decimal("110")),
            )
            self.assertEqual(Decimal(str(row_c3["entry_qty"])), Decimal("20"))

            # 5) Existing (10, 100) + incoming (9, 90), (9, 100), and (10, 90) -> STALE_EXEC_QTY / STALE_QUOTE_QTY (Case 4 + P2)
            _seed_entry("PAIR_C4", "PARTIALLY_FILLED", "", Decimal("10"), Decimal("100"))
            snap_c4 = self._fetch_row("PAIR_C4")
            for q_in, quote_in, exp_status in [
                (9, 90, "STALE_EXEC_QTY"),
                (9, 100, "STALE_EXEC_QTY"),
                (10, 90, "STALE_QUOTE_QTY"),
            ]:
                c4 = self._call_rpc(
                    conn,
                    """
                    SELECT public.transition_tokocrypto_phase_a_entry(
                        'PAIR_C4', ARRAY['PARTIALLY_FILLED'], 'PARTIALLY_FILLED', 'OPEN', '',
                        %s, %s, 9.5, 1795000000000, 0.01
                    )
                    """,
                    (q_in, quote_in),
                )
                self.assertEqual(c4["status"], exp_status)
                self.assertEqual(self._fetch_row("PAIR_C4"), snap_c4)

            # 5b) R1-1 Fill Price Immutability in transition_tokocrypto_phase_a_entry:
            #   - (10, 100, price=10) -> (11, 110, price=NULL) rejected (RECONCILIATION_REQUIRED)
            c_null_px = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_C4', ARRAY['PARTIALLY_FILLED'],
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    11, 110, NULL, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c_null_px["status"], "INVALID_STATE")
            self.assertEqual(c_null_px["reason"], "MISSING_FILL_PRICE_FOR_EXECUTION_UPDATE")
            self.assertEqual(self._fetch_row("PAIR_C4"), snap_c4)

            #   - (NULL, NULL, price=NULL) -> (NULL, NULL, price=10) rejected
            _seed_entry("PAIR_EMPTY_PX", "NEW", "", None, None)
            snap_empty_px = self._fetch_row("PAIR_EMPTY_PX")
            c_empty_px = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_EMPTY_PX', ARRAY['NEW'],
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    NULL, NULL, 10, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c_empty_px["status"], "INVALID_STATE")
            self.assertEqual(c_empty_px["reason"], "UNPAIRED_FILL_PRICE_WITHOUT_QTY")
            self.assertEqual(self._fetch_row("PAIR_EMPTY_PX"), snap_empty_px)

            # 6) Existing (NULL, NULL) + incoming (10, NULL) for RECONCILIATION_REQUIRED -> ACCEPTED
            _seed_entry("PAIR_INCOMPLETE_RECON", "NEW", "", None, None)
            c_inc = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_INCOMPLETE_RECON', ARRAY['NEW'],
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    10, NULL, 10, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c_inc["status"], "UPDATED")
            row_inc = self._fetch_row("PAIR_INCOMPLETE_RECON")
            self.assertEqual(row_inc["entry_status"], "RECONCILIATION_REQUIRED")
            self.assertEqual(row_inc["entry_executed_qty"], Decimal("10"))
            self.assertIsNone(row_inc["entry_executed_quote_idr"])

            # 6b) R1-1: Existing incomplete recon (10, NULL, price=10) + incoming (10, NULL, price=99) -> REJECTED (zero mutation!)
            c_inc_px_mut = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_INCOMPLETE_RECON', ARRAY['RECONCILIATION_REQUIRED'],
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    10, NULL, 99, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c_inc_px_mut["status"], "INVALID_STATE")
            self.assertEqual(c_inc_px_mut["reason"], "FILL_PRICE_CHANGED_WITHOUT_EXECUTION_ADVANCE")
            self.assertEqual(self._fetch_row("PAIR_INCOMPLETE_RECON"), row_inc)

            # 7) Existing (10, NULL, price=10) in RECONCILIATION_REQUIRED + incoming (11, 110, price=10.5) -> RECONCILIATION_EVIDENCE_UPDATED (Case 6)
            c6 = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_INCOMPLETE_RECON', ARRAY['RECONCILIATION_REQUIRED'],
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    11, 110, 10.5, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c6["status"], "RECONCILIATION_EVIDENCE_UPDATED")
            row_c6 = self._fetch_row("PAIR_INCOMPLETE_RECON")
            self.assertEqual(
                (row_c6["entry_executed_qty"], row_c6["entry_executed_quote_idr"], row_c6["entry_fill_price"]),
                (Decimal("11"), Decimal("110"), Decimal("10.5")),
            )

            # 8) Existing (10, 100) + incoming (10, 101) -> INVALID_STATE (Case 8)
            _seed_entry("PAIR_C8", "PARTIALLY_FILLED", "", Decimal("10"), Decimal("100"))
            c8 = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'PAIR_C8', ARRAY['PARTIALLY_FILLED'], 'PARTIALLY_FILLED', 'OPEN', '',
                    10, 101, 10.1, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(c8["status"], "INVALID_STATE")
            self.assertEqual(c8["reason"], "QTY_UNCHANGED_QUOTE_CHANGED")
            row_c8 = self._fetch_row("PAIR_C8")
            self.assertEqual(row_c8["entry_fill_price"], Decimal("10"))

            # --------------------------------------------------------------
            # B. finalize_tokocrypto_stale_entry_cancel one-sided & pairing matrix
            # --------------------------------------------------------------
            # 1) Existing (10, 100, price=10) + incoming (10, NULL, price=12.5) -> REJECTED
            _seed_cancel_pending("FIN_SAME_QTY_NULL_QUOTE", "tok-fin-1", Decimal("10"), Decimal("100"))
            fin_same_null = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'FIN_SAME_QTY_NULL_QUOTE', 'tok-fin-1',
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    10, NULL, 12.5, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(fin_same_null["status"], "INVALID_STATE")
            self.assertEqual(fin_same_null["reason"], "MISSING_PAIRED_QUOTE_FOR_EXISTING_PAIR")
            r_fin1 = self._fetch_row("FIN_SAME_QTY_NULL_QUOTE")
            self.assertEqual(r_fin1["entry_status"], "ENTRY_CANCEL_PENDING")
            self.assertEqual(r_fin1["entry_cancel_token"], "tok-fin-1")
            self.assertEqual(r_fin1["entry_executed_qty"], Decimal("10"))
            self.assertEqual(r_fin1["entry_executed_quote_idr"], Decimal("100"))
            self.assertEqual(r_fin1["entry_fill_price"], Decimal("10"))

            # 2) Existing (10, 100, price=10) + incoming (11, NULL, price=11.5) -> REJECTED
            _seed_cancel_pending("FIN_ADV_QTY_NULL_QUOTE", "tok-fin-2", Decimal("10"), Decimal("100"))
            fin_adv_null = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'FIN_ADV_QTY_NULL_QUOTE', 'tok-fin-2',
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    11, NULL, 11.5, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(fin_adv_null["status"], "INVALID_STATE")
            self.assertEqual(fin_adv_null["reason"], "MISSING_PAIRED_QUOTE_FOR_QTY_ADVANCE")
            r_fin2 = self._fetch_row("FIN_ADV_QTY_NULL_QUOTE")
            self.assertEqual(r_fin2["entry_status"], "ENTRY_CANCEL_PENDING")
            self.assertEqual(r_fin2["entry_cancel_token"], "tok-fin-2")
            self.assertEqual(r_fin2["entry_executed_qty"], Decimal("10"))
            self.assertEqual(r_fin2["entry_executed_quote_idr"], Decimal("100"))
            self.assertEqual(r_fin2["entry_fill_price"], Decimal("10"))

            # 3) Existing (10, 100, price=10) + incoming (11, 110, price=10) -> FINALIZED
            _seed_cancel_pending("FIN_ADV_PAIRED", "tok-fin-3", Decimal("10"), Decimal("100"))
            fin_adv_ok = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'FIN_ADV_PAIRED', 'tok-fin-3',
                    'PARTIALLY_FILLED', 'OPEN', '',
                    11, 110, 10, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(fin_adv_ok["status"], "FINALIZED")
            r_fin3 = self._fetch_row("FIN_ADV_PAIRED")
            self.assertEqual(r_fin3["entry_status"], "PARTIALLY_FILLED")
            self.assertIsNone(r_fin3["entry_cancel_token"])
            self.assertEqual(
                (r_fin3["entry_executed_qty"], r_fin3["entry_executed_quote_idr"]),
                (Decimal("11"), Decimal("110")),
            )

            # 4) Existing (NULL, NULL) + incoming legitimate incomplete reconciliation evidence (10, NULL) -> FINALIZED
            _seed_cancel_pending("FIN_INCOMPLETE_RECON", "tok-fin-4", None, None)
            fin_inc_ok = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'FIN_INCOMPLETE_RECON', 'tok-fin-4',
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    10, NULL, 10, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(fin_inc_ok["status"], "FINALIZED")
            r_fin4 = self._fetch_row("FIN_INCOMPLETE_RECON")
            self.assertEqual(r_fin4["entry_status"], "RECONCILIATION_REQUIRED")
            self.assertEqual(r_fin4["oco_state"], "RECONCILIATION_REQUIRED")
            self.assertIsNone(r_fin4["entry_cancel_token"])
            self.assertEqual(r_fin4["entry_executed_qty"], Decimal("10"))
            self.assertIsNone(r_fin4["entry_executed_quote_idr"])

            # 5) R1-1 & P2 in finalize_tokocrypto_stale_entry_cancel:
            #   - (10, NULL, price=10) -> (10, NULL, price=99) rejected (zero mutation)
            _seed_cancel_pending("FIN_INCOMPLETE_PX", "tok-fin-5", Decimal("10"), None)
            snap_fin5 = self._fetch_row("FIN_INCOMPLETE_PX")
            fin_inc_px = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'FIN_INCOMPLETE_PX', 'tok-fin-5',
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    10, NULL, 99, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(fin_inc_px["status"], "INVALID_STATE")
            self.assertEqual(fin_inc_px["reason"], "FILL_PRICE_CHANGED_WITHOUT_EXECUTION_ADVANCE")
            self.assertEqual(self._fetch_row("FIN_INCOMPLETE_PX"), snap_fin5)

            #   - (10, 100, price=10) -> (11, 110, price=NULL), (9, 100), (10, 90) rejected (zero mutation)
            _seed_cancel_pending("FIN_MONOTONIC", "tok-fin-6", Decimal("10"), Decimal("100"))
            snap_fin6 = self._fetch_row("FIN_MONOTONIC")
            fin_null_px = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'FIN_MONOTONIC', 'tok-fin-6',
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    11, 110, NULL, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(fin_null_px["status"], "INVALID_STATE")
            self.assertEqual(fin_null_px["reason"], "MISSING_FILL_PRICE_FOR_EXECUTION_UPDATE")
            self.assertEqual(self._fetch_row("FIN_MONOTONIC"), snap_fin6)

            for q_in, quote_in, exp_status in [(9, 100, "STALE_EXEC_QTY"), (10, 90, "STALE_QUOTE_QTY")]:
                fin_reg = self._call_rpc(
                    conn,
                    """
                    SELECT public.finalize_tokocrypto_stale_entry_cancel(
                        'FIN_MONOTONIC', 'tok-fin-6',
                        'PARTIALLY_FILLED', 'OPEN', '',
                        %s, %s, 10, 1795000000000, 0.01
                    )
                    """,
                    (q_in, quote_in),
                )
                self.assertEqual(fin_reg["status"], exp_status)
                self.assertEqual(self._fetch_row("FIN_MONOTONIC"), snap_fin6)

            #   - (NULL, NULL, price=NULL) -> (NULL, NULL, price=10) rejected (zero mutation)
            _seed_cancel_pending("FIN_EMPTY_PX", "tok-fin-7", None, None)
            snap_fin7 = self._fetch_row("FIN_EMPTY_PX")
            fin_empty_px = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'FIN_EMPTY_PX', 'tok-fin-7',
                    'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED',
                    NULL, NULL, 10, 1795000000000, 0.01
                )
                """,
            )
            self.assertEqual(fin_empty_px["status"], "INVALID_STATE")
            self.assertEqual(fin_empty_px["reason"], "UNPAIRED_FILL_PRICE_WITHOUT_QTY")
            self.assertEqual(self._fetch_row("FIN_EMPTY_PX"), snap_fin7)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Test 7: Cancel ownership lease concurrency & post-lock clock_timestamp()
    #         using real claim_tokocrypto_stale_entry_cancel(..., p_lease_ttl_sec = 1)
    # ------------------------------------------------------------------
    def test_07_cancel_ownership_lease_concurrency_and_post_lock_clock(self) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                ) VALUES
                    ('SOL_IDR', 'RACE_ORD_1', 'NEW', 'OPEN', '', 1.0, 1200000.0, 1200000.0, 1),
                    ('ADA_IDR', 'RACE_ORD_2', 'NEW', 'OPEN', '', 10.0, 5000.0, 50000.0, 1)
                """
            )

            # Duplicate entry_order_id rejected by unique index
            with self.assertRaises(Exception):
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot"
                        (symbol, entry_order_id, entry_status, exit_status, entry_qty, entry_price, entry_notional_idr)
                    VALUES ('SOL_IDR', 'RACE_ORD_1', 'NEW', 'OPEN', 1.0, 1200000.0, 1200000.0)
                    """
                )

            # Strict TTL rejection (< 1 or > 300)
            for bad_ttl in (0, -5, 301):
                r_ttl = self._call_rpc(
                    conn,
                    "SELECT public.claim_tokocrypto_stale_entry_cancel('RACE_ORD_1', 'worker-a', %s)",
                    (bad_ttl,),
                )
                self.assertEqual(r_ttl["status"], "ERROR")
                self.assertEqual(r_ttl["reason"], "INVALID_TTL")
        finally:
            conn.close()

        # Real 2-connection claim race on RACE_ORD_1 using p_lease_ttl_sec = 1 (zero SQL timestamp tampering!)
        barrier = threading.Barrier(2)
        results: list[dict] = []
        lock = threading.Lock()

        def _claim_worker(worker_name: str) -> None:
            c = pg8000.dbapi.connect(**self.dsn)
            try:
                c.autocommit = True
                barrier.wait(timeout=5)
                res = self._call_rpc(
                    c,
                    "SELECT public.claim_tokocrypto_stale_entry_cancel('RACE_ORD_1', %s, 1)",
                    (worker_name,),
                )
                with lock:
                    results.append(res)
            finally:
                c.close()

        t1 = threading.Thread(target=_claim_worker, args=("worker-A",))
        t2 = threading.Thread(target=_claim_worker, args=("worker-B",))
        t1.start()
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)

        statuses = sorted(r["status"] for r in results)
        self.assertEqual(statuses, ["ALREADY_CLAIMED", "CLAIMED"])
        claimed_res = next(r for r in results if r["status"] == "CLAIMED")
        rejected_res = next(r for r in results if r["status"] == "ALREADY_CLAIMED")
        token_1 = claimed_res["cancel_token"]
        self.assertTrue(token_1)
        self.assertEqual(claimed_res["lease_ttl_sec"], 1)
        self.assertNotIn("cancel_token", rejected_res)

        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()

            # Duplicate active entry_cancel_token across rows rejected by idx_toko_spot_entry_cancel_token_unique on INSERT
            with self.assertRaises(Exception):
                cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr,
                        entry_cancel_token, entry_cancel_owner, entry_cancel_claimed_at,
                        entry_cancel_ttl_sec, entry_cancel_expires_at, quantity_contract_version
                    ) VALUES (
                        'ADA_IDR', 'DUP_TOKEN_INSERT', 'ENTRY_CANCEL_PENDING', 'OPEN', '',
                        10.0, 5000.0, 50000.0,
                        %s, 'dup-owner', NOW(), 60, NOW() + INTERVAL '60 seconds', 1
                    )
                    """,
                    (token_1,),
                )

            # Verify LEASE_EXPIRING when remaining (< 1s) is below p_min_remaining_sec = 15,
            # and INVALID_MIN_REMAINING_SEC when p_min_remaining_sec < 1
            v_expiring = self._call_rpc(
                conn,
                "SELECT public.verify_tokocrypto_stale_entry_cancel('RACE_ORD_1', %s, 15)",
                (token_1,),
            )
            self.assertEqual(v_expiring["status"], "LEASE_EXPIRING")

            v_bad_min = self._call_rpc(
                conn,
                "SELECT public.verify_tokocrypto_stale_entry_cancel('RACE_ORD_1', %s, 0)",
                (token_1,),
            )
            self.assertEqual(v_bad_min["status"], "ERROR")
            self.assertEqual(v_bad_min["reason"], "INVALID_MIN_REMAINING_SEC")

            # Unexpired reclaim attempt before the 1-second TTL elapses returns LEASE_ACTIVE with no token
            rec_early = self._call_rpc(
                conn,
                "SELECT public.reclaim_tokocrypto_stale_entry_cancel('RACE_ORD_1', 'worker-B', 60)",
            )
            self.assertEqual(rec_early["status"], "LEASE_ACTIVE")
            self.assertNotIn("cancel_token", rec_early)
        finally:
            conn.close()

        # Real 2-connection lock-wait clock_timestamp() reclaim test across the 1-second TTL boundary:
        # Conn A acquires FOR UPDATE lock BEFORE the 1s lease expires;
        # Conn B starts its transaction BEFORE lease expiry (freezing NOW() < expires_at),
        # blocks waiting for Conn A's FOR UPDATE lock until AFTER the 1s lease expires,
        # and must succeed via post-lock clock_timestamp() >= entry_cancel_expires_at!
        conn_a = pg8000.dbapi.connect(**self.dsn)
        conn_b = pg8000.dbapi.connect(**self.dsn)
        reclaim_holder: dict = {}
        try:
            conn_a.autocommit = False
            conn_b.autocommit = False
            cur_a = conn_a.cursor()
            cur_a.execute(
                'SELECT id FROM public."Toko_Crypto_Spot" WHERE entry_order_id = %s FOR UPDATE',
                ("RACE_ORD_1",),
            )

            def _reclaim_in_conn_b() -> None:
                cur_b = conn_b.cursor()
                # Freeze transaction_timestamp() (NOW()) BEFORE the 1-second lease expires!
                cur_b.execute("SELECT NOW()")
                res_b = self._call_rpc(
                    conn_b,
                    "SELECT public.reclaim_tokocrypto_stale_entry_cancel('RACE_ORD_1', 'worker-B-reclaimer', 60)",
                )
                conn_b.commit()
                reclaim_holder["res"] = res_b

            tb = threading.Thread(target=_reclaim_in_conn_b)
            tb.start()
            # Hold Conn A lock until past the 1.0s TTL expiry
            time.sleep(1.15)
            conn_a.commit()
            tb.join(timeout=10)
        finally:
            conn_a.close()
            conn_b.close()

        rec_res = reclaim_holder["res"]
        self.assertEqual(rec_res["status"], "RECLAIMED")
        token_2 = rec_res["cancel_token"]
        self.assertNotEqual(token_1, token_2)
        self.assertEqual(rec_res["reclaim_count"], 1)

        # Verify new 60s lease is VALID with p_min_remaining_sec = 15, while stale token_1 is rejected
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            v_valid = self._call_rpc(
                conn,
                "SELECT public.verify_tokocrypto_stale_entry_cancel('RACE_ORD_1', %s, 15)",
                (token_2,),
            )
            self.assertEqual(v_valid["status"], "VALID")

            v_stale = self._call_rpc(
                conn,
                "SELECT public.verify_tokocrypto_stale_entry_cancel('RACE_ORD_1', %s, 15)",
                (token_1,),
            )
            self.assertEqual(v_stale["status"], "STALE_OWNER")

            f_stale = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'RACE_ORD_1', %s, 'CANCELED', 'CANCELED', '',
                    0, 0, NULL, NULL, NULL, FALSE, TRUE
                )
                """,
                (token_1,),
            )
            self.assertEqual(f_stale["status"], "STALE_OWNER")

            # Active token_2 finalizes cleanly
            f_ok = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'RACE_ORD_1', %s, 'CANCELED', 'CANCELED', '',
                    0, 0, NULL, NULL, NULL, FALSE, TRUE
                )
                """,
                (token_2,),
            )
            self.assertEqual(f_ok["status"], "FINALIZED")
            row_after = self._fetch_row("RACE_ORD_1")
            self.assertEqual(row_after["entry_status"], "CANCELED")
            self.assertEqual(row_after["exit_status"], "CANCELED")
            self.assertIsNone(row_after["entry_cancel_token"])
            self.assertEqual(row_after["entry_cancel_reclaim_count"], 1)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Test 8: Unrelated trade data & Stage 2 atomic OCO claim unaffected
    # ------------------------------------------------------------------
    def test_08_unrelated_trades_and_stage2_oco_rpc_compatibility(self) -> None:
        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                ) VALUES
                    ('XRP_IDR', 'UNREL_CLOSED_1', 'FILLED', 'TP_HIT', 'CLOSED', 1.5, 18000.0, 27000.0, NULL),
                    ('ASTER_IDR', 'FLOW_ORD_1', 'NEW', 'OPEN', '', 3.14, 8827.0, 27716.78, 1)
                """
            )

            # Transition FLOW_ORD_1: NEW -> FILLED + OCO_NOT_ATTEMPTED
            fill_res = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'FLOW_ORD_1', ARRAY['NEW'], 'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED',
                    3.14, 27716.78, 8827.0, 1795233860149, 0.01, TRUE, FALSE
                )
                """,
            )
            self.assertEqual(fill_res["status"], "UPDATED")

            # Stage 2 claim_tokocrypto_oco_submission succeeds on the Phase-A-promoted row
            s2_claim = self._call_rpc(
                conn,
                "SELECT public.claim_tokocrypto_oco_submission('FLOW_ORD_1', 'oco-tok-1', 'worker-1', 3)",
            )
            self.assertEqual(s2_claim["status"], "CLAIMED")

            # While Stage 2 OCO claim is active, Phase A transition is strictly blocked
            blocked_pa = self._call_rpc(
                conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'FLOW_ORD_1', ARRAY['NEW', 'FILLED'], 'RECONCILIATION_REQUIRED', 'OPEN', 'RECONCILIATION_REQUIRED'
                )
                """,
            )
            self.assertEqual(blocked_pa["status"], "STATE_MISMATCH")
            self.assertEqual(blocked_pa["reason"], "ACTIVE_OCO_CLAIM_OR_LEGS_PRESENT")

            # Stage 2 verify & finalize continue working normally
            s2_ver = self._call_rpc(
                conn,
                "SELECT public.verify_tokocrypto_oco_claim('FLOW_ORD_1', 'oco-tok-1')",
            )
            self.assertEqual(s2_ver["status"], "CONFIRMED")

            s2_fin = self._call_rpc(
                conn,
                """
                SELECT public.finalize_tokocrypto_oco_claim(
                    'FLOW_ORD_1', 'oco-tok-1', 'EXECUTING',
                    '26208765525', '928673086', '928673087', 1, NULL, TRUE
                )
                """,
            )
            self.assertEqual(s2_fin["status"], "FINALIZED")

            # Phase B exit resolution via service_role direct UPDATE (e.g. TP_HIT) continues working on FILLED contract-v1 row
            conn.autocommit = False
            try:
                cur.execute("SET LOCAL ROLE service_role")
                cur.execute(
                    """
                    UPDATE public."Toko_Crypto_Spot"
                       SET exit_status = 'TP_HIT',
                           oco_state = 'TP_HIT',
                           exit_reason = 'OCO_TRIGGERED',
                           exit_price = 9200.0,
                           exit_time = 1795234860149,
                           realized_pnl_idr = 1171.22,
                           realized_pnl_pct = 4.2257,
                           updated_at = NOW()
                     WHERE entry_order_id = 'FLOW_ORD_1'
                    """
                )
                conn.commit()
            finally:
                conn.autocommit = True

            flow_after = self._fetch_row("FLOW_ORD_1")
            self.assertEqual(flow_after["exit_status"], "TP_HIT")
            self.assertEqual(flow_after["entry_executed_qty"], Decimal("3.14"))
            self.assertEqual(flow_after["entry_executed_quote_idr"], Decimal("27716.78"))

            # Verify unrelated closed trade was completely untouched
            unrel = self._fetch_row("UNREL_CLOSED_1")
            self.assertEqual(unrel["exit_status"], "TP_HIT")
            self.assertEqual(Decimal(str(unrel["entry_qty"])), Decimal("1.5"))
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Test 9 (Stage 1.6 — Blocker 1): Dedicated Phase A Writer Role
    #         Adversarial Security, Column/RLS Isolation & Non-Superuser Re-run
    # ------------------------------------------------------------------
    def test_09_dedicated_writer_role_adversarial_security_and_non_superuser_rerun(self) -> None:
        def _pg_sqlstate(exc: Exception) -> str:
            if exc.args and isinstance(exc.args[0], dict):
                return str(exc.args[0].get("C", ""))
            return ""

        conn = pg8000.dbapi.connect(**self.dsn)
        try:
            conn.autocommit = True
            cur = conn.cursor()

            # 1. Verify dedicated writer role attributes, zero runtime membership, column-level UPDATE, RLS, and exact function ownership
            cur.execute(
                """
                SELECT rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolbypassrls
                  FROM pg_catalog.pg_roles
                 WHERE rolname = 'tokocrypto_phase_a_writer'
                """
            )
            self.assertEqual(tuple(cur.fetchone()), (False, False, False, False, False, False))

            # Inspect ALL rows in pg_auth_members where roleid is tokocrypto_phase_a_writer (not just 6 runtime names)
            cur.execute(
                """
                SELECT m.rolname, pg_catalog.pg_get_userbyid(am.grantor),
                       am.admin_option, am.inherit_option, am.set_option
                  FROM pg_catalog.pg_auth_members am
                  JOIN pg_catalog.pg_roles r ON r.oid = am.roleid
                  JOIN pg_catalog.pg_roles m ON m.oid = am.member
                 WHERE r.rolname = 'tokocrypto_phase_a_writer'
                 ORDER BY m.rolname
                """
            )
            self.assertEqual(list(cur.fetchall()), [])

            # Inspect complete function ACLs via pg_proc.proacl + aclexplode() on all 5 Phase A RPCs & trigger
            cur.execute(
                """
                SELECT p.proname,
                       pg_catalog.pg_get_userbyid(p.proowner) AS owner_name,
                       p.prosecdef,
                       p.proconfig,
                       (p.proacl IS NOT NULL) AS proacl_materialized,
                       CASE WHEN acl.grantee = 0::oid THEN 'PUBLIC'
                            ELSE pg_catalog.pg_get_userbyid(acl.grantee)
                       END AS grantee_name,
                       acl.privilege_type,
                       acl.is_grantable
                  FROM pg_catalog.pg_proc p
                  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                  CROSS JOIN LATERAL pg_catalog.aclexplode(
                      COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
                  ) AS acl
                 WHERE n.nspname = 'public'
                   AND p.proname IN (
                       'transition_tokocrypto_phase_a_entry',
                       'claim_tokocrypto_stale_entry_cancel',
                       'verify_tokocrypto_stale_entry_cancel',
                       'reclaim_tokocrypto_stale_entry_cancel',
                       'finalize_tokocrypto_stale_entry_cancel',
                       'enforce_tokocrypto_phase_a_ownership_immutability'
                   )
                 ORDER BY p.proname, grantee_name
                """
            )
            acl_rows = [tuple(r) for r in cur.fetchall()]
            by_fn: dict[str, list[tuple]] = {}
            for fn_name, owner_name, prosecdef, proconfig, proacl_mat, grantee_name, priv_type, grantable in acl_rows:
                self.assertTrue(proacl_mat, f"{fn_name} proacl must not be NULL")
                self.assertIn("search_path=pg_catalog, public", list(proconfig or []))
                by_fn.setdefault(fn_name, []).append((owner_name, prosecdef, grantee_name, priv_type, grantable))

            self.assertEqual(len(by_fn), 6)
            for rpc_name in (
                "transition_tokocrypto_phase_a_entry",
                "claim_tokocrypto_stale_entry_cancel",
                "verify_tokocrypto_stale_entry_cancel",
                "reclaim_tokocrypto_stale_entry_cancel",
                "finalize_tokocrypto_stale_entry_cancel",
            ):
                expected_owner = (
                    "postgres" if rpc_name == "verify_tokocrypto_stale_entry_cancel" else "tokocrypto_phase_a_writer"
                )
                self.assertEqual(
                    sorted(by_fn[rpc_name]),
                    sorted([
                        (expected_owner, True, expected_owner, "EXECUTE", False),
                        (expected_owner, True, "service_role", "EXECUTE", False),
                    ]),
                    f"Unexpected complete ACL set for {rpc_name}: {by_fn[rpc_name]}",
                )

            self.assertEqual(
                by_fn["enforce_tokocrypto_phase_a_ownership_immutability"],
                [("postgres", False, "postgres", "EXECUTE", False)],
            )

            # Schema privileges: USAGE=True, CREATE=False
            cur.execute(
                """
                SELECT pg_catalog.has_schema_privilege('tokocrypto_phase_a_writer', 'public', 'USAGE'),
                       pg_catalog.has_schema_privilege('tokocrypto_phase_a_writer', 'public', 'CREATE'),
                       pg_catalog.has_schema_privilege('service_role', 'public', 'CREATE'),
                       pg_catalog.has_schema_privilege('public', 'public', 'CREATE')
                """
            )
            self.assertEqual(tuple(cur.fetchone()), (True, False, False, False))

            # Table & column privileges: SELECT=True, INSERT=False, DELETE=False, table-wide UPDATE=False
            cur.execute(
                """
                SELECT pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'SELECT'),
                       pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'INSERT'),
                       pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'DELETE'),
                       pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'UPDATE')
                """
            )
            self.assertEqual(tuple(cur.fetchone()), (True, False, False, False))

            for allowed_col in (
                "entry_status", "exit_status", "oco_state", "entry_executed_qty",
                "entry_executed_quote_idr", "entry_fill_price", "entry_fill_time",
                "exit_reason", "raw_entry_order", "raw_exit_detail",
                "entry_cancel_token", "entry_cancel_owner", "entry_cancel_claimed_at",
                "entry_cancel_ttl_sec", "entry_cancel_expires_at", "entry_cancel_reclaim_count",
                "updated_at",
            ):
                cur.execute(
                    "SELECT pg_catalog.has_column_privilege('tokocrypto_phase_a_writer', 'public.\"Toko_Crypto_Spot\"', %s, 'UPDATE')",
                    (allowed_col,),
                )
                self.assertTrue(cur.fetchone()[0], f"Writer missing UPDATE on {allowed_col}")

            for denied_col in (
                "id", "symbol", "entry_order_id", "entry_qty", "entry_price",
                "entry_notional_idr", "slot_size_idr", "quantity_contract_version",
                "oco_claim_token", "oco_claimed_at", "oco_claim_owner",
                "oco_placement_attempts", "b_order_list_id", "tp_order_id", "sl_order_id",
            ):
                cur.execute(
                    "SELECT pg_catalog.has_column_privilege('tokocrypto_phase_a_writer', 'public.\"Toko_Crypto_Spot\"', %s, 'UPDATE')",
                    (denied_col,),
                )
                self.assertFalse(cur.fetchone()[0], f"Writer must NOT have UPDATE on {denied_col}")

            # Exact writer-owned function inventory across ALL schemas: ONLY the 4 approved mutating Phase A RPCs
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

            # Verify trigger, verify_tokocrypto_stale_entry_cancel, and Stage 2 OCO RPCs are NOT owned by writer role
            cur.execute(
                """
                SELECT p.proname, pg_catalog.pg_get_userbyid(p.proowner), p.prosecdef
                  FROM pg_catalog.pg_proc p
                  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'public'
                   AND p.proname IN (
                       'enforce_tokocrypto_phase_a_ownership_immutability',
                       'verify_tokocrypto_stale_entry_cancel',
                       'claim_tokocrypto_oco_submission',
                       'verify_tokocrypto_oco_claim',
                       'finalize_tokocrypto_oco_claim',
                       'backfill_tokocrypto_discovered_oco'
                   )
                """
            )
            for fn_name, owner, prosecdef in cur.fetchall():
                self.assertNotEqual(owner, "tokocrypto_phase_a_writer", f"{fn_name} must not be owned by writer role")
                if fn_name == "enforce_tokocrypto_phase_a_ownership_immutability":
                    self.assertFalse(prosecdef, "Trigger function must remain SECURITY INVOKER")
                else:
                    self.assertTrue(prosecdef, f"{fn_name} must remain SECURITY DEFINER")

            # Seed rows for adversarial tests
            cur.execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                ) VALUES
                    ('SOL_IDR', 'S16_V1_ATTACK', 'NEW', 'OPEN', '', 10.0, 100000.0, 1000000.0, 1),
                    ('SOL_IDR', 'S16_V1_AUTH', 'NEW', 'OPEN', '', 10.0, 100000.0, 1000000.0, 1),
                    ('SOL_IDR', 'S16_V1_CANCEL', 'NEW', 'OPEN', '', 10.0, 100000.0, 1000000.0, 1)
                """
            )
            snap_atk = self._fetch_row("S16_V1_ATTACK")

            # 2. Direct UPDATE (postgres & service_role), multiline literal spoof, multiline comment spoof,
            #    alternate-schema spoof visible in search_path, pg_temp spoof, and Stage 2 owner overreach MUST ALL FAIL
            multiline_literal = """
                DO $$
                BEGIN
                    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
                    UPDATE public."Toko_Crypto_Spot"
                       SET entry_status = 'FILLED',
                           oco_state = 'OCO_NOT_ATTEMPTED',
                           entry_executed_qty = 10.0,
                           entry_executed_quote_idr = 1000000.0,
                           entry_fill_price = 100000.0,
                           exit_reason = 'x
PL/pgSQL function transition_tokocrypto_phase_a_entry(text,text[],text,text,text,numeric,numeric,numeric,bigint,numeric,boolean,boolean,text,jsonb,jsonb) line 562 at SQL statement
y'
                     WHERE entry_order_id = 'S16_V1_ATTACK';
                END;
                $$;
            """
            multiline_comment = """
                DO $$
                BEGIN
                    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
                    UPDATE public."Toko_Crypto_Spot"
                    /* comment
PL/pgSQL function transition_tokocrypto_phase_a_entry(text,text[],text,text,text,numeric,numeric,numeric,bigint,numeric,boolean,boolean,text,jsonb,jsonb) line 562 at SQL statement
                    */
                       SET entry_status = 'FILLED',
                           oco_state = 'OCO_NOT_ATTEMPTED',
                           entry_executed_qty = 10.0,
                           entry_executed_quote_idr = 1000000.0,
                           entry_fill_price = 100000.0
                     WHERE entry_order_id = 'S16_V1_ATTACK';
                END;
                $$;
            """
            for role_name in (None, "service_role"):
                for spoof_sql in (multiline_literal, multiline_comment):
                    conn.autocommit = False
                    try:
                        if role_name:
                            cur.execute(f"SET LOCAL ROLE {role_name}")
                        with self.assertRaises(Exception) as ctx:
                            cur.execute(spoof_sql)
                        self.assertEqual(_pg_sqlstate(ctx.exception), "P0001")
                        self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(ctx.exception))
                    finally:
                        conn.rollback()
                        conn.autocommit = True

            # Alternate-schema spoof visible in search_path as postgres (defeated bottom-up PG_CONTEXT!)
            conn.autocommit = False
            try:
                cur.execute("CREATE SCHEMA spoof_s16")
                cur.execute(
                    """
                    CREATE FUNCTION spoof_s16.transition_tokocrypto_phase_a_entry(
                        TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB
                    ) RETURNS VOID LANGUAGE plpgsql SECURITY DEFINER AS $$
                    BEGIN
                        PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_status = 'FILLED', oco_state = 'OCO_NOT_ATTEMPTED',
                               entry_executed_qty = 10.0, entry_executed_quote_idr = 1000000.0, entry_fill_price = 100000.0
                         WHERE entry_order_id = 'S16_V1_ATTACK';
                    END;
                    $$;
                    SET LOCAL search_path = spoof_s16, public;
                    """
                )
                with self.assertRaises(Exception) as ctx_alt:
                    cur.execute(
                        "SELECT transition_tokocrypto_phase_a_entry('S16_V1_ATTACK', ARRAY['NEW'], 'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED', 10, 1000000, 100000, 1795000000000, 0.1, TRUE, FALSE, NULL, NULL, NULL)"
                    )
                self.assertEqual(_pg_sqlstate(ctx_alt.exception), "P0001")
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(ctx_alt.exception))
            finally:
                conn.rollback()
                conn.autocommit = True

            # Stage 2 owner (postgres) SECURITY DEFINER function attempting Phase A mutation even with manual GUC
            conn.autocommit = False
            try:
                cur.execute(
                    """
                    CREATE FUNCTION public._s16_sim_stage2_overreach()
                    RETURNS VOID LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
                    BEGIN
                        PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_status = 'FILLED', oco_state = 'OCO_NOT_ATTEMPTED',
                               entry_executed_qty = 10.0, entry_executed_quote_idr = 1000000.0, entry_fill_price = 100000.0
                         WHERE entry_order_id = 'S16_V1_ATTACK';
                    END;
                    $$;
                    GRANT EXECUTE ON FUNCTION public._s16_sim_stage2_overreach() TO service_role;
                    SET LOCAL ROLE service_role;
                    """
                )
                with self.assertRaises(Exception) as ctx_s2:
                    cur.execute("SELECT public._s16_sim_stage2_overreach()")
                self.assertEqual(_pg_sqlstate(ctx_s2.exception), "P0001")
                self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(ctx_s2.exception))
            finally:
                conn.rollback()
                conn.autocommit = True

            self.assertEqual(self._fetch_row("S16_V1_ATTACK"), snap_atk)

            # 3. Provision a REAL non-superuser authenticator role to test runtime role boundary (session_user != postgres)
            cur.execute(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 's16_pgrst_auth') THEN
                        CREATE ROLE s16_pgrst_auth LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    END IF;
                END
                $$;
                GRANT anon, authenticated, service_role TO s16_pgrst_auth;
                GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
                """
            )
        finally:
            conn.close()

        # Connect as non-superuser s16_pgrst_auth to verify runtime role boundary AND authorized RPC execution
        rt_conn = pg8000.dbapi.connect(
            host="127.0.0.1", port=self.port, user="s16_pgrst_auth", database=self.db_name
        )
        try:
            rt_cur = rt_conn.cursor()

            # 3a. All 4 authorized Phase A RPCs succeed as service_role over real non-superuser connection
            rt_conn.autocommit = False
            rt_cur.execute("SET LOCAL ROLE service_role")
            r_tr = self._call_rpc(
                rt_conn,
                """
                SELECT public.transition_tokocrypto_phase_a_entry(
                    'S16_V1_AUTH', ARRAY['NEW'], 'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED',
                    10.0, 1000000.0, 100000.0, 1795000000000, 0.1, TRUE
                )
                """,
            )
            rt_conn.commit()
            self.assertEqual(r_tr["status"], "UPDATED")

            rt_conn.autocommit = False
            rt_cur.execute("SET LOCAL ROLE service_role")
            r_cl = self._call_rpc(
                rt_conn,
                "SELECT public.claim_tokocrypto_stale_entry_cancel('S16_V1_CANCEL', 's16-w1', 1)",
            )
            rt_conn.commit()
            self.assertEqual(r_cl["status"], "CLAIMED")
            time.sleep(1.1)

            rt_conn.autocommit = False
            rt_cur.execute("SET LOCAL ROLE service_role")
            r_rc = self._call_rpc(
                rt_conn,
                "SELECT public.reclaim_tokocrypto_stale_entry_cancel('S16_V1_CANCEL', 's16-w2', 30)",
            )
            rt_conn.commit()
            self.assertEqual(r_rc["status"], "RECLAIMED")

            rt_conn.autocommit = False
            rt_cur.execute("SET LOCAL ROLE service_role")
            r_fn = self._call_rpc(
                rt_conn,
                """
                SELECT public.finalize_tokocrypto_stale_entry_cancel(
                    'S16_V1_CANCEL', %s, 'CANCELED', 'CANCELED', '',
                    0, 0, NULL, NULL, NULL, FALSE, TRUE, 'STALE_ENTRY_CANCELED'
                )
                """,
                (r_rc["cancel_token"],),
            )
            rt_conn.commit()
            self.assertEqual(r_fn["status"], "FINALIZED")

            # 3b. Runtime roles CANNOT SET ROLE, GRANT membership, ALTER ROLE, ALTER FUNCTION, replace trigger, or disable trigger
            boundary_stmts = [
                "SET LOCAL ROLE tokocrypto_phase_a_writer",
                "GRANT tokocrypto_phase_a_writer TO {role}",
                "ALTER ROLE tokocrypto_phase_a_writer LOGIN",
                "ALTER FUNCTION public.claim_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) SECURITY INVOKER",
                "CREATE OR REPLACE FUNCTION public.enforce_tokocrypto_phase_a_ownership_immutability() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$",
                'ALTER TABLE public."Toko_Crypto_Spot" DISABLE TRIGGER trg_toko_spot_phase_a_immutability',
            ]
            for role_name in ("service_role", "anon", "authenticated"):
                for stmt in boundary_stmts:
                    rt_conn.autocommit = False
                    try:
                        rt_cur.execute(f"SET LOCAL ROLE {role_name}")
                        with self.assertRaises(Exception) as b_ctx:
                            rt_cur.execute(stmt.format(role=role_name))
                        self.assertEqual(
                            _pg_sqlstate(b_ctx.exception),
                            "42501",
                            f"Expected 42501 for {role_name}: {stmt} (got {b_ctx.exception})",
                        )
                    finally:
                        rt_conn.rollback()
                        rt_conn.autocommit = True
        finally:
            rt_conn.close()

        # 4. Isolated disposable PG cluster test: Non-superuser CREATEROLE migration + idempotent re-run + fail-closed bad writer role
        from tests._pg_test_harness import (
            LIGHTWEIGHT_PG_SERVER_FLAGS,
            prepare_pgdata_dir,
            record_postmaster_shm_metadata,
            run_pg_cmd,
            stop_and_cleanup_postgres,
        )

        iso_tmp = Path(tempfile.mkdtemp(prefix="toko_s16_nonsuper_"))
        iso_data = iso_tmp / "pgdata"
        iso_ino = prepare_pgdata_dir(iso_data, tmpdir=iso_tmp, pg_bin_dir=PG_BIN_DIR)
        iso_port = _find_free_port()
        try:
            run_pg_cmd(
                [str(PG_BIN_DIR / "initdb"), "-D", str(iso_data), "-U", "postgres", "-A", "trust", "--encoding=UTF8", "--no-locale"],
                timeout=45.0,
            )
            run_pg_cmd(
                [str(PG_BIN_DIR / "pg_ctl"), "-D", str(iso_data), "-l", str(iso_tmp / "pg.log"), "-o", f"-k {iso_tmp} -h 127.0.0.1 -p {iso_port} {LIGHTWEIGHT_PG_SERVER_FLAGS}", "-w", "start"],
                timeout=30.0,
            )
            record_postmaster_shm_metadata(iso_tmp, iso_data)
            adm = pg8000.dbapi.connect(host="127.0.0.1", port=iso_port, user="postgres", database="postgres")
            try:
                adm.autocommit = True
                ac = adm.cursor()
                ac.execute(_bootstrap_roles_sql())
                ac.execute("CREATE ROLE sb_admin LOGIN NOSUPERUSER CREATEROLE NOCREATEDB BYPASSRLS")
                ac.execute("CREATE DATABASE sb_test OWNER sb_admin")
            finally:
                adm.close()

            adm_db = pg8000.dbapi.connect(host="127.0.0.1", port=iso_port, user="postgres", database="sb_test")
            try:
                adm_db.autocommit = True
                adm_db.cursor().execute("ALTER SCHEMA public OWNER TO sb_admin")
            finally:
                adm_db.close()

            def _run_iso_psql(sql_path: Path, user: str = "sb_admin", check: bool = True):
                return subprocess.run(
                    [str(PG_BIN_DIR / "psql"), "-h", "127.0.0.1", "-p", str(iso_port), "-U", user, "-d", "sb_test", "-v", "ON_ERROR_STOP=1", "-f", str(sql_path)],
                    check=check, capture_output=True, text=True,
                )

            def _snapshot_iso_security() -> dict:
                sc = pg8000.dbapi.connect(host="127.0.0.1", port=iso_port, user="postgres", database="sb_test")
                try:
                    scur = sc.cursor()
                    scur.execute(
                        """
                        SELECT m.rolname, pg_catalog.pg_get_userbyid(am.grantor),
                               am.admin_option, am.inherit_option, am.set_option
                          FROM pg_catalog.pg_auth_members am
                          JOIN pg_catalog.pg_roles r ON r.oid = am.roleid
                          JOIN pg_catalog.pg_roles m ON m.oid = am.member
                         WHERE r.rolname = 'tokocrypto_phase_a_writer'
                         ORDER BY 1, 2, 3, 4, 5
                        """
                    )
                    direct_members = [tuple(r) for r in scur.fetchall()]

                    scur.execute(
                        """
                        SELECT m.rolname, pg_catalog.pg_get_userbyid(am.grantor),
                               am.admin_option, am.inherit_option, am.set_option
                          FROM pg_catalog.pg_auth_members am
                          JOIN pg_catalog.pg_roles r ON r.oid = am.roleid
                          JOIN pg_catalog.pg_roles m ON m.oid = am.member
                         WHERE r.rolname = 'sb_admin'
                         ORDER BY 1, 2, 3, 4, 5
                        """
                    )
                    sb_admin_members = [tuple(r) for r in scur.fetchall()]

                    scur.execute(
                        """
                        SELECT rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolbypassrls
                          FROM pg_catalog.pg_roles
                         WHERE rolname = 'tokocrypto_phase_a_writer'
                        """
                    )
                    writer_flags = tuple(scur.fetchone())

                    scur.execute(
                        """
                        SELECT p.proname,
                               pg_catalog.pg_get_userbyid(p.proowner),
                               p.prosecdef,
                               CASE WHEN acl.grantee = 0::oid THEN 'PUBLIC'
                                    ELSE pg_catalog.pg_get_userbyid(acl.grantee)
                               END,
                               acl.privilege_type,
                               acl.is_grantable
                          FROM pg_catalog.pg_proc p
                          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                          CROSS JOIN LATERAL pg_catalog.aclexplode(
                              COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
                          ) AS acl
                         WHERE n.nspname = 'public'
                           AND p.proname IN (
                               'transition_tokocrypto_phase_a_entry',
                               'claim_tokocrypto_stale_entry_cancel',
                               'verify_tokocrypto_stale_entry_cancel',
                               'reclaim_tokocrypto_stale_entry_cancel',
                               'finalize_tokocrypto_stale_entry_cancel',
                               'enforce_tokocrypto_phase_a_ownership_immutability'
                           )
                         ORDER BY 1, 4
                        """
                    )
                    fn_acls = [tuple(r) for r in scur.fetchall()]
                    return {
                        "writer_flags": writer_flags,
                        "direct_members": direct_members,
                        "sb_admin_members": sb_admin_members,
                        "fn_acls": fn_acls,
                    }
                finally:
                    sc.close()

            # Run complete 5-file migration chain + repeat SQL_PHASE_A as non-superuser CREATEROLE sb_admin!
            _run_iso_psql(SQL_BASE)
            _run_iso_psql(SQL_RECONCILE_TABLE)
            _run_iso_psql(SQL_OCO_ATTEMPTS)
            _run_iso_psql(SQL_STAGE2_OCO)
            _run_iso_psql(SQL_PHASE_A)  # Clean install as non-superuser CREATEROLE sb_admin
            snap_clean_sb = _snapshot_iso_security()
            # At rest, temporary SET/INHERIT membership is revoked; ONLY bootstrap ADMIN OPTION row remains!
            self.assertEqual(
                snap_clean_sb["direct_members"],
                [("sb_admin", "postgres", True, False, False)],
            )
            self.assertEqual(snap_clean_sb["sb_admin_members"], [])

            _run_iso_psql(SQL_PHASE_A)  # Idempotent re-run as non-superuser CREATEROLE!
            snap_rerun_sb = _snapshot_iso_security()
            self.assertEqual(snap_rerun_sb, snap_clean_sb)

            # Prove even sb_admin at rest CANNOT SET ROLE tokocrypto_phase_a_writer or directly mutate protected rows
            sb_conn = pg8000.dbapi.connect(host="127.0.0.1", port=iso_port, user="sb_admin", database="sb_test")
            try:
                sb_cur = sb_conn.cursor()
                sb_conn.autocommit = True
                sb_cur.execute(
                    """
                    INSERT INTO public."Toko_Crypto_Spot" (
                        symbol, entry_order_id, entry_status, exit_status, oco_state,
                        entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                    ) VALUES ('SOL_IDR', 'SB_ADMIN_REST_CHECK', 'NEW', 'OPEN', '', 10.0, 100000.0, 1000000.0, 1)
                    """
                )
                sb_conn.autocommit = False
                try:
                    with self.assertRaises(Exception) as sb_set_ctx:
                        sb_cur.execute("SET LOCAL ROLE tokocrypto_phase_a_writer")
                    self.assertEqual(_pg_sqlstate(sb_set_ctx.exception), "42501")
                finally:
                    sb_conn.rollback()

                try:
                    with self.assertRaises(Exception) as sb_upd_ctx:
                        sb_cur.execute(
                            """
                            UPDATE public."Toko_Crypto_Spot"
                               SET entry_status = 'FILLED', oco_state = 'OCO_NOT_ATTEMPTED',
                                   entry_executed_qty = 10.0, entry_executed_quote_idr = 1000000.0, entry_fill_price = 100000.0
                             WHERE entry_order_id = 'SB_ADMIN_REST_CHECK'
                            """
                        )
                    self.assertEqual(_pg_sqlstate(sb_upd_ctx.exception), "P0001")
                    self.assertIn("OWNERSHIP_CONTRACT_VIOLATION", str(sb_upd_ctx.exception))
                finally:
                    sb_conn.rollback()
                    sb_conn.autocommit = True
            finally:
                sb_conn.close()

            # 4a. Fail-closed if sb_admin holds pre-existing SET TRUE at rest before rerun (no silent removal!)
            sb_grant_conn = pg8000.dbapi.connect(host="127.0.0.1", port=iso_port, user="sb_admin", database="sb_test")
            try:
                sb_grant_conn.autocommit = True
                sb_grant_conn.cursor().execute("GRANT tokocrypto_phase_a_writer TO sb_admin WITH SET TRUE, INHERIT FALSE")
                snap_before_set = _snapshot_iso_security()
                res_bad_set = _run_iso_psql(SQL_PHASE_A, check=False)
                self.assertNotEqual(res_bad_set.returncode, 0)
                self.assertIn("PHASE_A_WRITER_MEMBERSHIP_VIOLATION", res_bad_set.stderr)
                self.assertEqual(_snapshot_iso_security(), snap_before_set)
                sb_grant_conn.cursor().execute("REVOKE tokocrypto_phase_a_writer FROM sb_admin")
            finally:
                sb_grant_conn.close()

            # 4b. Fail-closed if an arbitrary non-superuser role holds transitive membership in sb_admin
            adm_tr = pg8000.dbapi.connect(host="127.0.0.1", port=iso_port, user="postgres", database="sb_test")
            try:
                adm_tr.autocommit = True
                adm_tr.cursor().execute("CREATE ROLE arbitrary_transitive_ops LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE")
                adm_tr.cursor().execute("GRANT sb_admin TO arbitrary_transitive_ops WITH INHERIT FALSE, SET TRUE")
                snap_before_tr = _snapshot_iso_security()
                res_bad_tr = _run_iso_psql(SQL_PHASE_A, check=False)
                self.assertNotEqual(res_bad_tr.returncode, 0)
                self.assertIn("PHASE_A_WRITER_MEMBERSHIP_VIOLATION", res_bad_tr.stderr)
                self.assertEqual(_snapshot_iso_security(), snap_before_tr)
                adm_tr.cursor().execute("REVOKE sb_admin FROM arbitrary_transitive_ops")
            finally:
                adm_tr.close()

            # 4c. Verify fail-closed if tokocrypto_phase_a_writer unexpectedly has LOGIN attribute
            adm2 = pg8000.dbapi.connect(host="127.0.0.1", port=iso_port, user="postgres", database="sb_test")
            try:
                adm2.autocommit = True
                adm2.cursor().execute("ALTER ROLE tokocrypto_phase_a_writer LOGIN")
            finally:
                adm2.close()
            snap_before_login = _snapshot_iso_security()
            res_bad_role = _run_iso_psql(SQL_PHASE_A, check=False)
            self.assertNotEqual(res_bad_role.returncode, 0)
            self.assertIn("PHASE_A_WRITER_ROLE_INVALID", res_bad_role.stderr)
            self.assertEqual(_snapshot_iso_security(), snap_before_login)
        finally:
            stop_and_cleanup_postgres(
                pg_bin_dir=PG_BIN_DIR,
                pgdata=iso_data,
                tmpdir=iso_tmp,
                pgdata_inode=iso_ino,
            )

    # ------------------------------------------------------------------
    # Test 10 (Stage 1.6 — Blocker 2): Replica Identity & Extension
    #         Dependency Fail-Closed Checks with Before/After Snapshots
    #         on BOTH Migration Paths Independently
    # ------------------------------------------------------------------
    def test_10_blocker2_replica_identity_and_extension_dependency_snapshots(self) -> None:
        def _snapshot_index_state(db_name: str, table_regclass: str) -> dict:
            c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_name)
            try:
                cur = c.cursor()
                cur.execute(
                    """
                    SELECT c.oid, c.relname, pg_catalog.pg_get_indexdef(c.oid), i.indisreplident
                      FROM pg_catalog.pg_index i
                      JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
                     WHERE i.indrelid = %s::regclass
                     ORDER BY c.relname
                    """,
                    (table_regclass,),
                )
                indexes = [tuple(r) for r in cur.fetchall()]

                cur.execute(
                    """
                    SELECT con.oid, con.conname, con.contype, con.conindid
                      FROM pg_catalog.pg_constraint con
                     WHERE con.conrelid = %s::regclass
                     ORDER BY con.conname
                    """,
                    (table_regclass,),
                )
                constraints = [tuple(r) for r in cur.fetchall()]

                cur.execute(
                    """
                    SELECT dep.classid::regclass::text, dep.objid, dep.objsubid,
                           dep.refclassid::regclass::text, dep.refobjid, dep.refobjsubid, dep.deptype
                      FROM pg_catalog.pg_depend dep
                     WHERE (dep.refobjid = to_regclass('public.idx_toko_entry_order') AND dep.refclassid = 'pg_catalog.pg_class'::regclass)
                        OR (dep.objid = to_regclass('public.idx_toko_entry_order') AND dep.classid = 'pg_catalog.pg_class'::regclass)
                     ORDER BY 1, 2, 3, 4, 5, 6, 7
                    """
                )
                deps = [tuple(r) for r in cur.fetchall()]

                cur.execute(
                    "SELECT to_regclass('public.trades_tokocrypto'), to_regclass('public.\"Toko_Crypto_Spot\"')"
                )
                tables = tuple(cur.fetchone())
                return {
                    "tables": tables,
                    "indexes": indexes,
                    "constraints": constraints,
                    "deps": deps,
                }
            finally:
                c.close()

        # Path 1a: reconcile_tokocrypto_table_name.sql with REPLICA IDENTITY USING INDEX idx_toko_entry_order
        db_r_repl = "toko_b2_reconcile_replident"
        self._create_db(db_r_repl)
        self._run_psql_file(SQL_BASE, database=db_r_repl)
        c1 = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_r_repl)
        try:
            c1.autocommit = True
            c1.cursor().execute("ALTER TABLE public.trades_tokocrypto ALTER COLUMN entry_order_id SET NOT NULL")
            c1.cursor().execute("ALTER TABLE public.trades_tokocrypto REPLICA IDENTITY USING INDEX idx_toko_entry_order")
        finally:
            c1.close()

        snap_before = _snapshot_index_state(db_r_repl, "public.trades_tokocrypto")
        self.assertTrue(any(idx[1] == "idx_toko_entry_order" and idx[3] is True for idx in snap_before["indexes"]))
        res_r_repl = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_r_repl, check=False)
        self.assertNotEqual(res_r_repl.returncode, 0)
        self.assertIn("INDEX_RECONCILIATION_FAILED", res_r_repl.stderr)
        self.assertIn("REPLICA IDENTITY", res_r_repl.stderr)
        snap_after = _snapshot_index_state(db_r_repl, "public.trades_tokocrypto")
        self.assertEqual(snap_after, snap_before)

        # Path 1b: reconcile_tokocrypto_table_name.sql with extension-owned dependency (deptype='e')
        #
        # Stage 1.6.1 Finding 3 — Native PostgreSQL 17.11 Extension Dependency Analysis:
        #   1. Why a native PostgreSQL 17.11 fixture cannot attach `deptype='e'` directly to
        #      `public.idx_toko_entry_order` without writing into host system `$SHAREDIR/extension`:
        #        - PostgreSQL's `ALTER EXTENSION <ext> ADD INDEX ...` grammar is parsed, but
        #          `ExecAlterExtensionContentsStmt` (`src/backend/commands/extension.c:3441`)
        #          explicitly rejects `OBJECT_INDEX` with `SQLSTATE 42P17`
        #          (`cannot add an object of this type to an extension`).
        #        - `ALTER EXTENSION <ext> ADD TABLE ...` records `deptype='e'` only on the table
        #          OID (`pg_class` relkind='r'), leaving the table's indexes with `deptype='a'`
        #          pointing to the table rather than `deptype='e'` pointing to `pg_extension`.
        #        - PostgreSQL 17.11 does not have PostgreSQL 18's `extension_control_path` GUC
        #          (`SQLSTATE 42704`), so `CREATE EXTENSION` can only load `.control`/`.sql`
        #          scripts from the compiled-in system `$SHAREDIR/extension` directory.
        #   2. What this synthetic `pg_catalog.pg_depend` (`deptype='e'`) fixture PROVES:
        #        - Both `scripts/reconcile_tokocrypto_table_name.sql` and
        #          `scripts/add_tokocrypto_phase_a_ownership.sql` query `pg_catalog.pg_depend`
        #          for `(classid='pg_class', objid=idx_toko_entry_order, deptype='e')` (the exact
        #          catalog tuple shape recorded by `recordDependencyOnCurrentExtension` during
        #          `CREATE EXTENSION`) BEFORE executing `ALTER INDEX` or `DROP INDEX`, fail closed
        #          immediately, and preserve identical before/after catalog snapshots.
        #   3. What this synthetic fixture DOES NOT prove:
        #        - PostgreSQL's internal `CREATE EXTENSION` / `DROP EXTENSION` lifecycle hooks
        #          (`creating_extension` state, `pg_extension.extconfig` / `extcondition`, or
        #          `pg_dump` extension-member filtering) or PostgreSQL's own `DROP INDEX` kernel
        #          rejection (`2BP01`), because the migration preflight aborts prior to `DROP INDEX`.
        db_r_ext = "toko_b2_reconcile_extdep"
        self._create_db(db_r_ext)
        self._run_psql_file(SQL_BASE, database=db_r_ext)
        c2 = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_r_ext)
        try:
            c2.autocommit = False
            c2_cur = c2.cursor()
            # Empirically verify PG 17.11 rejects native `ALTER EXTENSION ... ADD INDEX` with 42P17
            with self.assertRaises(Exception) as native_ext_ctx:
                c2_cur.execute("ALTER EXTENSION plpgsql ADD INDEX public.idx_toko_entry_order")
            native_sqlstate = (
                str(native_ext_ctx.exception.args[0].get("C", ""))
                if native_ext_ctx.exception.args and isinstance(native_ext_ctx.exception.args[0], dict)
                else ""
            )
            self.assertEqual(native_sqlstate, "42P17")
            c2.rollback()

            # Empirically verify PG 17.11 lacks PG 18's `extension_control_path` GUC (42704)
            with self.assertRaises(Exception) as ext_path_ctx:
                c2_cur.execute("SHOW extension_control_path")
            guc_sqlstate = (
                str(ext_path_ctx.exception.args[0].get("C", ""))
                if ext_path_ctx.exception.args and isinstance(ext_path_ctx.exception.args[0], dict)
                else ""
            )
            self.assertEqual(guc_sqlstate, "42704")
            c2.rollback()

            c2.autocommit = True
            # Record exact PostgreSQL extension-ownership pg_depend entry (deptype='e', matching CREATE EXTENSION)
            c2_cur.execute(
                """
                INSERT INTO pg_catalog.pg_depend (
                    classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype
                )
                SELECT 'pg_catalog.pg_class'::regclass,
                       'public.idx_toko_entry_order'::regclass,
                       0,
                       'pg_catalog.pg_extension'::regclass,
                       e.oid,
                       0,
                       'e'
                  FROM pg_catalog.pg_extension e
                 WHERE e.extname = 'plpgsql'
                """
            )
        finally:
            c2.close()

        snap_before = _snapshot_index_state(db_r_ext, "public.trades_tokocrypto")
        self.assertTrue(any(d[6] == "e" for d in snap_before["deps"]))
        res_r_ext = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_r_ext, check=False)
        self.assertNotEqual(res_r_ext.returncode, 0)
        self.assertIn("INDEX_RECONCILIATION_FAILED", res_r_ext.stderr)
        snap_after = _snapshot_index_state(db_r_ext, "public.trades_tokocrypto")
        self.assertEqual(snap_after, snap_before)

        # Path 2a: add_tokocrypto_phase_a_ownership.sql independently with REPLICA IDENTITY on duplicate idx_toko_entry_order
        db_p_repl = "toko_b2_phase_a_replident"
        self._create_db(db_p_repl)
        self._run_psql_file(SQL_BASE, database=db_p_repl)
        c3 = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_p_repl)
        try:
            c3.autocommit = True
            c3.cursor().execute('ALTER TABLE public.trades_tokocrypto RENAME TO "Toko_Crypto_Spot"')
            c3.cursor().execute('ALTER TABLE public."Toko_Crypto_Spot" ALTER COLUMN entry_order_id SET NOT NULL')
            c3.cursor().execute('ALTER TABLE public."Toko_Crypto_Spot" REPLICA IDENTITY USING INDEX idx_toko_entry_order')
        finally:
            c3.close()
        self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_p_repl)
        self._run_psql_file(SQL_STAGE2_OCO, database=db_p_repl)  # Creates idx_toko_spot_entry_order_unique alongside idx_toko_entry_order

        snap_before = _snapshot_index_state(db_p_repl, 'public."Toko_Crypto_Spot"')
        self.assertTrue(any(idx[1] == "idx_toko_entry_order" and idx[3] is True for idx in snap_before["indexes"]))
        res_p_repl = self._run_psql_file(SQL_PHASE_A, database=db_p_repl, check=False)
        self.assertNotEqual(res_p_repl.returncode, 0)
        self.assertIn("PREFLIGHT_FAILED", res_p_repl.stderr)
        self.assertIn("REPLICA IDENTITY", res_p_repl.stderr)
        snap_after = _snapshot_index_state(db_p_repl, 'public."Toko_Crypto_Spot"')
        self.assertEqual(snap_after, snap_before)

        # Path 2b: add_tokocrypto_phase_a_ownership.sql independently with extension-owned dependency (deptype='e')
        db_p_ext = "toko_b2_phase_a_extdep"
        self._create_db(db_p_ext)
        self._run_psql_file(SQL_BASE, database=db_p_ext)
        c4 = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_p_ext)
        try:
            c4.autocommit = True
            c4.cursor().execute('ALTER TABLE public.trades_tokocrypto RENAME TO "Toko_Crypto_Spot"')
            c4.cursor().execute(
                """
                INSERT INTO pg_catalog.pg_depend (
                    classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype
                )
                SELECT 'pg_catalog.pg_class'::regclass,
                       'public.idx_toko_entry_order'::regclass,
                       0,
                       'pg_catalog.pg_extension'::regclass,
                       e.oid,
                       0,
                       'e'
                  FROM pg_catalog.pg_extension e
                 WHERE e.extname = 'plpgsql'
                """
            )
        finally:
            c4.close()
        self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_p_ext)
        self._run_psql_file(SQL_STAGE2_OCO, database=db_p_ext)

        snap_before = _snapshot_index_state(db_p_ext, 'public."Toko_Crypto_Spot"')
        self.assertTrue(any(d[6] == "e" for d in snap_before["deps"]))
        res_p_ext = self._run_psql_file(SQL_PHASE_A, database=db_p_ext, check=False)
        self.assertNotEqual(res_p_ext.returncode, 0)
        self.assertIn("PREFLIGHT_FAILED", res_p_ext.stderr)
        snap_after = _snapshot_index_state(db_p_ext, 'public."Toko_Crypto_Spot"')
        self.assertEqual(snap_after, snap_before)

    # ------------------------------------------------------------------
    # Test 11 (Stage 1.6 — Blocker 3): Catalog OID Sequence Dependency
    #         Verification & Before/After Failure Snapshots
    # ------------------------------------------------------------------
    def test_11_blocker3_sequence_oid_dependency_verification_and_snapshots(self) -> None:
        base_table_cols = """
            symbol                      TEXT NOT NULL,
            direction                   TEXT NOT NULL DEFAULT 'long',
            trading_phase               TEXT,
            supervised                  BOOLEAN NOT NULL DEFAULT TRUE,
            entry_order_id              TEXT,
            entry_b_order_id            TEXT,
            entry_status                TEXT,
            entry_price                 NUMERIC(30, 10),
            entry_fill_price            NUMERIC(30, 10),
            entry_fill_time             BIGINT,
            entry_qty                   NUMERIC(30, 10),
            entry_notional_idr          NUMERIC(30, 4),
            b_order_list_id             TEXT,
            tp_order_id                 TEXT,
            sl_order_id                 TEXT,
            oco_state                   TEXT,
            exit_status                 TEXT,
            exit_reason                 TEXT,
            raw_entry_order             JSONB,
            raw_exit_detail             JSONB,
            updated_at                  TIMESTAMPTZ DEFAULT NOW()
        """

        def _snapshot_seq_state(db_name: str, table_regclass: str) -> dict:
            c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_name)
            try:
                cur = c.cursor()
                cur.execute(
                    """
                    SELECT c.oid, c.relname,
                           (SELECT dep.refobjid
                              FROM pg_catalog.pg_depend dep
                             WHERE dep.classid = 'pg_catalog.pg_class'::regclass
                               AND dep.objid = c.oid
                               AND dep.refclassid = 'pg_catalog.pg_class'::regclass
                               AND dep.deptype = 'a'
                             LIMIT 1) AS owner_relid
                      FROM pg_catalog.pg_class c
                      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'public' AND c.relkind = 'S'
                     ORDER BY c.oid
                    """
                )
                seqs = [tuple(r) for r in cur.fetchall()]

                cur.execute(
                    """
                    SELECT a.attidentity, d.oid, pg_catalog.pg_get_expr(d.adbin, d.adrelid),
                           pg_catalog.pg_get_serial_sequence(%s, 'id')
                      FROM pg_catalog.pg_attribute a
                      LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
                     WHERE a.attrelid = %s::regclass AND a.attname = 'id' AND NOT a.attisdropped
                    """,
                    (table_regclass, table_regclass),
                )
                id_meta = tuple(cur.fetchone())

                cur.execute(
                    """
                    SELECT dep.classid::regclass::text, dep.objid, dep.refclassid::regclass::text, dep.refobjid, dep.deptype
                      FROM pg_catalog.pg_depend dep
                      JOIN pg_catalog.pg_class refc ON refc.oid = dep.refobjid
                     WHERE dep.refclassid = 'pg_catalog.pg_class'::regclass
                       AND refc.relkind = 'S'
                     ORDER BY 1, 2, 3, 4, 5
                    """
                )
                seq_deps = [tuple(r) for r in cur.fetchall()]
                return {"seqs": seqs, "id_meta": id_meta, "seq_deps": seq_deps}
            finally:
                c.close()

        # 1. Custom sequence default (standalone, no orphan) -> fail closed, identical snapshot
        db_custom = "toko_b3_custom_seq"
        self._create_db(db_custom)
        c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_custom)
        try:
            c.autocommit = True
            c.cursor().execute("CREATE SEQUENCE public.custom_id_seq")
            c.cursor().execute(
                f'CREATE TABLE public."Toko_Crypto_Spot" (id BIGINT PRIMARY KEY DEFAULT nextval(\'public.custom_id_seq\'), {base_table_cols})'
            )
        finally:
            c.close()
        snap_before = _snapshot_seq_state(db_custom, 'public."Toko_Crypto_Spot"')
        res_custom = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_custom, check=False)
        self.assertNotEqual(res_custom.returncode, 0)
        self.assertIn("MIGRATION_SEQUENCE_UNEXPECTED", res_custom.stderr)
        self.assertEqual(_snapshot_seq_state(db_custom, 'public."Toko_Crypto_Spot"'), snap_before)

        # 2. Unrelated orphan legacy sequence (trades_tokocrypto_id_seq) + custom sequence default -> fail closed without renaming/attaching
        db_orphan_leg = "toko_b3_orphan_legacy_seq"
        self._create_db(db_orphan_leg)
        c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_orphan_leg)
        try:
            c.autocommit = True
            c.cursor().execute("CREATE SEQUENCE public.custom_id_seq")
            c.cursor().execute("CREATE SEQUENCE public.trades_tokocrypto_id_seq")
            c.cursor().execute(
                f'CREATE TABLE public."Toko_Crypto_Spot" (id BIGINT PRIMARY KEY DEFAULT nextval(\'public.custom_id_seq\'), {base_table_cols})'
            )
        finally:
            c.close()
        snap_before = _snapshot_seq_state(db_orphan_leg, 'public."Toko_Crypto_Spot"')
        res_ol = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_orphan_leg, check=False)
        self.assertNotEqual(res_ol.returncode, 0)
        self.assertIn("MIGRATION_SEQUENCE_CONFLICT", res_ol.stderr)
        self.assertEqual(_snapshot_seq_state(db_orphan_leg, 'public."Toko_Crypto_Spot"'), snap_before)

        # 3. Candidate canonical sequence ("Toko_Crypto_Spot_id_seq") existing as unowned orphan while id default uses unrelated sequence -> fail closed
        db_orphan_can = "toko_b3_orphan_canon_seq"
        self._create_db(db_orphan_can)
        c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_orphan_can)
        try:
            c.autocommit = True
            c.cursor().execute("CREATE SEQUENCE public.custom_id_seq")
            c.cursor().execute('CREATE SEQUENCE public."Toko_Crypto_Spot_id_seq"')
            c.cursor().execute(
                f'CREATE TABLE public."Toko_Crypto_Spot" (id BIGINT PRIMARY KEY DEFAULT nextval(\'public.custom_id_seq\'), {base_table_cols})'
            )
        finally:
            c.close()
        snap_before = _snapshot_seq_state(db_orphan_can, 'public."Toko_Crypto_Spot"')
        res_oc = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_orphan_can, check=False)
        self.assertNotEqual(res_oc.returncode, 0)
        self.assertIn("MIGRATION_SEQUENCE_CONFLICT", res_oc.stderr)
        self.assertEqual(_snapshot_seq_state(db_orphan_can, 'public."Toko_Crypto_Spot"'), snap_before)

        # 4. Ambiguous sequence dependencies: pg_attrdef referencing TWO sequences simultaneously -> fail closed
        db_ambig_multi = "toko_b3_ambig_multi_seq"
        self._create_db(db_ambig_multi)
        c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_ambig_multi)
        try:
            c.autocommit = True
            c.cursor().execute('CREATE SEQUENCE public."Toko_Crypto_Spot_id_seq"')
            c.cursor().execute("CREATE SEQUENCE public.extra_ambig_seq")
            c.cursor().execute(
                f'CREATE TABLE public."Toko_Crypto_Spot" (id BIGINT PRIMARY KEY DEFAULT (nextval(\'public."Toko_Crypto_Spot_id_seq"\') + nextval(\'public.extra_ambig_seq\') * 0), {base_table_cols})'
            )
        finally:
            c.close()
        snap_before = _snapshot_seq_state(db_ambig_multi, 'public."Toko_Crypto_Spot"')
        res_am = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_ambig_multi, check=False)
        self.assertNotEqual(res_am.returncode, 0)
        self.assertIn("MIGRATION_SEQUENCE_AMBIGUOUS", res_am.stderr)
        self.assertEqual(_snapshot_seq_state(db_ambig_multi, 'public."Toko_Crypto_Spot"'), snap_before)

        # 5. Ambiguous sequence dependencies: OWNED BY sequence != pg_attrdef default sequence -> fail closed
        db_ambig_own = "toko_b3_ambig_owned_vs_default"
        self._create_db(db_ambig_own)
        c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_ambig_own)
        try:
            c.autocommit = True
            c.cursor().execute("CREATE SEQUENCE public.other_default_seq")
            c.cursor().execute('CREATE SEQUENCE public."Toko_Crypto_Spot_id_seq"')
            c.cursor().execute(
                f'CREATE TABLE public."Toko_Crypto_Spot" (id BIGINT PRIMARY KEY DEFAULT nextval(\'public.other_default_seq\'), {base_table_cols})'
            )
            c.cursor().execute('ALTER SEQUENCE public."Toko_Crypto_Spot_id_seq" OWNED BY public."Toko_Crypto_Spot".id')
        finally:
            c.close()
        snap_before = _snapshot_seq_state(db_ambig_own, 'public."Toko_Crypto_Spot"')
        res_ao = self._run_psql_file(SQL_RECONCILE_TABLE, database=db_ambig_own, check=False)
        self.assertNotEqual(res_ao.returncode, 0)
        self.assertIn("MIGRATION_SEQUENCE_AMBIGUOUS", res_ao.stderr)
        self.assertEqual(_snapshot_seq_state(db_ambig_own, 'public."Toko_Crypto_Spot"'), snap_before)

    # ------------------------------------------------------------------
    # Test 12 (Stage 1.6.1 — Findings 1 & 2): Complete Writer Membership
    #         Boundary & Exact Function EXECUTE ACL Verification with
    #         Before/After Snapshots Across Clean Install & Rerun
    # ------------------------------------------------------------------
    def test_12_stage161_writer_membership_and_execute_acl_adversarial_snapshots(self) -> None:
        def _pg_sqlstate(exc: Exception) -> str:
            if exc.args and isinstance(exc.args[0], dict):
                return str(exc.args[0].get("C", ""))
            return ""

        def _snapshot_security_state(port: int, db_name: str) -> dict:
            c = pg8000.dbapi.connect(host="127.0.0.1", port=port, user="postgres", database=db_name)
            try:
                cur = c.cursor()
                cur.execute(
                    """
                    SELECT m.rolname, pg_catalog.pg_get_userbyid(am.grantor),
                           am.admin_option, am.inherit_option, am.set_option
                      FROM pg_catalog.pg_auth_members am
                      JOIN pg_catalog.pg_roles r ON r.oid = am.roleid
                      JOIN pg_catalog.pg_roles m ON m.oid = am.member
                     WHERE r.rolname = 'tokocrypto_phase_a_writer'
                     ORDER BY 1, 2, 3, 4, 5
                    """
                )
                writer_members = [tuple(r) for r in cur.fetchall()]

                cur.execute(
                    """
                    SELECT rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolbypassrls
                      FROM pg_catalog.pg_roles
                     WHERE rolname = 'tokocrypto_phase_a_writer'
                    """
                )
                w_row = cur.fetchone()
                writer_role = tuple(w_row) if w_row is not None else None

                cur.execute(
                    """
                    SELECT p.proname,
                           pg_catalog.pg_get_function_identity_arguments(p.oid),
                           pg_catalog.pg_get_userbyid(p.proowner),
                           p.prosecdef,
                           p.proconfig,
                           (p.proacl IS NOT NULL),
                           CASE WHEN acl.grantee = 0::oid THEN 'PUBLIC'
                                ELSE pg_catalog.pg_get_userbyid(acl.grantee)
                           END,
                           acl.privilege_type,
                           acl.is_grantable
                      FROM pg_catalog.pg_proc p
                      JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                      CROSS JOIN LATERAL pg_catalog.aclexplode(
                          COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
                      ) AS acl
                     WHERE n.nspname = 'public'
                       AND p.proname IN (
                           'transition_tokocrypto_phase_a_entry',
                           'claim_tokocrypto_stale_entry_cancel',
                           'verify_tokocrypto_stale_entry_cancel',
                           'reclaim_tokocrypto_stale_entry_cancel',
                           'finalize_tokocrypto_stale_entry_cancel',
                           'enforce_tokocrypto_phase_a_ownership_immutability'
                       )
                     ORDER BY 1, 2, 7
                    """
                )
                fn_acls = [
                    (r[0], r[1], r[2], r[3], tuple(r[4]) if r[4] is not None else None, r[5], r[6], r[7], r[8])
                    for r in cur.fetchall()
                ]

                cur.execute(
                    """
                    SELECT column_name
                      FROM information_schema.columns
                     WHERE table_schema = 'public'
                       AND table_name = 'Toko_Crypto_Spot'
                     ORDER BY ordinal_position
                    """
                )
                cols = [r[0] for r in cur.fetchall()]

                cur.execute(
                    """
                    SELECT con.conname
                      FROM pg_catalog.pg_constraint con
                     WHERE con.conrelid = to_regclass('public."Toko_Crypto_Spot"')
                     ORDER BY con.conname
                    """
                )
                constraints = [r[0] for r in cur.fetchall()]

                return {
                    "writer_role": writer_role,
                    "writer_members": writer_members,
                    "fn_acls": fn_acls,
                    "cols": cols,
                    "constraints": constraints,
                }
            finally:
                c.close()

        def _fetch_protected_row(db_name: str, order_id: str) -> tuple:
            c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_name)
            try:
                cur = c.cursor()
                cur.execute(
                    """
                    SELECT entry_order_id, entry_status, exit_status, oco_state,
                           entry_qty, entry_executed_qty, entry_executed_quote_idr,
                           entry_fill_price, quantity_contract_version
                      FROM public."Toko_Crypto_Spot"
                     WHERE entry_order_id = %s
                    """,
                    (order_id,),
                )
                return tuple(cur.fetchone())
            finally:
                c.close()

        def _assert_arbitrary_role_cannot_escalate_or_mutate(db_name: str, role_name: str, order_id: str) -> None:
            row_before = _fetch_protected_row(db_name, order_id)
            arb_conn = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user=role_name, database=db_name)
            try:
                arb_cur = arb_conn.cursor()
                arb_conn.autocommit = False

                # Cannot SET ROLE tokocrypto_phase_a_writer
                try:
                    with self.assertRaises(Exception) as set_ctx:
                        arb_cur.execute("SET LOCAL ROLE tokocrypto_phase_a_writer")
                    self.assertEqual(_pg_sqlstate(set_ctx.exception), "42501")
                finally:
                    arb_conn.rollback()

                # Cannot directly UPDATE protected rows (table privilege denied)
                try:
                    with self.assertRaises(Exception) as upd_ctx:
                        arb_cur.execute(
                            """
                            UPDATE public."Toko_Crypto_Spot"
                               SET entry_status = 'FILLED', oco_state = 'OCO_NOT_ATTEMPTED',
                                   entry_executed_qty = 10.0, entry_executed_quote_idr = 1000000.0, entry_fill_price = 100000.0
                             WHERE entry_order_id = %s
                            """,
                            (order_id,),
                        )
                    self.assertEqual(_pg_sqlstate(upd_ctx.exception), "42501")
                finally:
                    arb_conn.rollback()

                # Cannot EXECUTE any of the 5 Phase A RPCs
                for rpc_call in (
                    f"SELECT public.transition_tokocrypto_phase_a_entry('{order_id}', ARRAY['NEW'], 'FILLED', 'OPEN', 'OCO_NOT_ATTEMPTED', 10.0, 1000000.0, 100000.0, 1795000000000, 0.1, TRUE)",
                    f"SELECT public.claim_tokocrypto_stale_entry_cancel('{order_id}', 'arb-w', 30)",
                    f"SELECT public.verify_tokocrypto_stale_entry_cancel('{order_id}', 'arb-tok', 30)",
                    f"SELECT public.reclaim_tokocrypto_stale_entry_cancel('{order_id}', 'arb-w', 30)",
                    f"SELECT public.finalize_tokocrypto_stale_entry_cancel('{order_id}', 'arb-tok', 'CANCELED', 'CANCELED', '', 0, 0, NULL, NULL, NULL, FALSE, TRUE, 'ARB')",
                ):
                    try:
                        with self.assertRaises(Exception) as rpc_ctx:
                            arb_cur.execute(rpc_call)
                        self.assertEqual(_pg_sqlstate(rpc_ctx.exception), "42501")
                    finally:
                        arb_conn.rollback()
            finally:
                arb_conn.close()

            # Even if table SELECT, UPDATE were granted to the arbitrary role, RLS + trigger block row mutation
            adm_c = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_name)
            try:
                adm_c.autocommit = True
                adm_c.cursor().execute(f'GRANT SELECT, UPDATE ON TABLE public."Toko_Crypto_Spot" TO {role_name}')
                arb_conn2 = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user=role_name, database=db_name)
                try:
                    arb_conn2.autocommit = True
                    arb_cur2 = arb_conn2.cursor()
                    arb_cur2.execute(
                        """
                        UPDATE public."Toko_Crypto_Spot"
                           SET entry_status = 'FILLED', oco_state = 'OCO_NOT_ATTEMPTED',
                               entry_executed_qty = 10.0, entry_executed_quote_idr = 1000000.0, entry_fill_price = 100000.0
                         WHERE entry_order_id = %s
                        """,
                        (order_id,),
                    )
                    self.assertEqual(arb_cur2.rowcount, 0)
                finally:
                    arb_conn2.close()
            finally:
                adm_c.cursor().execute(f'REVOKE ALL ON TABLE public."Toko_Crypto_Spot" FROM {role_name}')
                adm_c.close()

            self.assertEqual(_fetch_protected_row(db_name, order_id), row_before)

        # ------------------------------------------------------------------
        # Part A: Clean install + repeated execution + arbitrary login role
        #         NOT in the 6-role runtime list (`arbitrary_ops_observer_77`)
        # ------------------------------------------------------------------
        db_clean = "toko_s161_clean_and_rerun"
        self._create_db(db_clean)
        self._run_psql_file(SQL_BASE, database=db_clean)
        self._run_psql_file(SQL_RECONCILE_TABLE, database=db_clean)
        self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_clean)
        self._run_psql_file(SQL_STAGE2_OCO, database=db_clean)

        c_setup = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_clean)
        try:
            c_setup.autocommit = True
            c_setup.cursor().execute(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'arbitrary_ops_observer_77') THEN
                        CREATE ROLE arbitrary_ops_observer_77 LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    END IF;
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'arbitrary_unknown_exec_pre') THEN
                        CREATE ROLE arbitrary_unknown_exec_pre NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    END IF;
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'arbitrary_unknown_exec_defacl') THEN
                        CREATE ROLE arbitrary_unknown_exec_defacl NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    END IF;
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'arbitrary_unknown_exec_rerun') THEN
                        CREATE ROLE arbitrary_unknown_exec_rerun NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    END IF;
                END
                $$;
                GRANT USAGE ON SCHEMA public TO arbitrary_ops_observer_77;
                """
            )
        finally:
            c_setup.close()

        # Run #1: Clean installation of SQL_PHASE_A on db_clean
        self._run_psql_file(SQL_PHASE_A, database=db_clean)
        snap_after_clean = _snapshot_security_state(self.port, db_clean)
        self.assertEqual(snap_after_clean["writer_members"], [])

        c_seed = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_clean)
        try:
            c_seed.autocommit = True
            c_seed.cursor().execute(
                """
                INSERT INTO public."Toko_Crypto_Spot" (
                    symbol, entry_order_id, entry_status, exit_status, oco_state,
                    entry_qty, entry_price, entry_notional_idr, quantity_contract_version
                ) VALUES ('SOL_IDR', 'S161_PROTECTED_ROW', 'NEW', 'OPEN', '', 10.0, 100000.0, 1000000.0, 1)
                """
            )
        finally:
            c_seed.close()

        # Verify arbitrary role boundary after clean installation
        _assert_arbitrary_role_cannot_escalate_or_mutate(db_clean, "arbitrary_ops_observer_77", "S161_PROTECTED_ROW")

        # Run #2: Repeated migration execution of SQL_PHASE_A on db_clean
        self._run_psql_file(SQL_PHASE_A, database=db_clean)
        snap_after_rerun = _snapshot_security_state(self.port, db_clean)
        self.assertEqual(snap_after_rerun, snap_after_clean)

        # Verify arbitrary role boundary after repeated migration execution
        _assert_arbitrary_role_cannot_escalate_or_mutate(db_clean, "arbitrary_ops_observer_77", "S161_PROTECTED_ROW")

        # ------------------------------------------------------------------
        # Part B1: Finding 1 — Pre-existing arbitrary writer membership on a
        #          brand-new cluster BEFORE clean installation fails closed
        #          without silently removing existing membership
        # ------------------------------------------------------------------
        from tests._pg_test_harness import (
            LIGHTWEIGHT_PG_SERVER_FLAGS,
            prepare_pgdata_dir,
            record_postmaster_shm_metadata,
            run_pg_cmd,
            stop_and_cleanup_postgres,
        )

        iso_f1_tmp = Path(tempfile.mkdtemp(prefix="toko_s161_f1_clean_"))
        iso_f1_data = iso_f1_tmp / "pgdata"
        iso_f1_ino = prepare_pgdata_dir(iso_f1_data, tmpdir=iso_f1_tmp, pg_bin_dir=PG_BIN_DIR)
        iso_f1_port = _find_free_port()
        try:
            run_pg_cmd(
                [str(PG_BIN_DIR / "initdb"), "-D", str(iso_f1_data), "-U", "postgres", "-A", "trust", "--encoding=UTF8", "--no-locale"],
                timeout=45.0,
            )
            run_pg_cmd(
                [str(PG_BIN_DIR / "pg_ctl"), "-D", str(iso_f1_data), "-l", str(iso_f1_tmp / "pg.log"), "-o", f"-k {iso_f1_tmp} -h 127.0.0.1 -p {iso_f1_port} {LIGHTWEIGHT_PG_SERVER_FLAGS}", "-w", "start"],
                timeout=30.0,
            )
            record_postmaster_shm_metadata(iso_f1_tmp, iso_f1_data)
            adm_f1 = pg8000.dbapi.connect(host="127.0.0.1", port=iso_f1_port, user="postgres", database="postgres")
            try:
                adm_f1.autocommit = True
                f1_cur = adm_f1.cursor()
                f1_cur.execute(_bootstrap_roles_sql())
                f1_cur.execute("CREATE DATABASE clean_f1_db")
                # Pre-create valid writer role + arbitrary role NOT in the 6-role list, and pre-grant membership
                f1_cur.execute(
                    """
                    CREATE ROLE tokocrypto_phase_a_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS NOINHERIT;
                    CREATE ROLE arbitrary_ops_observer_77 LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    GRANT tokocrypto_phase_a_writer TO arbitrary_ops_observer_77 WITH INHERIT FALSE, SET FALSE;
                    """
                )
            finally:
                adm_f1.close()

            def _run_f1_psql(sql_path: Path, check: bool = True):
                return subprocess.run(
                    [str(PG_BIN_DIR / "psql"), "-h", "127.0.0.1", "-p", str(iso_f1_port), "-U", "postgres", "-d", "clean_f1_db", "-v", "ON_ERROR_STOP=1", "-f", str(sql_path)],
                    check=check, capture_output=True, text=True,
                )

            _run_f1_psql(SQL_BASE)
            _run_f1_psql(SQL_RECONCILE_TABLE)
            _run_f1_psql(SQL_OCO_ATTEMPTS)
            _run_f1_psql(SQL_STAGE2_OCO)

            snap_f1_clean_before = _snapshot_security_state(iso_f1_port, "clean_f1_db")
            self.assertEqual(
                snap_f1_clean_before["writer_members"],
                [("arbitrary_ops_observer_77", "postgres", False, False, False)],
            )
            res_f1_clean = _run_f1_psql(SQL_PHASE_A, check=False)
            self.assertNotEqual(res_f1_clean.returncode, 0)
            self.assertIn("PHASE_A_WRITER_MEMBERSHIP_VIOLATION", res_f1_clean.stderr)
            snap_f1_clean_after = _snapshot_security_state(iso_f1_port, "clean_f1_db")
            self.assertEqual(snap_f1_clean_after, snap_f1_clean_before)
        finally:
            stop_and_cleanup_postgres(
                pg_bin_dir=PG_BIN_DIR,
                pgdata=iso_f1_data,
                tmpdir=iso_f1_tmp,
                pgdata_inode=iso_f1_ino,
            )

        # ------------------------------------------------------------------
        # Part B2: Finding 1 — Arbitrary writer membership granted BEFORE
        #          repeated migration execution fails closed without silent removal
        # ------------------------------------------------------------------
        c_f1_rerun = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_clean)
        try:
            c_f1_rerun.autocommit = True
            c_f1_rerun.cursor().execute("GRANT tokocrypto_phase_a_writer TO arbitrary_ops_observer_77")
            snap_f1_rerun_before = _snapshot_security_state(self.port, db_clean)
            self.assertEqual(
                snap_f1_rerun_before["writer_members"],
                [("arbitrary_ops_observer_77", "postgres", False, True, True)],
            )
            res_f1_rerun = self._run_psql_file(SQL_PHASE_A, database=db_clean, check=False)
            self.assertNotEqual(res_f1_rerun.returncode, 0)
            self.assertIn("PHASE_A_WRITER_MEMBERSHIP_VIOLATION", res_f1_rerun.stderr)
            snap_f1_rerun_after = _snapshot_security_state(self.port, db_clean)
            self.assertEqual(snap_f1_rerun_after, snap_f1_rerun_before)
        finally:
            c_f1_rerun.cursor().execute("REVOKE tokocrypto_phase_a_writer FROM arbitrary_ops_observer_77")
            c_f1_rerun.close()

        # ------------------------------------------------------------------
        # Part C1: Finding 2 — Pre-migration Phase A function granted EXECUTE
        #          to unknown role BEFORE clean install fails closed
        # ------------------------------------------------------------------
        db_f2_pre = "toko_s161_f2_pre_grant"
        self._create_db(db_f2_pre)
        self._run_psql_file(SQL_BASE, database=db_f2_pre)
        self._run_psql_file(SQL_RECONCILE_TABLE, database=db_f2_pre)
        self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_f2_pre)
        self._run_psql_file(SQL_STAGE2_OCO, database=db_f2_pre)
        c_f2_pre = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_f2_pre)
        try:
            c_f2_pre.autocommit = True
            c_f2_pre.cursor().execute(
                """
                CREATE FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT)
                RETURNS JSONB LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
                BEGIN
                    RETURN '{}'::jsonb;
                END;
                $$;
                REVOKE ALL ON FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) FROM PUBLIC, anon, authenticated;
                GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) TO service_role;
                GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) TO arbitrary_unknown_exec_pre;
                """
            )
        finally:
            c_f2_pre.close()

        snap_f2_pre_before = _snapshot_security_state(self.port, db_f2_pre)
        res_f2_pre = self._run_psql_file(SQL_PHASE_A, database=db_f2_pre, check=False)
        self.assertNotEqual(res_f2_pre.returncode, 0)
        self.assertIn("PHASE_A_UNEXPECTED_EXECUTE_GRANT", res_f2_pre.stderr)
        snap_f2_pre_after = _snapshot_security_state(self.port, db_f2_pre)
        self.assertEqual(snap_f2_pre_after, snap_f2_pre_before)

        # ------------------------------------------------------------------
        # Part C2: Finding 2 — ALTER DEFAULT PRIVILEGES granting EXECUTE to an
        #          unknown role BEFORE clean install fails closed & rolls back
        # ------------------------------------------------------------------
        db_f2_defacl = "toko_s161_f2_defacl"
        self._create_db(db_f2_defacl)
        self._run_psql_file(SQL_BASE, database=db_f2_defacl)
        self._run_psql_file(SQL_RECONCILE_TABLE, database=db_f2_defacl)
        self._run_psql_file(SQL_OCO_ATTEMPTS, database=db_f2_defacl)
        self._run_psql_file(SQL_STAGE2_OCO, database=db_f2_defacl)
        c_f2_def = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_f2_defacl)
        try:
            c_f2_def.autocommit = True
            c_f2_def.cursor().execute(
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO arbitrary_unknown_exec_defacl"
            )
        finally:
            c_f2_def.close()

        snap_f2_def_before = _snapshot_security_state(self.port, db_f2_defacl)
        res_f2_def = self._run_psql_file(SQL_PHASE_A, database=db_f2_defacl, check=False)
        self.assertNotEqual(res_f2_def.returncode, 0)
        self.assertIn("PHASE_A_SECURITY_ASSERTION_FAILED", res_f2_def.stderr)
        self.assertIn("PHASE_A_UNEXPECTED_EXECUTE_GRANT", res_f2_def.stderr)
        snap_f2_def_after = _snapshot_security_state(self.port, db_f2_defacl)
        self.assertEqual(snap_f2_def_after, snap_f2_def_before)

        c_f2_def_clean = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_f2_defacl)
        try:
            c_f2_def_clean.autocommit = True
            c_f2_def_clean.cursor().execute(
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE EXECUTE ON FUNCTIONS FROM arbitrary_unknown_exec_defacl"
            )
        finally:
            c_f2_def_clean.close()

        # ------------------------------------------------------------------
        # Part C3: Finding 2 — Explicit GRANT EXECUTE to an unknown role on
        #          migrated Phase A RPCs BEFORE rerun fails closed
        # ------------------------------------------------------------------
        c_f2_rerun = pg8000.dbapi.connect(host="127.0.0.1", port=self.port, user="postgres", database=db_clean)
        try:
            c_f2_rerun.autocommit = True
            cur_f2r = c_f2_rerun.cursor()

            # Test writer-owned mutating RPC (`transition_tokocrypto_phase_a_entry`)
            cur_f2r.execute(
                """
                GRANT EXECUTE ON FUNCTION public.transition_tokocrypto_phase_a_entry(
                    TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB
                ) TO arbitrary_unknown_exec_rerun
                """
            )
            snap_f2_r1_before = _snapshot_security_state(self.port, db_clean)
            res_f2_r1 = self._run_psql_file(SQL_PHASE_A, database=db_clean, check=False)
            self.assertNotEqual(res_f2_r1.returncode, 0)
            self.assertIn("PHASE_A_UNEXPECTED_EXECUTE_GRANT", res_f2_r1.stderr)
            self.assertEqual(_snapshot_security_state(self.port, db_clean), snap_f2_r1_before)

            cur_f2r.execute(
                """
                REVOKE EXECUTE ON FUNCTION public.transition_tokocrypto_phase_a_entry(
                    TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB
                ) FROM arbitrary_unknown_exec_rerun
                """
            )

            # Test admin-owned read/verify RPC (`verify_tokocrypto_stale_entry_cancel`)
            cur_f2r.execute(
                "GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) TO arbitrary_unknown_exec_rerun"
            )
            snap_f2_r2_before = _snapshot_security_state(self.port, db_clean)
            res_f2_r2 = self._run_psql_file(SQL_PHASE_A, database=db_clean, check=False)
            self.assertNotEqual(res_f2_r2.returncode, 0)
            self.assertIn("PHASE_A_UNEXPECTED_EXECUTE_GRANT", res_f2_r2.stderr)
            self.assertEqual(_snapshot_security_state(self.port, db_clean), snap_f2_r2_before)

            cur_f2r.execute(
                "REVOKE EXECUTE ON FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) FROM arbitrary_unknown_exec_rerun"
            )
        finally:
            c_f2_rerun.close()

        # Final clean rerun succeeds once unauthorized grants are removed
        self._run_psql_file(SQL_PHASE_A, database=db_clean)
        self.assertEqual(_snapshot_security_state(self.port, db_clean), snap_after_clean)


if __name__ == "__main__":
    unittest.main()
