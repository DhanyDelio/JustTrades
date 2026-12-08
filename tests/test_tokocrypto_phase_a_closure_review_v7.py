"""
JustTrades — Phase A V7 Independent Closure Review Suite.

Independently reproduces and verifies closure fixes for `V7-01`..`V7-03` across:
  1. V7-01a: Cross-process `fcntl.flock` serialization of SysV IPC reclamation across
     concurrent OS processes + signal-cleanup bounded non-blocking fail-closed behavior.
  2. V7-01b: Kernel `shmid_ds.shm_cpid` liveness rejection (`KERNEL_SHM_CPID_STILL_ALIVE`),
     corrupt/future `created_at_epoch` rejection (`METADATA_INVALID_OR_FUTURE_TIMESTAMP`),
     and unconditional `-D <pgdata>` verification in `_verify_postmaster_pid_identity`
     (closing `pgdata=None` and 1-second `ps lstart` sibling-cluster collisions).
  3. V7-02: Complete 10-transition budget & capital matrix, sequence-fenced stale
     `is_full_snapshot=True` pruning protection (`_DB_RESERVATION_SYNC_SEQ`), atomic
     check-and-claim pre-POST balance lock in `execute_entry`, and >1,000-row keyset
     pagination in `_fetch_all_tokocrypto_paginated`.
  4. V7-03: Negative (`-25s` behind DB) and positive (`+45s` ahead of DB) local clock
     skew handling in `TokocryptoPositionMonitor`, plus DB-clock `25s..30s` grace window.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("TESTING", "1")
os.environ.setdefault("MPLCONFIGDIR", "/tmp/mplconfig_jt")

from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import ExchangeBalance, ExchangeSymbol, TokocryptoClient
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    TokocryptoSubmissionUnknownError,
    claim_budget_reservation,
    get_reserved_budget,
    release_budget_reservation,
    sync_budget_reservations_from_db,
)
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor
from services import supabase_client as sbc
import tests._pg_test_harness as harness
import tokocrypto_executor as te_mod


def _ipcs_out(rows: list[tuple[int, str, str, int, int, int, int, str, str, str]]) -> str:
    lines = [
        "IPC status from <running system> as of Sun Dec  6 19:00:00 WIB 2026",
        "T     ID     KEY        MODE       OWNER    GROUP  CREATOR   CGROUP NATTCH  SEGSZ  CPID  LPID   ATIME    DTIME    CTIME",
        "Shared Memory:",
    ]
    for shmid, key_hex, owner, nattch, segsz, cpid, lpid, atime, dtime, ctime in rows:
        lines.append(
            f"m {shmid:6d} {key_hex:10s} --rw------- {owner:8s} staff {owner:8s} staff "
            f"{nattch:6d} {segsz:6d} {cpid:5d} {lpid:5d} {atime:8s} {dtime:8s} {ctime:8s}"
        )
    return "\n".join(lines) + "\n"


class TestPhaseAClosureReviewV7(unittest.TestCase):
    def setUp(self) -> None:
        harness.clear_reclamation_audit_log()
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        oe_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
        oe_mod._DB_SYNCED_BUDGET_RESERVATIONS.clear()
        oe_mod._DB_SYNCED_RESERVATION_SEQ.clear()
        oe_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()

    def tearDown(self) -> None:
        harness._AUDIT_LOG_FILE_OVERRIDE = None
        harness._IPC_LOCK_FILE_OVERRIDE = None

    # ------------------------------------------------------------------
    # 1. V7-01a: Cross-process flock serializes concurrent OS processes + signal budget
    # ------------------------------------------------------------------
    def test_01_v7_01_cross_process_flock_serializes_concurrent_reclamation_processes(self) -> None:
        repo_root = str(Path(__file__).resolve().parents[1])
        with tempfile.TemporaryDirectory() as td_str:
            td = Path(td_str)
            lock_file = td / "ipc_reclaim.lock"
            out_a = td / "proc_a.json"
            out_b = td / "proc_b.json"

            worker_code = (
                "import json, pathlib, sys, time\n"
                f"sys.path.insert(0, {repo_root!r})\n"
                "import tests._pg_test_harness as h\n"
                "h._IPC_LOCK_FILE_OVERRIDE = pathlib.Path(sys.argv[1])\n"
                "out_path = pathlib.Path(sys.argv[2])\n"
                "with h._serialized_ipc_reclamation() as ok:\n"
                "    t_in = time.monotonic()\n"
                "    time.sleep(0.25)\n"
                "    t_out = time.monotonic()\n"
                "out_path.write_text(json.dumps({'ok': ok, 't_in': t_in, 't_out': t_out}))\n"
            )
            p_a = subprocess.Popen([sys.executable, "-c", worker_code, str(lock_file), str(out_a)])
            p_b = subprocess.Popen([sys.executable, "-c", worker_code, str(lock_file), str(out_b)])
            try:
                self.assertEqual(p_a.wait(timeout=10.0), 0)
                self.assertEqual(p_b.wait(timeout=10.0), 0)
            finally:
                for proc in (p_a, p_b):
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=2.0)

            res_a = json.loads(out_a.read_text(encoding="utf-8"))
            res_b = json.loads(out_b.read_text(encoding="utf-8"))
            self.assertTrue(res_a["ok"])
            self.assertTrue(res_b["ok"])
            first, second = sorted((res_a, res_b), key=lambda r: r["t_in"])
            self.assertGreaterEqual(
                second["t_in"],
                first["t_out"] - 0.005,
                f"Cross-process IPC reclamation overlapped: first={first}, second={second}",
            )

            # Signal-cleanup mode MUST NOT block indefinitely when another OS process holds flock!
            harness._IPC_LOCK_FILE_OVERRIDE = lock_file
            holder_fd = os.open(str(lock_file), os.O_RDWR | os.O_CREAT, 0o600)
            try:
                fcntl.flock(holder_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                prev_sig = harness._IN_SIGNAL_CLEANUP
                harness._IN_SIGNAL_CLEANUP = True
                t0 = time.monotonic()
                try:
                    with harness._serialized_ipc_reclamation() as sig_ok:
                        elapsed = time.monotonic() - t0
                        self.assertFalse(sig_ok, "Signal cleanup must fail closed when flock is contended")
                        self.assertLess(elapsed, 2.5)
                finally:
                    harness._IN_SIGNAL_CLEANUP = prev_sig
            finally:
                fcntl.flock(holder_fd, fcntl.LOCK_UN)
                os.close(holder_fd)

    # ------------------------------------------------------------------
    # 2. V7-01b: Live kernel CPID, corrupt/future metadata timestamp, & unconditional pgdata PID check
    # ------------------------------------------------------------------
    def test_02_v7_01_live_kernel_cpid_future_meta_timestamp_and_unconditional_pgdata_pid_guard(
        self,
    ) -> None:
        user = harness.getpass.getuser()
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)
            harness._AUDIT_LOG_FILE_OVERRIDE = root / "v7_01b_audit.jsonl"
            harness._IPC_LOCK_FILE_OVERRIDE = root / "v7_01b.lock"

            # Case 1: Metadata says creator_pid is dead, BUT kernel `ipcs -ma` reports `cpid == os.getpid()` (alive)!
            live_cpid_dir = root / "toko_adv_v2_pg_live_cpid"
            live_cpid_dir.mkdir(mode=0o700)
            pg1 = live_cpid_dir / "data"
            ino1 = harness.prepare_pgdata_dir(pg1, tmpdir=live_cpid_dir)
            m1 = json.loads((live_cpid_dir / harness._META_FILENAME).read_text(encoding="utf-8"))
            m1["creator_pid"] = 999_999_971
            m1["creator_lstart"] = None
            harness._write_harness_metadata_atomic(live_cpid_dir, m1)

            # Case 2: Metadata has a spoofed/future `created_at_epoch` (+3600s) -> rejected!
            future_dir = root / "toko_pg_stage2_future_ts"
            future_dir.mkdir(mode=0o700)
            pg2 = future_dir / "data"
            ino2 = harness.prepare_pgdata_dir(pg2, tmpdir=future_dir)
            m2 = json.loads((future_dir / harness._META_FILENAME).read_text(encoding="utf-8"))
            m2["creator_pid"] = 999_999_972
            m2["creator_lstart"] = None
            m2["created_at_epoch"] = time.time() + 3600.0
            harness._write_harness_metadata_atomic(future_dir, m2)

            ipcs_txt = _ipcs_out(
                [
                    (71001, hex(ino1), user, 0, 56, os.getpid(), 0, "no-entry", "no-entry", "19:00:01"),
                    (71002, hex(ino2), user, 0, 56, 44444, 0, "no-entry", "no-entry", "19:00:02"),
                ]
            )
            ipcrm_calls: list[list[str]] = []

            def _mock_run(cmd, **_kw):
                if cmd[0] == "ipcs":
                    return subprocess.CompletedProcess(cmd, 0, stdout=ipcs_txt, stderr="")
                if cmd[0] == "ipcrm":
                    ipcrm_calls.append(list(cmd))
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

            def _alive(pid: int) -> bool:
                return pid == os.getpid()

            with patch("tests._pg_test_harness.subprocess.run", side_effect=_mock_run), patch(
                "tests._pg_test_harness._is_pid_alive", side_effect=_alive
            ):
                res = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=root)

            self.assertEqual(ipcrm_calls, [])
            self.assertEqual(res["reclaimed_shm"], 0)
            self.assertTrue(live_cpid_dir.exists())
            self.assertTrue(future_dir.exists())
            reasons = {e["reason"] for e in harness.get_reclamation_audit_log()}
            self.assertIn("KERNEL_SHM_CPID_STILL_ALIVE", reasons)
            self.assertIn("METADATA_INVALID_OR_FUTURE_TIMESTAMP", reasons)

            # Case 3: `_verify_postmaster_pid_identity` MUST reject:
            #   (a) `pgdata=None` even when `ps` shows a same-UID `postgres` process;
            #   (b) a sibling `postgres` started in the exact same 1-second `lstart` on a DIFFERENT `-D` dir!
            same_lstart = "Sun Dec  6 19:01:00 2026"
            ps_sibling = subprocess.CompletedProcess(
                ["ps"],
                0,
                stdout=f"{os.getuid()} {same_lstart} /opt/homebrew/opt/postgresql@17/bin/postgres -D /tmp/other_pgdata\n",
                stderr="",
            )
            ps_own = subprocess.CompletedProcess(
                ["ps"],
                0,
                stdout=f"{os.getuid()} {same_lstart} /opt/homebrew/opt/postgresql@17/bin/postgres -D /tmp/our_pgdata\n",
                stderr="",
            )
            with patch("tests._pg_test_harness.subprocess.run", return_value=ps_sibling):
                self.assertFalse(
                    harness._verify_postmaster_pid_identity(54321, None, None),
                    "pgdata=None must never authorize killing a postgres process!",
                )
                self.assertFalse(
                    harness._verify_postmaster_pid_identity(
                        54321, Path("/tmp/our_pgdata"), expected_lstart=same_lstart
                    ),
                    "Same-second lstart on a different -D pgdata must fail closed!",
                )
            with patch("tests._pg_test_harness.subprocess.run", return_value=ps_own):
                self.assertTrue(
                    harness._verify_postmaster_pid_identity(
                        54321, Path("/tmp/our_pgdata"), expected_lstart=same_lstart
                    )
                )

    # ------------------------------------------------------------------
    # 3. V7-02: 10-transition budget matrix + stale snapshot fence + pre-POST TOCTOU + >1000 pagination
    # ------------------------------------------------------------------
    def test_03_v7_02_all_10_budget_transitions_stale_snapshot_fence_pre_post_toctou_and_pagination(
        self,
    ) -> None:
        # Part A: Stale `is_full_snapshot=True` race — slow Thread 1 starts full sync BEFORE
        # Step 4b hydrates `ADA_IDR = 300,000`; when Thread 1 finishes, `_DB_RESERVATION_SYNC_SEQ`
        # MUST preserve `ADA_IDR`!
        claim_budget_reservation("OLD_STALE_IDR", 150_000.0, from_db_sync=True)
        entered_fetch = threading.Event()
        resume_fetch = threading.Event()

        def _slow_fetch():
            entered_fetch.set()
            resume_fetch.wait(timeout=5.0)
            return []  # Snapshot taken before ADA_IDR existed

        t_slow = threading.Thread(
            target=lambda: sync_budget_reservations_from_db(None, is_full_snapshot=True)
        )
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", side_effect=_slow_fetch):
            t_slow.start()
            self.assertTrue(entered_fetch.wait(timeout=3.0))
            # While Thread 1 is mid-fetch, Step 4b hydrates newer `ADA_IDR` pending row!
            sync_budget_reservations_from_db(
                [
                    {
                        "symbol": "ADA_IDR",
                        "entry_order_id": "SUBMITTING_ada_new",
                        "entry_status": "ENTRY_SUBMISSION_PENDING",
                        "exit_status": "OPEN",
                        "entry_notional_idr": 300_000.0,
                    }
                ],
                is_full_snapshot=False,
            )
            resume_fetch.set()
            t_slow.join(timeout=5.0)

        self.assertNotIn("OLD_STALE_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)
        self.assertEqual(oe_mod._ACTIVE_BUDGET_RESERVATIONS.get("ADA_IDR"), 300_000.0)
        self.assertEqual(get_reserved_budget(), 300_000.0)
        # Subsequent fresh full snapshot (started AFTER ADA_IDR) with `[]` cleanly prunes ADA_IDR
        sync_budget_reservations_from_db([], is_full_snapshot=True)
        self.assertEqual(get_reserved_budget(), 0.0)

        # Part B: Keyset pagination in `_fetch_all_tokocrypto_paginated` (>1,000 rows)
        page1 = [{"id": i, "symbol": "HIST_IDR", "exit_status": "TP_HIT", "entry_status": "FILLED"} for i in range(1, 1001)]
        page2 = [
            {
                "id": 1001,
                "symbol": "NEW_OPEN_IDR",
                "exit_status": "OPEN",
                "entry_status": "ENTRY_SUBMISSION_PENDING",
                "entry_notional_idr": 250_000.0,
            }
        ]
        mock_client = MagicMock()
        mock_client.table.return_value.select.return_value.order.return_value.execute.return_value = SimpleNamespace(
            data=page1
        )
        mock_client.table.return_value.select.return_value.gt.return_value.order.return_value.execute.return_value = (
            SimpleNamespace(data=page2)
        )
        with patch.object(sbc, "get_client", return_value=mock_client):
            all_rows = sbc.fetch_all_tokocrypto_strict()
        self.assertEqual(len(all_rows), 1001)
        mock_client.table.return_value.select.return_value.gt.assert_called_once_with("id", 1000)
        sync_budget_reservations_from_db(all_rows, is_full_snapshot=True)
        self.assertEqual(get_reserved_budget(), 250_000.0)
        sync_budget_reservations_from_db([], is_full_snapshot=True)

        # Part C: Complete 10-transition capital & reservation invariant checks (starting equity = 1,000,000 IDR)
        sym_meta = ExchangeSymbol(
            symbol="BTC_IDR",
            base_asset="BTC",
            quote_asset="IDR",
            status="TRADING",
            tick_size=1.0,
            step_size=0.001,
            min_qty=0.001,
            min_notional=50_000.0,
            spot_enabled=True,
            oco_enabled=True,
        )

        def _wire_client_math(cli: MagicMock, sym_obj: ExchangeSymbol) -> MagicMock:
            cli.authenticated = False
            cli.get_symbol.return_value = sym_obj
            cli.round_step.side_effect = TokocryptoClient.round_step
            cli.round_tick.side_effect = TokocryptoClient.round_tick
            cli.get_trade_fee.return_value = None
            return cli

        # Transition 1 (pre-POST local reservation) & Transition 10 (explicit pre-POST abort via supervised=True -> False)
        cli_t10 = _wire_client_math(MagicMock(), sym_meta)
        cli_t10.get_balance.return_value = ExchangeBalance(asset="IDR", free=1_000_000.0, locked=0.0)
        ex_sup = TokocryptoOrderExecutor(cli_t10, supervised=True, dry_run=False)
        observed_during_confirm: list[float] = []

        def _abort_confirm(_prompt: str) -> bool:
            observed_during_confirm.append(get_reserved_budget())
            return False

        cand_btc = {"symbol": "BTC_IDR", "entry_price": 100_000.0, "tp1": 108_000.0, "sl": 96_000.0, "rr": 2.0, "risk_pct": 1.0}
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[]), patch.object(
            ex_sup, "has_active_position", return_value=False
        ), patch("core.clients.tokocrypto_order_executor._confirm", side_effect=_abort_confirm):
            out_abort = ex_sup.execute_entry(dict(cand_btc), slot_size_idr=200_000.0)
        self.assertIsNone(out_abort)
        self.assertGreater(observed_during_confirm[0], 200_000.0, "Transition 1: fee-inclusive reservation active pre-POST")
        self.assertEqual(get_reserved_budget(), 0.0, "Transition 10: explicit pre-POST abort releases local reservation")
        cli_t10._signed_post.assert_not_called()

        # Transition 2: POST accepted/ambiguous (network timeout) -> reservation retained (`keep_reservation=True`)
        cli_t2 = _wire_client_math(MagicMock(), sym_meta)
        cli_t2.get_balance.return_value = ExchangeBalance(asset="IDR", free=1_000_000.0, locked=0.0)
        cli_t2._signed_post.side_effect = TimeoutError("read timed out")
        ex_t2 = TokocryptoOrderExecutor(cli_t2, supervised=False, dry_run=False)
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[]), patch.object(
            ex_t2, "has_active_position", return_value=False
        ), patch("core.clients.tokocrypto_order_executor.upsert_tokocrypto"), patch(
            "core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id"
        ):
            with self.assertRaises(TokocryptoSubmissionUnknownError):
                ex_t2.execute_entry(dict(cand_btc), slot_size_idr=200_000.0)
        self.assertGreater(get_reserved_budget(), 200_000.0)
        # Cannot be pruned while in `_UNKNOWN_ENTRY_SUBMISSIONS`
        sync_budget_reservations_from_db([], is_full_snapshot=True)
        self.assertGreater(get_reserved_budget(), 200_000.0)
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        release_budget_reservation("BTC_IDR")

        # Transitions 3..8: Zero fill, Partial fill, Full fill, Cancellation pending (`ENTRY_CANCEL_PENDING`),
        # Reconciliation required (0%, 40%, 100%), and Restart + DB resynchronization!
        matrix_rows = [
            # (label, row, free, locked, exp_reserved, exp_equity, exp_allocatable)
            (
                "T3_ZERO_FILL_OPEN",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_Z0",
                    "entry_status": "NEW",
                    "exit_status": "OPEN",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0",
                    "entry_executed_quote_idr": "0",
                },
                800_000.0,
                200_000.0,
                0.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "T4_PARTIAL_FILL",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_PF",
                    "entry_status": "PARTIALLY_FILLED",
                    "exit_status": "OPEN",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0.8",
                    "entry_executed_quote_idr": "80000",
                },
                800_000.0,
                120_000.0,
                0.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "T5_FULL_FILL",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_FF",
                    "entry_status": "FILLED",
                    "exit_status": "OPEN",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "2.0",
                    "entry_executed_quote_idr": "200000",
                },
                800_000.0,
                0.0,
                0.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "T6_CANCEL_PENDING_ZERO_FILL",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_CP0",
                    "entry_status": "ENTRY_CANCEL_PENDING",
                    "exit_status": "OPEN",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0",
                    "entry_executed_quote_idr": "0",
                },
                1_000_000.0,  # Even if exchange already unlocked free IDR mid-cancel before DB finalizes!
                0.0,
                200_000.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "T6B_CANCEL_PENDING_PARTIAL_FILL",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_CP_PF",
                    "entry_status": "ENTRY_CANCEL_PENDING",
                    "exit_status": "OPEN",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0.5",
                    "entry_executed_quote_idr": "50000",
                },
                950_000.0,
                0.0,
                150_000.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "T7_RECONCILIATION_REQUIRED_PARTIAL",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_RR_PF",
                    "entry_status": "RECONCILIATION_REQUIRED",
                    "exit_status": "OPEN",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0.8",
                    "entry_executed_quote_idr": "80000",
                },
                920_000.0,
                0.0,
                120_000.0,
                1_000_000.0,
                800_000.0,
            ),
        ]
        for label, row, free_bal, locked_bal, exp_res, exp_eq, exp_alloc in matrix_rows:
            # Simulate process restart (wipe in-memory maps -> Transition 8 resync)
            oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
            oe_mod._DB_SYNCED_BUDGET_RESERVATIONS.clear()
            oe_mod._DB_SYNCED_RESERVATION_SEQ.clear()

            m_cli = MagicMock()
            m_cli.get_open_orders.return_value = []
            m_cli.get_balance.return_value = ExchangeBalance(asset="IDR", free=free_bal, locked=locked_bal)
            m_scan = MagicMock()
            m_scan.gather_candidates.return_value = [
                {"symbol": "SOL_IDR", "entry_price": 50_000.0, "tp1": 55_000.0, "sl": 48_000.0, "rr": 2.5, "risk_pct": 1.0}
            ]
            seen_eq: list[float] = []
            seen_avail: list[float] = []

            def _cap_eq(**kw):
                seen_eq.append(kw["total_equity"])
                return 4, 800_000.0

            def _cap_avail(_cands, available_idr):
                seen_avail.append(available_idr)
                return None

            m_scan.pick_best_candidate.side_effect = _cap_avail
            with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[row]), patch.object(
                te_mod, "_build_client", return_value=m_cli
            ), patch.object(te_mod, "_build_executor", return_value=MagicMock()), patch.object(
                te_mod, "_build_scanner", return_value=m_scan
            ), patch.object(
                te_mod, "calculate_adaptive_allocation", side_effect=_cap_eq
            ):
                te_mod._cmd_propose_locked()

            self.assertAlmostEqual(get_reserved_budget(), exp_res, places=2, msg=label)
            self.assertAlmostEqual(seen_eq[0], exp_eq, places=2, msg=label)
            self.assertAlmostEqual(seen_avail[0], exp_alloc, places=2, msg=label)

        # Transition 9: Concurrent `execute_entry` calls (`BTC_IDR` 400k + `ETH_IDR` 400k on 500k wallet)
        # MUST NOT both pass the pre-POST balance check!
        sym_eth = ExchangeSymbol(
            symbol="ETH_IDR",
            base_asset="ETH",
            quote_asset="IDR",
            status="TRADING",
            tick_size=1.0,
            step_size=0.001,
            min_qty=0.001,
            min_notional=50_000.0,
            spot_enabled=True,
            oco_enabled=True,
        )
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
        oe_mod._DB_SYNCED_BUDGET_RESERVATIONS.clear()
        oe_mod._DB_SYNCED_RESERVATION_SEQ.clear()

        bal_barrier = threading.Barrier(2)
        post_calls: list[str] = []
        post_lock = threading.Lock()

        def _make_racer_executor(sym_obj: ExchangeSymbol, order_id: str) -> TokocryptoOrderExecutor:
            c = _wire_client_math(MagicMock(), sym_obj)

            def _sync_bal(_asset: str):
                bal_barrier.wait(timeout=5.0)
                return ExchangeBalance(asset="IDR", free=500_000.0, locked=0.0)

            def _do_post(_path: str, payload: dict):
                with post_lock:
                    post_calls.append(payload["symbol"])
                time.sleep(0.15)  # Hold reservation across peer's check window
                return {"data": {"orderId": order_id, "status": 0}}

            c.get_balance.side_effect = _sync_bal
            c._signed_post.side_effect = _do_post
            ex = TokocryptoOrderExecutor(c, supervised=False, dry_run=False, check_balance=True)
            return ex

        ex_btc = _make_racer_executor(sym_meta, "ORD_BTC_1")
        ex_eth = _make_racer_executor(sym_eth, "ORD_ETH_1")
        cand_eth = {"symbol": "ETH_IDR", "entry_price": 100_000.0, "tp1": 108_000.0, "sl": 96_000.0, "rr": 2.0, "risk_pct": 1.0}
        results_t9: list[object] = [None, None]

        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[]), patch.object(
            ex_btc, "has_active_position", return_value=False
        ), patch.object(ex_eth, "has_active_position", return_value=False), patch(
            "core.clients.tokocrypto_order_executor.upsert_tokocrypto"
        ), patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id"), patch(
            "core.clients.tokocrypto_order_executor._send_toko_telegram"
        ):
            t1 = threading.Thread(
                target=lambda: results_t9.__setitem__(0, ex_btc.execute_entry(cand_btc, slot_size_idr=400_000.0))
            )
            t2 = threading.Thread(
                target=lambda: results_t9.__setitem__(1, ex_eth.execute_entry(cand_eth, slot_size_idr=400_000.0))
            )
            t1.start()
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

        # Strictly ONE 400k order may submit against a 500k wallet!
        self.assertEqual(
            len(post_calls),
            1,
            f"Check-then-claim TOCTOU allowed {len(post_calls)} orders (800k) on a 500k wallet: {post_calls}",
        )
        self.assertEqual(sum(1 for r in results_t9 if r is not None), 1)

    # ------------------------------------------------------------------
    # 4. V7-03: Negative (-25s) & positive (+45s) local clock skew + 25s..30s DB grace window
    # ------------------------------------------------------------------
    def test_04_v7_03_monitor_negative_and_positive_clock_skew_and_25_to_30s_db_grace_window(
        self,
    ) -> None:
        m_cli = MagicMock()
        m_cli.get_open_orders.return_value = []
        mon = TokocryptoPositionMonitor(
            m_cli, TokocryptoOrderExecutor(m_cli, supervised=False, dry_run=False), owner_id="monitor-b"
        )

        # Case A (Negative clock skew — V7-03 reproducer):
        # Monitor B's local clock is 25s BEHIND PostgreSQL, so `oco_claimed_at` looks only 10s old
        # locally (`< 30s`), whereas PostgreSQL `verify_tokocrypto_oco_claim` reports `CLAIM_EXPIRED`
        # with `claim_age_sec = 35.4` (`>= 30s`). Monitor B MUST query PostgreSQL and escalate!
        lagging_local_trade = {
            "id": 701,
            "symbol": "BTC_IDR",
            "entry_order_id": "ORD_LAG_1",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "oco_state": "OCO_SUBMISSION_PENDING",
            "oco_claim_token": "tok_crashed_35s",
            "oco_claimed_at": (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat(),
            "entry_qty": 1.0,
            "entry_price": 1_000_000.0,
            "entry_executed_qty": "1.0",
            "entry_executed_quote_idr": "1000000",
            "entry_fill_price": 1_000_000.0,
            "entry_fill_time": 1795000000000,
            "tp_price": 1_060_000.0,
            "sl_price": 970_000.0,
            "quantity_contract_version": 1,
        }
        with patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_oco_claim",
            return_value={
                "status": "CLAIM_EXPIRED",
                "reason": "CLAIM_TTL_EXCEEDED",
                "entry_order_id": "ORD_LAG_1",
                "claim_age_sec": 35.4,
            },
        ) as m_ver_a, patch(
            "core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim",
            return_value={"status": "FINALIZED"},
        ) as m_fin_a, patch("core.executors.tokocrypto_position_monitor._send_toko_telegram"):
            mon._check_one(lagging_local_trade, verbose=False)

        m_ver_a.assert_called_once_with("ORD_LAG_1", "tok_crashed_35s")
        m_fin_a.assert_called_once_with("ORD_LAG_1", "tok_crashed_35s", "RECONCILIATION_REQUIRED")

        # Case B (25s..30s DB post-POST completion grace window):
        # PostgreSQL reports `CLAIM_EXPIRED` (>25s pre-POST TTL) with `claim_age_sec = 27.5` (`< 30s`).
        # Monitor B MUST preserve the in-flight post-POST completion window without escalating yet!
        grace_trade = {**lagging_local_trade, "entry_order_id": "ORD_GRACE_27S", "oco_claim_token": "tok_27s"}
        with patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_oco_claim",
            return_value={
                "status": "CLAIM_EXPIRED",
                "reason": "CLAIM_TTL_EXCEEDED",
                "entry_order_id": "ORD_GRACE_27S",
                "claim_age_sec": 27.5,
            },
        ) as m_ver_b, patch(
            "core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim"
        ) as m_fin_b, patch("core.executors.tokocrypto_position_monitor._send_toko_telegram"):
            mon._check_one(grace_trade, verbose=False)

        m_ver_b.assert_called_once_with("ORD_GRACE_27S", "tok_27s")
        m_fin_b.assert_not_called()

        # Case C (Positive clock skew +45s ahead of DB):
        # Local clock sees 45s age, DB sees `CONFIRMED` (`claim_age_sec = 4.1`) -> preserved!
        ahead_trade = {
            **lagging_local_trade,
            "entry_order_id": "ORD_AHEAD_45S",
            "oco_claim_token": "tok_4s",
            "oco_claimed_at": (datetime.now(timezone.utc) - timedelta(seconds=45)).isoformat(),
        }
        with patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_oco_claim",
            return_value={
                "status": "CONFIRMED",
                "entry_order_id": "ORD_AHEAD_45S",
                "claim_token": "tok_4s",
                "claim_age_sec": 4.1,
            },
        ) as m_ver_c, patch(
            "core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim"
        ) as m_fin_c, patch("core.executors.tokocrypto_position_monitor._send_toko_telegram"):
            mon._check_one(ahead_trade, verbose=False)

        m_ver_c.assert_called_once_with("ORD_AHEAD_45S", "tok_4s")
        m_fin_c.assert_not_called()


if __name__ == "__main__":
    unittest.main()
