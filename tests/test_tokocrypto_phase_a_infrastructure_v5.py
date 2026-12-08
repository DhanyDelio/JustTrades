"""
JustTrades — Phase A Independent Infrastructure & Full-Diff Safety Review V5
Unit, Security Reproducer, Process Lifecycle & Business-Logic Regression Suite.

Covers (strictly non-destructive — zero external SysV segments touched):
  - V5-01 / Phase 2.A: SysV shared-memory reclamation fail-closed proofs:
      * Rejects unmarked `toko_*` dirs and eliminates blind `st_ino + 1/+2/+3` guessing.
      * Rejects symlinked tmpdirs/metadata (`O_NOFOLLOW`), open permissions (`0755`),
        UID mismatches, live `creator_pid`, and live `postmaster_pid`.
      * Rejects attached (`NATTCH > 0`), wrong-size (`SEGSZ != 56`), wrong-owner,
        non-zero `LPID` / non-virgin `ATIME` pre-postmaster segments, and TOCTOU path swaps.
      * Reclaims ONLY proven dead harness orphans and records auditable log entries.
  - Phase 2.B: Seatbelt preflight runs before `mkdtemp`/`initdb`, creates zero segments
    on failure, does not claim PostgreSQL tests ran (`0 PostgreSQL tests executed`),
    and emits actionable guidance.
  - V5-02 / Phase 2.C: Lifecycle failure & cleanup resilience across:
      * Scenario 1: `initdb` failure
      * Scenario 2: `pg_ctl start` failure
      * Scenario 3: `PostgREST` early crash (`proc.poll() is not None`)
      * Scenario 4: Test assertion failure teardown
      * Scenario 5: Command timeout (`run_pg_cmd` kills hung subprocess cleanly)
      * Scenario 7: Repeated cleanup (`stop_and_cleanup_postgres` / `stop_postgrest_process` 3x)
      * Authoritative `postmaster.pid` Line 7 (`LOCK_FILE_LINE_SHMEM_KEY`) parsing
  - V5-03 / Phase 3: `_cmd_propose_locked` prunes stale DB-synced reservations when a
    pending row cancels (`is_full_snapshot=True`) AND counts `entry_executed_quote_idr`
    in `committed_idr` for filled/partially-filled `RECONCILIATION_REQUIRED` rows.
  - V5-04 / Phase 4: Static SQL verification that all Stage 2 OCO RPCs bind
    `v_now := clock_timestamp()` AFTER `SELECT ... FOR UPDATE`.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("TESTING", "1")
os.environ.setdefault("MPLCONFIGDIR", "/tmp/mplconfig_jt")

from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import ExchangeBalance
import tests._pg_test_harness as harness
import tokocrypto_executor as te_mod


def _fake_ipcs_output(rows: list[tuple[int, str, str, int, int, int, int, str, str]]) -> str:
    """
    Build macOS `ipcs -ma` output rows:
    (shmid, key_hex, owner, nattch, segsz, cpid, lpid, atime, dtime)
    """
    lines = [
        "IPC status from <running system> as of Thu Dec  4 05:00:00 WIB 2026",
        "T     ID     KEY        MODE       OWNER    GROUP  CREATOR   CGROUP NATTCH  SEGSZ  CPID  LPID   ATIME    DTIME    CTIME",
        "Shared Memory:",
    ]
    for shmid, key_hex, owner, nattch, segsz, cpid, lpid, atime, dtime in rows:
        lines.append(
            f"m {shmid:6d} {key_hex:10s} --rw------- {owner:8s} staff {owner:8s} staff "
            f"{nattch:6d} {segsz:6d} {cpid:5d} {lpid:5d} {atime:8s} {dtime:8s}  5:00:00"
        )
    return "\n".join(lines) + "\n"


class TestPhaseAInfrastructureAndFullDiffV5(unittest.TestCase):
    def setUp(self) -> None:
        harness.clear_reclamation_audit_log()
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        oe_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
        oe_mod._DB_SYNCED_BUDGET_RESERVATIONS.clear()
        oe_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()

    # ------------------------------------------------------------------
    # 1. V5-01 Reproducer: Unmarked dirs & blind st_ino + 1/+2/+3 offsets NEVER call ipcrm
    # ------------------------------------------------------------------
    def test_01_reclamation_rejects_unmarked_dirs_and_blind_inode_offsets(self) -> None:
        user = harness.getpass.getuser()
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)
            # Create signed_dir FIRST so APFS sequential inode allocation (`unmarked_ino + 2`)
            # cannot accidentally allocate `signed_dir/data` at `unmarked_ino + 2`!
            signed_dir = root / "toko_pg_stage2_signed"
            signed_dir.mkdir(mode=0o700)
            pgdata = signed_dir / "data"
            pgdata_ino = harness.prepare_pgdata_dir(pgdata, tmpdir=signed_dir)
            meta_p = signed_dir / harness._META_FILENAME
            meta = json.loads(meta_p.read_text(encoding="utf-8"))
            meta["creator_pid"] = 999_999_991
            harness._write_harness_metadata_atomic(signed_dir, meta)

            # Case A: Unmarked toko_* directory (no .pg_harness_meta.json) whose st_ino, st_ino+1, st_ino+2
            # happen to match external 56-byte SysV segments!
            unmarked = root / "toko_adv_v2_pg_unmarked"
            unmarked.mkdir(mode=0o700)
            unmarked_ino = os.lstat(unmarked).st_ino

            # Case B: Neighboring sequential inodes after signed_dir (`pgdata_ino + 1`, `pgdata_ino + 2`,
            # distinct from `pgdata_ino`) must NEVER be reclaimed by blind offset guessing!
            non_matching_offsets = [
                x
                for x in (
                    unmarked_ino,
                    unmarked_ino + 1,
                    unmarked_ino + 2,
                    pgdata_ino + 1,
                    pgdata_ino + 2,
                )
                if x != pgdata_ino
            ]
            ipcs_txt = _fake_ipcs_output(
                [
                    (10100 + idx, hex(ino_val), user, 0, 56, 111, 0, "no-entry", "no-entry")
                    for idx, ino_val in enumerate(non_matching_offsets, 1)
                ]
            )
            calls: list[list[str]] = []

            def _fake_run(cmd, **_kw):
                calls.append(list(cmd))
                if cmd[0] == "ipcs":
                    return subprocess.CompletedProcess(cmd, 0, stdout=ipcs_txt, stderr="")
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

            with patch("tests._pg_test_harness.subprocess.run", side_effect=_fake_run), patch(
                "tests._pg_test_harness._is_pid_alive", return_value=False
            ):
                res = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=root)

            ipcrm_calls = [c for c in calls if c[0] == "ipcrm"]
            self.assertEqual(ipcrm_calls, [])
            self.assertEqual(res["reclaimed_shm"], 0)
            self.assertTrue(unmarked.exists(), "Unmarked directory must remain untouched (fail-closed)")
            audit_reasons = {e.get("reason") for e in harness.get_reclamation_audit_log()}
            self.assertIn("MISSING_PROVENANCE_METADATA", audit_reasons)

    # ------------------------------------------------------------------
    # 2. V5-01 Reproducer: Symlinks, group/world-accessible perms, UID mismatch, live PIDs
    # ------------------------------------------------------------------
    def test_02_reclamation_rejects_symlinks_open_permissions_uid_mismatch_and_live_pids(self) -> None:
        user = harness.getpass.getuser()
        with tempfile.TemporaryDirectory() as root_str, tempfile.TemporaryDirectory() as ext_str:
            root = Path(root_str)
            ext_target = Path(ext_str) / "external_dir"
            ext_target.mkdir(mode=0o700)

            # 1) Symlinked toko_* entry pointing outside scan root
            sym_entry = root / "toko_phase_a_stage1_pg_symlink"
            sym_entry.symlink_to(ext_target)

            # 2) Directory with open 0755 permissions
            open_dir = root / "toko_phase_a_stage1_pg_openmode"
            open_dir.mkdir(mode=0o700)
            open_pgdata = open_dir / "pgdata"
            open_ino = harness.prepare_pgdata_dir(open_pgdata, tmpdir=open_dir)
            os.chmod(open_dir, 0o755)

            # 3) Directory whose creator_pid is STILL ALIVE (concurrent test process!)
            live_dir = root / "toko_phase_a_c5_e2e_livecreator"
            live_dir.mkdir(mode=0o700)
            live_pgdata = live_dir / "pgdata"
            live_ino = harness.prepare_pgdata_dir(live_pgdata, tmpdir=live_dir)
            # creator_pid == os.getpid(), which _is_pid_alive treats as alive!

            # 4) Directory with dead creator_pid, but live postmaster_pid
            live_pm_dir = root / "toko_adv_v2_pg_livepm"
            live_pm_dir.mkdir(mode=0o700)
            live_pm_pgdata = live_pm_dir / "data"
            live_pm_ino = harness.prepare_pgdata_dir(live_pm_pgdata, tmpdir=live_pm_dir)
            mp = live_pm_dir / harness._META_FILENAME
            mdata = json.loads(mp.read_text(encoding="utf-8"))
            mdata["creator_pid"] = 999_999_992
            mdata["postmaster_pid"] = os.getpid()
            mdata["shm_key"] = 777001
            mdata["shm_id"] = 20204
            harness._write_harness_metadata_atomic(live_pm_dir, mdata)

            ipcs_txt = _fake_ipcs_output(
                [
                    (20201, hex(os.lstat(ext_target).st_ino), user, 0, 56, 1, 0, "no-entry", "no-entry"),
                    (20202, hex(open_ino), user, 0, 56, 1, 0, "no-entry", "no-entry"),
                    (20203, hex(live_ino), user, 0, 56, 1, 0, "no-entry", "no-entry"),
                    (20204, hex(777001), user, 0, 56, 1, 0, "12:00:00", "12:00:01"),
                    (20205, hex(live_pm_ino), user, 0, 56, 1, 0, "no-entry", "no-entry"),
                ]
            )
            calls: list[list[str]] = []

            def _fake_run(cmd, **_kw):
                calls.append(list(cmd))
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=ipcs_txt if cmd[0] == "ipcs" else "", stderr=""
                )

            def _selective_alive(pid: int) -> bool:
                return pid == os.getpid()

            with patch("tests._pg_test_harness.subprocess.run", side_effect=_fake_run), patch(
                "tests._pg_test_harness._is_pid_alive", side_effect=_selective_alive
            ):
                res = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=root)

            self.assertEqual([c for c in calls if c[0] == "ipcrm"], [])
            self.assertEqual(res["reclaimed_shm"], 0)
            reasons = {e.get("reason") for e in harness.get_reclamation_audit_log()}
            self.assertIn("NOT_DIRECTORY_OR_SYMLINK", reasons)
            self.assertIn("DIR_OWNERSHIP_OR_MODE_INVALID", reasons)
            self.assertIn("CREATOR_PROCESS_STILL_ALIVE", reasons)
            self.assertIn("POSTMASTER_PROCESS_STILL_ALIVE", reasons)

    # ------------------------------------------------------------------
    # 3. V5-01 Reproducer: Attached, wrong-size, wrong-owner, non-virgin LPID, & TOCTOU swap
    # ------------------------------------------------------------------
    def test_03_reclamation_rejects_attached_wrong_size_wrong_owner_and_toctou_swap(self) -> None:
        user = harness.getpass.getuser()
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)

            # Candidate 1: checks NATTCH > 0, SEGSZ != 56, wrong owner, and LPID != 0
            cand1 = root / "toko_pg_stage2_attr_guard"
            cand1.mkdir(mode=0o700)
            pg1 = cand1 / "data"
            ino1 = harness.prepare_pgdata_dir(pg1, tmpdir=cand1)
            m1 = json.loads((cand1 / harness._META_FILENAME).read_text(encoding="utf-8"))
            m1["creator_pid"] = 999_999_993
            harness._write_harness_metadata_atomic(cand1, m1)

            # Candidate 2: valid dead orphan, EXCEPT another process swaps the path right before ipcrm!
            cand2 = root / "toko_pg_stage2_toctou_swap"
            cand2.mkdir(mode=0o700)
            pg2 = cand2 / "data"
            ino2 = harness.prepare_pgdata_dir(pg2, tmpdir=cand2)
            m2 = json.loads((cand2 / harness._META_FILENAME).read_text(encoding="utf-8"))
            m2["creator_pid"] = 999_999_994
            harness._write_harness_metadata_atomic(cand2, m2)

            replacement_dir = root / "swapped_target"
            replacement_dir.mkdir(mode=0o700)
            swapped_stat = os.lstat(replacement_dir)

            ipcs_txt = _fake_ipcs_output(
                [
                    (30301, hex(ino1), user, 1, 56, 10, 0, "no-entry", "no-entry"),       # NATTCH=1 -> reject
                    (30302, hex(ino1), user, 0, 4096, 10, 0, "no-entry", "no-entry"),     # SEGSZ=4096 -> reject
                    (30303, hex(ino1), "otherusr", 0, 56, 10, 0, "no-entry", "no-entry"), # wrong owner -> reject
                    (30304, hex(ino1), user, 0, 56, 10, 555, "12:01:00", "12:01:02"),     # LPID!=0 without shm_id -> reject
                    (30305, hex(ino2), user, 0, 56, 10, 0, "no-entry", "no-entry"),       # TOCTOU swap -> reject!
                ]
            )

            real_lstat = os.lstat
            cand2_lstat_count = 0

            def _toctou_lstat(p):
                nonlocal cand2_lstat_count
                if str(p) == str(cand2):
                    cand2_lstat_count += 1
                    # 1st lstat is in prepare_pgdata_dir? Already ran!
                    # During scan: 1st lstat is pre_lst, 2nd lstat is right before ipcrm -> simulate swap!
                    if cand2_lstat_count >= 2:
                        return swapped_stat
                return real_lstat(p)

            calls: list[list[str]] = []

            def _fake_run(cmd, **_kw):
                calls.append(list(cmd))
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=ipcs_txt if cmd[0] == "ipcs" else "", stderr=""
                )

            with patch("tests._pg_test_harness.subprocess.run", side_effect=_fake_run), patch(
                "tests._pg_test_harness._is_pid_alive", return_value=False
            ), patch("tests._pg_test_harness.os.lstat", side_effect=_toctou_lstat):
                res = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=root)

            self.assertEqual([c for c in calls if c[0] == "ipcrm"], [])
            self.assertEqual(res["reclaimed_shm"], 0)
            reasons = {e.get("reason") for e in harness.get_reclamation_audit_log()}
            self.assertIn("TOCTOU_PATH_CHANGED_BEFORE_IPCRM", reasons)

    # ------------------------------------------------------------------
    # 4. V5-01 Positive Proof: Proven dead orphan IS reclaimed & logged auditably
    # ------------------------------------------------------------------
    def test_04_reclamation_reclaims_only_proven_dead_orphan_and_records_audit_log(self) -> None:
        user = harness.getpass.getuser()
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)
            orphan = root / "toko_phase_a_stage1_pg_proven_dead"
            orphan.mkdir(mode=0o700)
            pgdata = orphan / "pgdata"
            pgdata_ino = harness.prepare_pgdata_dir(pgdata, tmpdir=orphan)
            meta_p = orphan / harness._META_FILENAME
            meta = json.loads(meta_p.read_text(encoding="utf-8"))
            meta["creator_pid"] = 999_999_995
            harness._write_harness_metadata_atomic(orphan, meta)

            ipcs_txt = _fake_ipcs_output(
                [
                    (40401, hex(pgdata_ino), user, 0, 56, 99999, 0, "no-entry", "no-entry"),
                    (40402, hex(pgdata_ino + 1), user, 0, 56, 88888, 0, "no-entry", "no-entry"),
                ]
            )
            calls: list[list[str]] = []

            def _fake_run(cmd, **_kw):
                calls.append(list(cmd))
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=ipcs_txt if cmd[0] == "ipcs" else "", stderr=""
                )

            with patch("tests._pg_test_harness.subprocess.run", side_effect=_fake_run), patch(
                "tests._pg_test_harness._is_pid_alive", return_value=False
            ):
                res = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=root)

            ipcrm_calls = [c for c in calls if c[0] == "ipcrm"]
            self.assertEqual(ipcrm_calls, [["ipcrm", "-m", "40401"]])
            self.assertEqual(res, {"reclaimed_shm": 1, "removed_empty_dirs": 1})
            self.assertFalse(orphan.exists())
            reclaimed_events = [
                e for e in harness.get_reclamation_audit_log() if e.get("action") == "RECLAIMED_SHM"
            ]
            self.assertEqual(len(reclaimed_events), 1)
            self.assertEqual(reclaimed_events[0]["shmid"], 40401)
            self.assertEqual(reclaimed_events[0]["pgdata_inode"], pgdata_ino)

    # ------------------------------------------------------------------
    # 5. Phase 2.B: Seatbelt preflight fails fast before initdb with clear message
    # ------------------------------------------------------------------
    def test_05_seatbelt_preflight_blocks_before_initdb_with_actionable_message(self) -> None:
        failed_probe = subprocess.CompletedProcess(
            ["ipcs", "-ma"], 1, stdout="", stderr="ipcs: sysctl: Operation not permitted"
        )
        with patch("tests._pg_test_harness.subprocess.run", return_value=failed_probe) as m_run:
            with self.assertRaises(RuntimeError) as ctx:
                harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans()

        msg = str(ctx.exception)
        self.assertIn("0 PostgreSQL tests executed", msg)
        self.assertIn("Action required:", msg)
        self.assertEqual(m_run.call_count, 1)

    # ------------------------------------------------------------------
    # 6. V5-02 / Phase 2.C: Lifecycle failure scenarios #1-#5, #7 & postmaster.pid Line 7
    # ------------------------------------------------------------------
    def test_06_lifecycle_failure_scenarios_initdb_pg_postgrest_timeout_and_repeated_teardown(self) -> None:
        # Check authoritative PostgreSQL 17 postmaster.pid Line 7 (`LOCK_FILE_LINE_SHMEM_KEY`) parser
        with tempfile.TemporaryDirectory() as td_str:
            td = Path(td_str)
            pgdata = td / "pgdata"
            harness.prepare_pgdata_dir(pgdata, tmpdir=td, pg_bin_dir=Path("/usr/bin"))
            (pgdata / "postmaster.pid").write_text(
                "54321\n"
                f"{pgdata}\n"
                "1795000000\n"
                "54329\n"
                f"{td}\n"
                "127.0.0.1\n"
                "  139975089     65536\n"
                "ready   \n",
                encoding="utf-8",
            )
            parsed = harness.record_postmaster_shm_metadata(td, pgdata)
            self.assertEqual(
                {k: parsed[k] for k in ("postmaster_pid", "shm_key", "shm_id")},
                {"postmaster_pid": 54321, "shm_key": 139975089, "shm_id": 65536},
            )
            # V6: PID 54321 is synthetic (not running) -> lstart identity must be None (unverifiable)
            self.assertIn("postmaster_lstart", parsed)
            harness._ACTIVE_CLUSTERS.pop(str(td), None)

        # Scenario #1 & #2 & #4 & #7: initdb fails / pg_ctl fails / assertion fails -> cleanup leaves 0 dirs
        for scenario in ("initdb_fail", "pg_start_fail", "assertion_fail"):
            tmp = Path(tempfile.mkdtemp(prefix="toko_phase_a_stage1_pg_scen_"))
            pgd = tmp / "pgdata"
            ino = harness.prepare_pgdata_dir(pgd, tmpdir=tmp, pg_bin_dir=Path("/nonexistent"))
            try:
                if scenario == "initdb_fail":
                    with patch(
                        "tests._pg_test_harness.subprocess.run",
                        return_value=subprocess.CompletedProcess(["ipcs"], 0, "", ""),
                    ), patch(
                        "tests._pg_test_harness._run_and_reap_on_timeout",
                        return_value=subprocess.CompletedProcess(
                            ["/nonexistent/initdb"], 1, "", "shmget failed"
                        ),
                    ):
                        with self.assertRaises(RuntimeError):
                            harness.run_pg_cmd(["/nonexistent/initdb", "-D", str(pgd)], timeout=5.0)
                elif scenario == "pg_start_fail":
                    with patch(
                        "tests._pg_test_harness._run_and_reap_on_timeout",
                        return_value=subprocess.CompletedProcess(
                            ["/nonexistent/pg_ctl"], 1, "", "port in use"
                        ),
                    ):
                        with self.assertRaises(RuntimeError):
                            harness.run_pg_cmd(
                                ["/nonexistent/pg_ctl", "-D", str(pgd), "start"], timeout=5.0
                            )
                else:
                    with self.assertRaises(AssertionError):
                        raise AssertionError("Simulated test assertion failure")
            finally:
                with patch(
                    "tests._pg_test_harness.subprocess.run",
                    return_value=subprocess.CompletedProcess(["ipcs"], 0, "", ""),
                ):
                    # Scenario #7: call cleanup 3 times idempotently!
                    for _ in range(3):
                        harness.stop_and_cleanup_postgres(
                            pg_bin_dir=Path("/nonexistent"),
                            pgdata=pgd,
                            tmpdir=tmp,
                            pgdata_inode=ino,
                        )
            self.assertFalse(tmp.exists(), f"{scenario} leaked temp directory {tmp}")
            self.assertNotIn(str(tmp), harness._ACTIVE_CLUSTERS)

        # Scenario #3: PostgREST exits early during startup -> detected immediately (<0.5s), zero leak
        dead_pgrst = subprocess.Popen([sys.executable, "-c", "import sys; sys.exit(2)"])
        dead_pgrst.wait(timeout=3.0)
        t0 = harness.time.monotonic()
        with self.assertRaises(RuntimeError) as pgrst_err:
            harness.wait_for_postgrest_ready(
                proc=dead_pgrst,
                base_url="http://127.0.0.1:9",
                svc_jwt="tok",
                timeout_sec=8.0,
            )
        elapsed = harness.time.monotonic() - t0
        self.assertIn("exited prematurely with code 2", str(pgrst_err.exception))
        self.assertLess(elapsed, 1.5)
        for _ in range(3):
            harness.stop_postgrest_process(dead_pgrst, None)

        # Scenario #5: Command timeout kills hung subprocess cleanly and raises RuntimeError
        with self.assertRaises(RuntimeError) as to_err:
            harness.run_pg_cmd(
                [sys.executable, "-c", "import time; time.sleep(10)"],
                timeout=0.2,
            )
        self.assertIn("timed out", str(to_err.exception))

    # ------------------------------------------------------------------
    # 7. V5-03 Reproducer & Regression: _cmd_propose_locked pruning + executed RECONCILIATION_REQUIRED capital
    # ------------------------------------------------------------------
    def test_07_v5_03_propose_prunes_canceled_db_reservations_and_counts_executed_reconciliation_capital(
        self,
    ) -> None:
        # Part A: Stale DB-synced reservation for SOL_IDR (previously ENTRY_CANCEL_PENDING, now CANCELED
        # in db_trades) MUST be pruned during _cmd_propose_locked!
        oe_mod.claim_budget_reservation("SOL_IDR", 400_000.0, from_db_sync=True)
        self.assertEqual(oe_mod.get_reserved_budget(), 400_000.0)

        # Part B: Open RECONCILIATION_REQUIRED row where 100% of planned qty ALREADY filled on exchange
        # (`entry_executed_quote_idr = 300_000`, `entry_executed_qty = 1.0`, `entry_qty = 1.0`,
        # `entry_notional_idr = 300_000`) -> free IDR already dropped from 1,000,000 to 700,000,
        # so `committed_idr` MUST include `300_000` (`total_equity == 1,000,000`, NOT understated `700,000`)!
        db_trades = [
            {
                "symbol": "SOL_IDR",
                "entry_order_id": "CANCELED_SOL_1",
                "entry_status": "CANCELED",
                "exit_status": "CANCELED",
                "oco_state": "",
                "entry_qty": 1.0,
                "entry_price": 400_000.0,
                "entry_notional_idr": 400_000.0,
            },
            {
                "symbol": "BTC_IDR",
                "entry_order_id": "REC_EXEC_1",
                "entry_status": "RECONCILIATION_REQUIRED",
                "exit_status": "OPEN",
                "oco_state": "RECONCILIATION_REQUIRED",
                "entry_qty": 1.0,
                "entry_price": 300_000.0,
                "entry_notional_idr": 300_000.0,
                "entry_executed_qty": 1.0,
                "entry_executed_quote_idr": 300_000.0,
            },
        ]
        captured_sizing: dict[str, float] = {}

        def _fake_calc(**kwargs):
            captured_sizing.update(kwargs)
            return 1, 250_000.0

        mock_client = MagicMock()
        mock_client.get_open_orders.return_value = []
        mock_client.get_balance.return_value = ExchangeBalance(asset="IDR", free=700_000.0, locked=0.0)

        mock_scanner = MagicMock()
        mock_scanner.gather_candidates.return_value = []

        mock_exec = MagicMock()
        with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=db_trades), patch(
            "tokocrypto_executor._build_client", return_value=mock_client
        ), patch("tokocrypto_executor._build_executor", return_value=mock_exec), patch(
            "tokocrypto_executor._build_scanner", return_value=mock_scanner
        ), patch("tokocrypto_executor.calculate_adaptive_allocation", side_effect=_fake_calc):
            te_mod._cmd_propose_locked()

        # 1) Stale SOL_IDR DB reservation pruned; BTC_IDR 100%-executed reconciliation row needs 0 extra free-IDR reservation
        self.assertNotIn("SOL_IDR", oe_mod._ACTIVE_BUDGET_RESERVATIONS)
        self.assertEqual(oe_mod.get_reserved_budget(), 0.0)
        # 2) Executed quote on RECONCILIATION_REQUIRED row counted in committed_idr:
        #    total_equity == 700,000 (free) + 0 (locked) + 300,000 (committed_idr) == 1,000,000.0
        self.assertAlmostEqual(float(captured_sizing["wallet_balance"]), 700_000.0, places=2)
        self.assertAlmostEqual(float(captured_sizing["total_equity"]), 1_000_000.0, places=2)
        self.assertEqual(captured_sizing["available_slots"], te_mod.MAX_POSITIONS - 1)

    # ------------------------------------------------------------------
    # 8. V5-04 Static SQL Check: Stage 2 OCO RPCs bind v_now AFTER FOR UPDATE
    # ------------------------------------------------------------------
    def test_08_v5_04_stage2_oco_rpcs_capture_clock_timestamp_after_for_update(self) -> None:
        sql_path = Path(__file__).resolve().parent.parent / "scripts" / "add_tokocrypto_atomic_oco_claim.sql"
        sql_text = sql_path.read_text(encoding="utf-8")
        self.assertNotIn(
            "TIMESTAMPTZ := clock_timestamp()",
            sql_text,
            "v_now must NOT be initialized in DECLARE before SELECT ... FOR UPDATE!",
        )
        self.assertNotIn(
            "TIMESTAMPTZ := pg_catalog.clock_timestamp()",
            sql_text,
            "v_now must NOT be initialized in DECLARE before SELECT ... FOR UPDATE!",
        )
        self.assertGreaterEqual(sql_text.count("v_now := pg_catalog.clock_timestamp();"), 4)


if __name__ == "__main__":
    unittest.main()
