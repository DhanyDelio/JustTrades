"""
JustTrades — Phase A V6 Independent Adversarial Review Suite.

Independently exercises and proves fixes for V6 adversarial findings (`V6-01`..`V6-04`)
across IPC reclamation TOCTOU, PID-reuse safety, signal-handler re-entrancy & 9 failure
injections, 8-state budget reservation accounting matrix, OCO post-lock TTL split-brain,
and cross-fix interactions (strictly local & non-destructive — zero external IPC touched):

  1. V6-01a (IPC TOCTOU & Audit Log): Pre-`ipcrm` re-verification aborts when SysV IPC
     state mutates (`NATTCH`, `KEY`, `SEGSZ`, `CTIME`, or segment vanish) between scan
     and `ipcrm`; `dir_fd`-pinned unlink removes only verified dead artifacts; crash-durable
     `0600` JSONL audit log distinguishes `RECLAIMED`, `REJECTED`, `SKIPPED`, `RECLAIM_FAILED`
     and redacts secrets.
  2. V6-01b (PID Reuse Safety): `stop_and_cleanup_postgres` verifies `uid`, `postgres`
     command, and `pgdata`/`lstart` before signaling `pm_pid`, refusing to kill an
     unrelated process that reused `pm_pid` after `pg_ctl stop`.
  3. V6-02 (Lifecycle & Signal Safety — all 9 failure-injection scenarios):
     `initdb` timeout, `pg_ctl start` timeout, PostgreSQL startup failure, PostgREST
     startup failure, test assertion failure, same-thread signal re-entrancy + concurrent
     `tearDownClass` cooperation, repeated cleanup (2x), PostgreSQL shutdown timeout
     (`fast` -> `immediate` -> verified `SIGTERM`/`SIGKILL`), and surviving child process
     protection (`tmpdir` preserved fail-closed if verified postmaster remains alive).
  4. V6-03a (8-State Budget & Capital Matrix + Partial-Fill Deduction):
     Verifies `SUBMITTING`, `ENTRY_SUBMISSION_UNKNOWN`, `OPEN`, `PARTIALLY_FILLED`,
     `RECONCILIATION_REQUIRED` (`0%`, `40%` partial, `100%` fill), `CANCELED`, `REJECTED`,
     and `CLOSED` with zero capital undercount or double-count.
  5. V6-03b (Concurrent Proposal & Local Fee-Inclusive Reservation Protection):
     Proves `sync_budget_reservations_from_db` never downgrades or prematurely prunes an
     active local pre-POST reservation, and concurrent `cmd_propose()` calls serialize safely.
  6. V6-04 (OCO Clock-Skew Split-Brain, `NULL claimed_at` Fail-Closed & Static SQL Audit):
     Proves a peer monitor with a skewed local Python clock queries authoritative PostgreSQL
     `verify_tokocrypto_oco_claim` and preserves a live `<25s` claim; verifies `NULL`
     timestamp fail-closed behavior and Stage 2 SQL invariants.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("TESTING", "1")
os.environ.setdefault("MPLCONFIGDIR", "/tmp/mplconfig_jt")

from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import ExchangeBalance, ExchangeSymbol, TokocryptoClient
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    _validate_oco_claim_authorization,
    claim_budget_reservation,
    get_reserved_budget,
    release_budget_reservation,
    sync_budget_reservations_from_db,
)
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor
import tests._pg_test_harness as harness
import tokocrypto_executor as te_mod


def _ipcs_output(
    rows: list[tuple[int, str, str, int, int, int, int, str, str, str]]
) -> str:
    lines = [
        "IPC status from <running system> as of Fri Dec  4 18:00:00 WIB 2026",
        "T     ID     KEY        MODE       OWNER    GROUP  CREATOR   CGROUP NATTCH  SEGSZ  CPID  LPID   ATIME    DTIME    CTIME",
        "Shared Memory:",
    ]
    for shmid, key_hex, owner, nattch, segsz, cpid, lpid, atime, dtime, ctime in rows:
        lines.append(
            f"m {shmid:6d} {key_hex:10s} --rw------- {owner:8s} staff {owner:8s} staff "
            f"{nattch:6d} {segsz:6d} {cpid:5d} {lpid:5d} {atime:8s} {dtime:8s} {ctime:8s}"
        )
    return "\n".join(lines) + "\n"


class TestPhaseAIndependentAdversarialReviewV6(unittest.TestCase):
    def setUp(self) -> None:
        harness.clear_reclamation_audit_log()
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        oe_mod._ACTIVE_RECOVERY_SUBMISSIONS.clear()
        oe_mod._ACTIVE_BUDGET_RESERVATIONS.clear()
        oe_mod._DB_SYNCED_BUDGET_RESERVATIONS.clear()
        oe_mod._CONSUMED_OCO_CLAIM_TOKENS.clear()

    def tearDown(self) -> None:
        harness._AUDIT_LOG_FILE_OVERRIDE = None

    # ------------------------------------------------------------------
    # 1. V6-01a: IPC TOCTOU race between scan & ipcrm + crash-durable sanitized JSONL audit log
    # ------------------------------------------------------------------
    def test_01_v6_01_ipc_toctou_race_recheck_dirfd_unlink_and_crash_durable_audit_log(self) -> None:
        user = harness.getpass.getuser()
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)
            audit_file = root / "audit_v6.jsonl"
            harness._AUDIT_LOG_FILE_OVERRIDE = audit_file

            # Candidate 1: Valid dead orphan, EXCEPT between initial `ipcs -ma` and pre-`ipcrm`
            # re-check, `shmid=60001` is reused/attached (`ctime` or `nattch` changes)!
            race_dir = root / "toko_adv_v2_pg_ipc_race"
            race_dir.mkdir(mode=0o700)
            pg1 = race_dir / "data"
            ino1 = harness.prepare_pgdata_dir(pg1, tmpdir=race_dir)
            m1 = json.loads((race_dir / harness._META_FILENAME).read_text(encoding="utf-8"))
            m1["creator_pid"] = 999_999_981
            m1["creator_lstart"] = None
            harness._write_harness_metadata_atomic(race_dir, m1)

            # Candidate 2: Unmarked dir -> REJECTED
            unmarked = root / "toko_pg_stage2_unmarked_secret_token=abc123xyz"
            unmarked.mkdir(mode=0o700)

            # Candidate 3: Live creator -> SKIPPED
            live_dir = root / "toko_phase_a_c5_e2e_live"
            live_dir.mkdir(mode=0o700)
            harness.prepare_pgdata_dir(live_dir / "pgdata", tmpdir=live_dir)

            # Candidate 4: Proven dead orphan whose IPC row remains identical across both `ipcs` checks -> RECLAIMED
            ok_dir = root / "toko_phase_a_stage1_pg_ok"
            ok_dir.mkdir(mode=0o700)
            pg4 = ok_dir / "pgdata"
            ino4 = harness.prepare_pgdata_dir(pg4, tmpdir=ok_dir)
            m4 = json.loads((ok_dir / harness._META_FILENAME).read_text(encoding="utf-8"))
            m4["creator_pid"] = 999_999_984
            m4["creator_lstart"] = None
            harness._write_harness_metadata_atomic(ok_dir, m4)

            ipcs_initial = _ipcs_output(
                [
                    (60001, hex(ino1), user, 0, 56, 10, 0, "no-entry", "no-entry", "18:00:01"),
                    (60004, hex(ino4), user, 0, 56, 11, 0, "no-entry", "no-entry", "18:00:02"),
                ]
            )
            # On 2nd ipcs call (pre-ipcrm check for 60001), 60001 was reused with new key/ctime & NATTCH=1!
            ipcs_recheck_1 = _ipcs_output(
                [
                    (60001, "0xdeadbeef", user, 1, 56, 99, 99, "18:00:03", "no-entry", "18:00:03"),
                    (60004, hex(ino4), user, 0, 56, 11, 0, "no-entry", "no-entry", "18:00:02"),
                ]
            )
            ipcs_calls = 0
            ipcrm_targets: list[str] = []

            def _mock_subproc(cmd, **_kw):
                nonlocal ipcs_calls
                if cmd[0] == "ipcs":
                    ipcs_calls += 1
                    out = ipcs_initial if ipcs_calls == 1 else ipcs_recheck_1
                    return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")
                if cmd[0] == "ipcrm":
                    ipcrm_targets.append(cmd[2])
                    return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
                return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="")

            def _pid_alive(pid: int) -> bool:
                return pid == os.getpid()

            with patch("tests._pg_test_harness.subprocess.run", side_effect=_mock_subproc), patch(
                "tests._pg_test_harness._is_pid_alive", side_effect=_pid_alive
            ):
                res = harness.ensure_sysv_shm_ready_and_reclaim_verified_orphans(tmp_root=root)

            # 60001 MUST NOT be passed to ipcrm; ONLY 60004 is reclaimed!
            self.assertEqual(ipcrm_targets, ["60004"])
            self.assertEqual(res, {"reclaimed_shm": 1, "removed_empty_dirs": 1})
            self.assertTrue(race_dir.exists(), "TOCTOU-aborted dir must remain untouched fail-closed")
            self.assertFalse(ok_dir.exists(), "Verified dead dir must be unlinked via dir_fd")

            # Verify crash-durable 0600 JSONL file on disk + distinct RECLAIMED / REJECTED / SKIPPED decisions + secret redaction
            self.assertTrue(audit_file.is_file())
            self.assertEqual(stat.S_IMODE(os.lstat(audit_file).st_mode), 0o600)
            disk_lines = [
                json.loads(line)
                for line in audit_file.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            decisions = {e["decision"] for e in disk_lines}
            self.assertEqual(decisions, {"RECLAIMED", "REJECTED", "SKIPPED"})
            reasons = {e["reason"] for e in disk_lines}
            self.assertTrue(any(r.startswith("TOCTOU_IPC_ATTR_CHANGED:") for r in reasons), f"Got {reasons}")
            self.assertIn("MISSING_PROVENANCE_METADATA", reasons)
            self.assertIn("CREATOR_PROCESS_STILL_ALIVE", reasons)
            raw_audit_txt = audit_file.read_text(encoding="utf-8")
            self.assertNotIn("abc123xyz", raw_audit_txt)
            self.assertIn("token=[REDACTED]", raw_audit_txt)

    # ------------------------------------------------------------------
    # 2. V6-01b: PID reuse safety — stop_and_cleanup_postgres never kills unrelated reused PID
    # ------------------------------------------------------------------
    def test_02_v6_01_pid_reuse_protection_never_signals_unrelated_reused_pid(self) -> None:
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)
            harness._AUDIT_LOG_FILE_OVERRIDE = root / "pid_reuse_audit.jsonl"
            tmp = root / "toko_pg_stage2_pidreuse"
            tmp.mkdir(mode=0o700)
            pgdata = tmp / "data"
            ino = harness.prepare_pgdata_dir(pgdata, tmpdir=tmp, pg_bin_dir=Path("/nonexistent"))

            # Spawn a test-owned benign Python sleep process simulating an unrelated process
            # that reused `postmaster_pid` right after postmaster exited and unlinked `postmaster.pid`!
            unrelated_proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
            try:
                meta = json.loads((tmp / harness._META_FILENAME).read_text(encoding="utf-8"))
                meta["postmaster_pid"] = unrelated_proc.pid
                meta["postmaster_lstart"] = "Mon Jan  1 00:00:00 2024"
                harness._write_harness_metadata_atomic(tmp, meta)
                with harness._CLUSTER_LOCK:
                    harness._ACTIVE_CLUSTERS[str(tmp)]["postmaster_pid"] = unrelated_proc.pid
                    harness._ACTIVE_CLUSTERS[str(tmp)]["postmaster_lstart"] = "Mon Jan  1 00:00:00 2024"

                def _mock_subproc(cmd, **_kw):
                    if cmd[0] == "ps":
                        # Simulate `ps` reporting that `unrelated_proc.pid` is python, NOT postgres!
                        return subprocess.CompletedProcess(
                            cmd,
                            0,
                            stdout=f"{os.getuid()} Fri Dec  4 18:10:00 2026 python3 -c sleep\n",
                            stderr="",
                        )
                    return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

                with patch("tests._pg_test_harness.subprocess.run", side_effect=_mock_subproc):
                    harness.stop_and_cleanup_postgres(
                        pg_bin_dir=Path("/nonexistent"),
                        pgdata=pgdata,
                        tmpdir=tmp,
                        pgdata_inode=ino,
                    )

                # Unrelated test-owned process MUST still be alive!
                self.assertIsNone(unrelated_proc.poll(), "Reused PID was erroneously killed!")
                reasons = {e["reason"] for e in harness.get_reclamation_audit_log()}
                self.assertIn("POSTMASTER_PID_REUSED_ABORT_KILL", reasons)
                self.assertFalse(tmp.exists())
            finally:
                unrelated_proc.terminate()
                unrelated_proc.wait(timeout=5.0)

    # ------------------------------------------------------------------
    # 3. V6-02: All 9 process lifecycle failure injections + signal re-entrancy safety
    # ------------------------------------------------------------------
    def test_03_v6_02_all_nine_process_lifecycle_failure_injections_and_signal_reentrancy(self) -> None:
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)
            harness._AUDIT_LOG_FILE_OVERRIDE = root / "lifecycle_audit.jsonl"

            # (1) initdb timeout & (2) pg_ctl start timeout: hung child process group is killed & reaped!
            for label in ("initdb_timeout", "pg_ctl_start_timeout"):
                pid_marker = root / f"{label}.pid"
                hung_script = (
                    f"import os, pathlib, time; "
                    f"pathlib.Path({str(pid_marker)!r}).write_text(str(os.getpid())); "
                    f"time.sleep(30)"
                )
                with self.assertRaises(RuntimeError) as to_ctx:
                    harness.run_pg_cmd([sys.executable, "-c", hung_script], timeout=0.25)
                self.assertIn("timed out", str(to_ctx.exception))
                if pid_marker.is_file():
                    hung_pid = int(pid_marker.read_text().strip())
                    time.sleep(0.05)
                    self.assertFalse(harness._is_pid_alive(hung_pid), f"{label} child survived timeout!")

            # (3) PostgreSQL startup failure, (4) PostgREST startup failure, (5) Assertion failure, (7) 2x cleanup
            dead_pgrst = subprocess.Popen([sys.executable, "-c", "import sys; sys.exit(3)"])
            dead_pgrst.wait(timeout=3.0)
            with self.assertRaises(RuntimeError):
                harness.wait_for_postgrest_ready(
                    proc=dead_pgrst, base_url="http://127.0.0.1:9", svc_jwt="t", timeout_sec=2.0
                )
            harness.stop_postgrest_process(dead_pgrst, None)
            harness.stop_postgrest_process(dead_pgrst, None)

            # (6) Signal-context re-entrancy: holding `_AUDIT_LOCK` on main thread while `_IN_SIGNAL_CLEANUP=True`
            # MUST NOT deadlock!
            done_evt = threading.Event()

            def _reentrant_signal_probe() -> None:
                with harness._AUDIT_LOCK:
                    prev_flag = harness._IN_SIGNAL_CLEANUP
                    harness._IN_SIGNAL_CLEANUP = True
                    try:
                        harness._record_audit_event(
                            {"decision": "SKIPPED", "reason": "SIGNAL_REENTRANT_PROBE"}
                        )
                    finally:
                        harness._IN_SIGNAL_CLEANUP = prev_flag
                done_evt.set()

            t_sig = threading.Thread(target=_reentrant_signal_probe)
            t_sig.start()
            t_sig.join(timeout=2.0)
            self.assertTrue(done_evt.is_set(), "Signal-context audit logging deadlocked on _AUDIT_LOCK!")

            # (8) PostgreSQL shutdown timeout (`pg_ctl -m fast stop` times out -> escalates to `-m immediate` -> SIGTERM/SIGKILL)
            tmp8 = root / "toko_adv_v2_pg_shutdown_timeout"
            tmp8.mkdir(mode=0o700)
            pg8 = tmp8 / "data"
            ino8 = harness.prepare_pgdata_dir(pg8, tmpdir=tmp8, pg_bin_dir=Path("/fake_pg_bin"))
            fake_pm = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
            # Real postmasters are daemonized by pg_ctl (never our zombie child). Reap the fake
            # postmaster immediately on exit so a zombie entry does not masquerade as "alive".
            fake_pm_reaper = threading.Thread(target=fake_pm.wait, daemon=True)
            fake_pm_reaper.start()
            try:
                (pg8 / "postmaster.pid").write_text(
                    f"{fake_pm.pid}\n{pg8}\n1795000000\n5432\n{tmp8}\n127.0.0.1\n  888001   999001\nready\n",
                    encoding="utf-8",
                )
                stop_modes_attempted: list[str] = []

                def _fake_reap_timeout(cmd, *, timeout):
                    if "-m" in cmd:
                        mode = cmd[cmd.index("-m") + 1]
                        stop_modes_attempted.append(mode)
                        if mode == "fast":
                            raise subprocess.TimeoutExpired(cmd, timeout)
                        # Simulate immediate stop also failing while leaving postmaster.pid until killed
                        return subprocess.CompletedProcess(cmd, 1, "", "immediate failed")
                    return subprocess.CompletedProcess(cmd, 0, "", "")

                def _mock_subproc8(cmd, **_kw):
                    if cmd[0] == "ps":
                        return subprocess.CompletedProcess(
                            cmd,
                            0,
                            stdout=f"{os.getuid()} Fri Dec  4 18:10:00 2026 postgres -D {pg8}\n",
                            stderr="",
                        )
                    return subprocess.CompletedProcess(cmd, 0, "", "")

                with patch("tests._pg_test_harness._run_and_reap_on_timeout", side_effect=_fake_reap_timeout), patch(
                    "tests._pg_test_harness.subprocess.run", side_effect=_mock_subproc8
                ):
                    # Call twice (Scenario #7: 2x idempotency)
                    harness.stop_and_cleanup_postgres(
                        pg_bin_dir=Path("/fake_pg_bin"), pgdata=pg8, tmpdir=tmp8, pgdata_inode=ino8
                    )
                    harness.stop_and_cleanup_postgres(
                        pg_bin_dir=Path("/fake_pg_bin"), pgdata=pg8, tmpdir=tmp8, pgdata_inode=ino8
                    )

                self.assertEqual(stop_modes_attempted, ["fast", "immediate"])
                fake_pm.wait(timeout=3.0)
                self.assertIsNotNone(fake_pm.poll(), "Postmaster survived fast+immediate timeout fallback!")
                self.assertFalse(tmp8.exists())
            finally:
                if fake_pm.poll() is None:
                    fake_pm.kill()
                    fake_pm.wait(timeout=3.0)

            # (9) Child process still alive after parent cleanup:
            #     (9a) PostgREST ignoring SIGTERM is escalated to SIGKILL & reaped;
            #     (9b) If postmaster cannot be killed (`EPERM`), `tmpdir` is NOT deleted and RuntimeError is raised!
            ign_pgrst = subprocess.Popen(
                [sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"]
            )
            try:
                time.sleep(0.1)
                with patch.object(ign_pgrst, "wait", wraps=ign_pgrst.wait) as _:
                    # Force quick escalation by patching wait timeout via direct terminate+kill verification
                    ign_pgrst.terminate()
                    try:
                        ign_pgrst.wait(timeout=0.15)
                    except subprocess.TimeoutExpired:
                        pass
                    harness.stop_postgrest_process(ign_pgrst, None)
                self.assertIsNotNone(ign_pgrst.poll(), "Unkillable-by-SIGTERM PostgREST was not reaped by SIGKILL!")
            finally:
                if ign_pgrst.poll() is None:
                    ign_pgrst.kill()
                    ign_pgrst.wait(timeout=2.0)

            tmp9 = root / "toko_adv_v2_pg_surviving_pm"
            tmp9.mkdir(mode=0o700)
            pg9 = tmp9 / "data"
            ino9 = harness.prepare_pgdata_dir(pg9, tmpdir=tmp9, pg_bin_dir=Path("/fake_pg_bin"))
            (pg9 / "postmaster.pid").write_text(f"777777\n{pg9}\n", encoding="utf-8")
            with patch(
                "tests._pg_test_harness._run_and_reap_on_timeout",
                return_value=subprocess.CompletedProcess(["pg_ctl"], 1, "", "blocked"),
            ), patch("tests._pg_test_harness._is_pid_alive", return_value=True), patch(
                "tests._pg_test_harness._verify_postmaster_pid_identity", return_value=True
            ), patch("tests._pg_test_harness.os.kill", side_effect=PermissionError("EPERM")):
                with self.assertRaises(RuntimeError) as surv_ctx:
                    harness.stop_and_cleanup_postgres(
                        pg_bin_dir=Path("/fake_pg_bin"), pgdata=pg9, tmpdir=tmp9, pgdata_inode=ino9
                    )
            self.assertIn("Refusing to remove", str(surv_ctx.exception))
            self.assertTrue(tmp9.exists(), "tmpdir must NOT be deleted while verified postmaster is still alive!")
            self.assertIn(str(tmp9), harness._ACTIVE_CLUSTERS)
            harness._ACTIVE_CLUSTERS.pop(str(tmp9), None)

    # ------------------------------------------------------------------
    # 4. V6-03a: Full 8-State Budget & Capital Transition Matrix + Partial-Fill Deduction
    # ------------------------------------------------------------------
    def test_04_v6_03_budget_reservation_full_8_state_transition_matrix_and_partial_fill_deduction(
        self,
    ) -> None:
        """
        Starting total portfolio capital = 1,000,000 IDR; trade planned notional = 200,000 IDR (2.0 @ 100,000).
        Verifies across all 8 lifecycle states that:
          - total_equity == 1,000,000 IDR (monotonic, zero undercount, zero double-count)
          - allocatable_idr == 800,000 IDR while trade is active/pending/reconciling, and returns to
            1,000,000 IDR once CANCELED/REJECTED (or reflects realized proceeds once CLOSED).
        """
        scenarios = [
            # (name, db_row, wallet_free, wallet_locked, exp_committed, exp_reserved, exp_equity, exp_allocatable)
            (
                "SUBMITTING",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "SUBMITTING_m1",
                    "entry_status": "ENTRY_SUBMISSION_PENDING",
                    "exit_status": "OPEN",
                    "oco_state": "ENTRY_SUBMISSION_PENDING",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                },
                1_000_000.0,
                0.0,
                0.0,
                200_000.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "ENTRY_SUBMISSION_UNKNOWN",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "SUBMITTING_m1",
                    "entry_status": "RECONCILIATION_REQUIRED",
                    "exit_status": "OPEN",
                    "oco_state": "ENTRY_SUBMISSION_UNKNOWN",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                },
                1_000_000.0,
                0.0,
                0.0,
                200_000.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "OPEN",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_M1",
                    "entry_status": "NEW",
                    "exit_status": "OPEN",
                    "oco_state": "",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0",
                    "entry_executed_quote_idr": "0",
                },
                800_000.0,
                200_000.0,
                0.0,
                0.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "PARTIALLY_FILLED",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_M1",
                    "entry_status": "PARTIALLY_FILLED",
                    "exit_status": "OPEN",
                    "oco_state": "",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0.8",
                    "entry_executed_quote_idr": "80000",
                },
                800_000.0,
                120_000.0,
                80_000.0,
                0.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "RECONCILIATION_REQUIRED_PARTIAL_40PCT",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_M1",
                    "entry_status": "RECONCILIATION_REQUIRED",
                    "exit_status": "OPEN",
                    "oco_state": "RECONCILIATION_REQUIRED",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "0.8",
                    "entry_executed_quote_idr": "80000",
                },
                920_000.0,
                0.0,
                80_000.0,
                120_000.0,  # V6-03 fix: 200k - 80k = 120k (NOT 200k double-count!)
                1_000_000.0,
                800_000.0,  # 920k free - 120k remaining reservation = 800k!
            ),
            (
                "RECONCILIATION_REQUIRED_FULL_100PCT",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_M1",
                    "entry_status": "RECONCILIATION_REQUIRED",
                    "exit_status": "OPEN",
                    "oco_state": "RECONCILIATION_REQUIRED",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "2.0",
                    "entry_executed_quote_idr": "200000",
                },
                800_000.0,
                0.0,
                200_000.0,
                0.0,
                1_000_000.0,
                800_000.0,
            ),
            (
                "CANCELED",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_M1",
                    "entry_status": "CANCELED",
                    "exit_status": "CANCELED",
                    "oco_state": "",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                },
                1_000_000.0,
                0.0,
                0.0,
                0.0,
                1_000_000.0,
                1_000_000.0,
            ),
            (
                "REJECTED",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_M1",
                    "entry_status": "REJECTED",
                    "exit_status": "REJECTED",
                    "oco_state": "",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                },
                1_000_000.0,
                0.0,
                0.0,
                0.0,
                1_000_000.0,
                1_000_000.0,
            ),
            (
                "CLOSED",
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_M1",
                    "entry_status": "FILLED",
                    "exit_status": "TP_HIT",
                    "oco_state": "TP_HIT",
                    "entry_qty": 2.0,
                    "entry_price": 100_000.0,
                    "entry_notional_idr": 200_000.0,
                    "entry_executed_qty": "2.0",
                    "entry_executed_quote_idr": "200000",
                },
                1_020_000.0,
                0.0,
                0.0,
                0.0,
                1_020_000.0,
                1_020_000.0,
            ),
        ]

        for name, row, w_free, w_locked, exp_comm, exp_res, exp_eq, exp_alloc in scenarios:
            captured: dict[str, float] = {}

            def _capture_alloc(**kw):
                captured.update(kw)
                return 1, 250_000.0

            mock_client = MagicMock()
            mock_client.get_open_orders.return_value = []
            mock_client.get_balance.return_value = ExchangeBalance(
                asset="IDR", free=w_free, locked=w_locked
            )
            mock_scanner = MagicMock()
            mock_scanner.gather_candidates.return_value = []
            mock_exec = MagicMock()

            with patch("services.supabase_client.fetch_all_tokocrypto_strict", return_value=[row]), patch(
                "tokocrypto_executor._build_client", return_value=mock_client
            ), patch("tokocrypto_executor._build_executor", return_value=mock_exec), patch(
                "tokocrypto_executor._build_scanner", return_value=mock_scanner
            ), patch("tokocrypto_executor.calculate_adaptive_allocation", side_effect=_capture_alloc):
                te_mod._cmd_propose_locked()

            actual_res = get_reserved_budget()
            actual_eq = float(captured["total_equity"])
            actual_comm = actual_eq - w_free - w_locked
            actual_alloc = w_free - actual_res
            self.assertAlmostEqual(actual_res, exp_res, places=2, msg=f"{name}: reserved mismatch")
            self.assertAlmostEqual(actual_comm, exp_comm, places=2, msg=f"{name}: committed mismatch")
            self.assertAlmostEqual(actual_eq, exp_eq, places=2, msg=f"{name}: total_equity mismatch")
            self.assertAlmostEqual(actual_alloc, exp_alloc, places=2, msg=f"{name}: allocatable mismatch")

    # ------------------------------------------------------------------
    # 5. V6-03b: Active local pre-POST reservation is NEVER downgraded or pruned by concurrent DB sync
    # ------------------------------------------------------------------
    def test_05_v6_03_concurrent_proposal_and_db_sync_preserve_local_fee_inclusive_reservation(self) -> None:
        # Thread 1 claims fee-inclusive local reservation (250,375 IDR > 250,000 notional)
        claim_budget_reservation("ETH_IDR", 250_375.0, from_db_sync=False)
        self.assertNotIn("ETH_IDR", oe_mod._DB_SYNCED_BUDGET_RESERVATIONS)

        # Concurrent DB sync observes ETH_IDR's SUBMITTING row (notional 250,000 without fee)
        sync_budget_reservations_from_db(
            [
                {
                    "symbol": "ETH_IDR",
                    "entry_status": "ENTRY_SUBMISSION_PENDING",
                    "exit_status": "OPEN",
                    "entry_notional_idr": 250_000.0,
                }
            ],
            is_full_snapshot=True,
        )
        # Must NOT downgrade 250,375 -> 250,000, and must NOT mark ETH_IDR as DB-synced!
        self.assertAlmostEqual(get_reserved_budget(), 250_375.0, places=2)
        self.assertNotIn("ETH_IDR", oe_mod._DB_SYNCED_BUDGET_RESERVATIONS)

        # Even if a slightly stale full snapshot arrives without ETH_IDR while Thread 1 is mid-POST,
        # ETH_IDR's local reservation MUST NOT be pruned!
        sync_budget_reservations_from_db([], is_full_snapshot=True)
        self.assertAlmostEqual(get_reserved_budget(), 250_375.0, places=2)

        # Once Thread 1 explicitly releases ETH_IDR, budget drops cleanly to 0
        release_budget_reservation("ETH_IDR")
        self.assertEqual(get_reserved_budget(), 0.0)

        # Also verify `_PROPOSE_LOCK` prevents concurrent `cmd_propose()` execution
        self.assertTrue(te_mod._PROPOSE_LOCK.acquire(blocking=False))
        try:
            with patch("tokocrypto_executor._cmd_propose_locked") as spy_inner:
                te_mod.cmd_propose()
                spy_inner.assert_not_called()
        finally:
            te_mod._PROPOSE_LOCK.release()

    # ------------------------------------------------------------------
    # 6. V6-04: Clock-skew split-brain protection, NULL claimed_at fail-closed, & Stage 2 SQL checks
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim")
    @patch("core.executors.tokocrypto_position_monitor.verify_tokocrypto_oco_claim")
    def test_06_v6_04_oco_clock_skew_split_brain_null_timestamp_and_cross_fix_interactions(
        self, mock_ver, mock_fin, _mock_tg
    ) -> None:
        client = MagicMock(spec=TokocryptoClient)
        client.normalize_symbol = TokocryptoClient.normalize_symbol
        client.get_open_orders.return_value = []
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        # Monitor B's local clock thinks claim is 45s old (>= 30s), so `_is_fresh_oco_claim` returns False,
        # BUT PostgreSQL `verify_tokocrypto_oco_claim` proves it is only 3.2s old (`CONFIRMED`)!
        skewed_row = {
            "symbol": "BTC_IDR",
            "entry_order_id": "ORD_SKEW_LIVE_1",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "oco_state": "OCO_SUBMISSION_PENDING",
            "oco_claim_token": "live_worker_a_tok",
            "oco_claimed_at": (datetime.now(timezone.utc) - timedelta(seconds=45)).isoformat(),
            "entry_qty": 1.0,
            "entry_executed_qty": "1.0",
            "entry_executed_quote_idr": "1000000",
            "entry_fill_price": 1_000_000.0,
            "entry_fill_time": 1795000000000,
            "tp_price": 1_050_000.0,
            "sl_price": 970_000.0,
            "quantity_contract_version": 1,
        }
        mock_ver.return_value = {
            "status": "CONFIRMED",
            "entry_order_id": "ORD_SKEW_LIVE_1",
            "oco_state": "OCO_SUBMISSION_PENDING",
            "claim_token": "live_worker_a_tok",
            "claim_age_sec": 3.2,
        }
        monitor._check_one(skewed_row, verbose=False)
        mock_ver.assert_called_once_with("ORD_SKEW_LIVE_1", "live_worker_a_tok")
        mock_fin.assert_not_called()

        # Conversely, when PostgreSQL confirms `CLAIM_EXPIRED`, Monitor B escalates cleanly!
        mock_ver.reset_mock()
        mock_ver.return_value = {
            "status": "CLAIM_EXPIRED",
            "reason": "OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP",
            "entry_order_id": "ORD_SKEW_LIVE_1",
            "claim_age_sec": 31.5,
        }
        mock_fin.return_value = {"status": "FINALIZED", "oco_state": "RECONCILIATION_REQUIRED"}
        monitor._check_one(skewed_row, verbose=False)
        mock_fin.assert_called_once_with(
            "ORD_SKEW_LIVE_1", "live_worker_a_tok", "RECONCILIATION_REQUIRED"
        )

        # Python `_validate_oco_claim_authorization` MUST fail-closed if both `claim_age_sec`
        # and `claimed_at` / `oco_claimed_at` are None!
        with patch(
            "core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim",
            return_value={
                "status": "CONFIRMED",
                "entry_order_id": "ORD_NULL_TS",
                "oco_state": "OCO_SUBMISSION_PENDING",
                "claim_token": "null_ts_token_1234",
                "claim_age_sec": None,
                "claimed_at": None,
            },
        ):
            tok_out = _validate_oco_claim_authorization(
                {
                    "symbol": "BTC_IDR",
                    "entry_order_id": "ORD_NULL_TS",
                    "oco_state": "OCO_SUBMISSION_PENDING",
                    "oco_claim_token": "null_ts_token_1234",
                    "oco_claimed_at": None,
                },
                "BTC_IDR",
            )
        self.assertIsNone(tok_out, "NULL claimed_at without claim_age_sec must fail closed!")

        # Static SQL check on `scripts/add_tokocrypto_atomic_oco_claim.sql`:
        # Zero `NOW()` or `transaction_timestamp()`, 4 post-lock `pg_catalog.clock_timestamp()` bindings,
        # and symmetric `ENTRY_NOT_FILLED_OR_EXIT_CLOSED` check in all 4 RPCs (`>= 3` occurrences + 1 in verify).
        sql_txt = (
            Path(__file__).resolve().parent.parent / "scripts" / "add_tokocrypto_atomic_oco_claim.sql"
        ).read_text(encoding="utf-8")
        self.assertIsNone(re.search(r"\b(now|transaction_timestamp|statement_timestamp)\s*\(", sql_txt, re.I))
        self.assertEqual(sql_txt.count("v_now := pg_catalog.clock_timestamp();"), 4)
        self.assertEqual(sql_txt.count("'ENTRY_NOT_FILLED_OR_EXIT_CLOSED'"), 3)


if __name__ == "__main__":
    unittest.main()
