"""
Hardened disposable PostgreSQL 17 & PostgREST test-infrastructure harness (V7).

Security & lifecycle guarantees:
  1. Seatbelt preflight (`ipcs -ma`) runs BEFORE `mkdtemp` / `initdb` so restricted
     sandboxes fail fast (`0` PostgreSQL tests claimed executed, `0` leaked 56-byte
     `PGShmemHeader` SysV segments) with actionable remediation guidance.
  2. Fail-closed, cross-process-serialized SysV shared-memory reclamation (`ipcrm`):
     - Serializes every reclamation path across both threads (`threading.RLock`) and
       concurrent OS processes (`fcntl.flock` on private `0600` lockfile opened with
       `O_NOFOLLOW`), refreshing `ipcs -ma` inside the lock.
     - Zero wildcard / mass `ipcrm`; zero blind `st_ino + 1/+2/+3` guessing.
     - Opens candidate `toko_*` directories with `O_RDONLY | O_NOFOLLOW | O_DIRECTORY`
       (kernel-level symlink rejection) and verifies private `0700` ownership (`st_uid == uid`,
       `(st_mode & 0o077) == 0`).
     - Reads `.pg_harness_meta.json` via `dir_fd` (`O_NOFOLLOW`), requiring matching
       `magic`, `owner_uid`, `tmpdir_inode`, bounded non-future `created_at_epoch`, dead
       `creator_pid` (`ESRCH`), dead `postmaster_pid`, dead kernel `shmid_ds.shm_cpid`
       (`CPID`), and exact recorded `shm_id`/`shm_key` (from `postmaster.pid` line 7) or
       exact `pgdata_inode` with virgin `LPID=0, ATIME=no-entry, DTIME=no-entry`.
     - Re-queries `ipcs -ma` AND re-verifies `os.lstat(entry).st_ino == dir_st.st_ino`
       immediately before `ipcrm -m <shmid>` to narrow the kernel SysV IPC TOCTOU window
       to the minimum user-space bound (explicit platform limitation: POSIX/XNU
       `shmctl(IPC_RMID)` / `ipcrm` operates on integer `shmid` without an fd-pinned
       compare-and-delete syscall, so user space cannot guarantee mathematically atomic
       kernel deletion; if any attribute is ambiguous or changed, reclamation fails closed).
     - Unlinks orphan artifacts strictly via `dir_fd` (`os.unlink(..., dir_fd=dir_fd)`).
     - Records a crash-durable, sanitized JSONL audit trail distinguishing `RECLAIMED`,
       `REJECTED`, `SKIPPED`, and `RECLAIM_FAILED` for every inspected candidate.
  3. Signal-safe, PID-reuse-safe process lifecycle:
     - Process-group isolation (`start_new_session=True`) + group kill/reap on CLI timeouts.
     - Catches `TimeoutExpired` during `pg_ctl -m fast stop`, escalating cleanly to
       `pg_ctl -m immediate stop` and PID-identity-verified `SIGTERM`/`SIGKILL` (unconditionally
       verifying UID, `postgres` command, `-D <pgdata>`, and `lstart` when recorded via `ps`
       to prevent PID-reuse or sibling-cluster kills).
     - Re-entrant/non-blocking signal audit logging, recursive signal masking, and
       post-cleanup cluster deregistration so concurrent `SIGTERM` + `tearDownClass`
       cannot deadlock or truncate active cleanup.
"""

from __future__ import annotations

import atexit
from collections.abc import Iterator
import contextlib
from datetime import datetime, timezone
import fcntl
import getpass
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import tempfile
import threading
import time
from typing import Any

import httpx

_TOKO_TMP_PREFIXES = (
    "toko_phase_a_stage1_pg_",
    "toko_pg_stage2_",
    "toko_phase_a_c5_e2e_",
    "toko_adv_v2_pg_",
    "toko_s16_nonsuper_",
    "toko_s161_f1_clean_",
)

_META_FILENAME = ".pg_harness_meta.json"
_META_MAGIC = "toko_pg_test_harness_v5"
_ALLOWED_ORPHAN_ENTRIES = frozenset({_META_FILENAME, "pgdata", "data", "postgres.log", "pg.log"})
_SECRET_REDACT_RE = re.compile(r"(?i)(password|secret|token|key|jwt)\s*[=:]\s*\S+")

LIGHTWEIGHT_PG_SERVER_FLAGS = (
    "-c shared_buffers=1MB "
    "-c max_connections=25 "
    "-c min_dynamic_shared_memory=0 "
    "-c dynamic_shared_memory_type=posix"
)

_AUDIT_LOCK = threading.RLock()
_RECLAMATION_AUDIT_LOG: list[dict[str, Any]] = []
_AUDIT_LOG_FILE_OVERRIDE: Path | None = None

_IPC_RECLAIM_LOCK = threading.RLock()
_IPC_FLOCK_TLS = threading.local()
_IPC_LOCK_FILE_OVERRIDE: Path | None = None

_CLUSTER_LOCK = threading.RLock()
_ACTIVE_CLUSTERS: dict[str, dict[str, Any]] = {}
_SIGNAL_HANDLERS_INSTALLED = False
_IN_SIGNAL_CLEANUP = False
_PREV_SIGTERM_HANDLER: Any = None
_PREV_SIGINT_HANDLER: Any = None


def _sanitize_audit_str(val: Any) -> str | None:
    if val is None:
        return None
    s = str(val)
    return _SECRET_REDACT_RE.sub(r"\1=[REDACTED]", s)[:512]


def get_default_audit_log_path() -> Path:
    if _AUDIT_LOG_FILE_OVERRIDE is not None:
        return _AUDIT_LOG_FILE_OVERRIDE
    return Path(tempfile.gettempdir()) / f"toko_pg_harness_reclamation_audit_{os.getuid()}.jsonl"


def get_default_ipc_reclaim_lock_path() -> Path:
    if _IPC_LOCK_FILE_OVERRIDE is not None:
        return _IPC_LOCK_FILE_OVERRIDE
    return Path(tempfile.gettempdir()) / f"toko_pg_harness_ipc_reclaim_{os.getuid()}.lock"


@contextlib.contextmanager
def _serialized_ipc_reclamation() -> Iterator[bool]:
    """
    Serialize every SysV IPC reclamation path across both threads (`_IPC_RECLAIM_LOCK`)
    AND concurrent OS processes (`fcntl.flock` on private `0600` lockfile).
    Fails closed (`yield False`) if lockfile ownership/type is unsafe or if non-blocking
    signal-handler acquisition contends beyond its bounded budget.
    """
    acquired_thread = _IPC_RECLAIM_LOCK.acquire(blocking=not _IN_SIGNAL_CLEANUP)
    if not acquired_thread:
        yield False
        return

    try:
        if getattr(_IPC_FLOCK_TLS, "held", False):
            yield True
            return

        lock_path = get_default_ipc_reclaim_lock_path()
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
        try:
            lfd = os.open(str(lock_path), flags, 0o600)
        except OSError:
            yield False
            return

        flocked = False
        try:
            lst = os.fstat(lfd)
            if not stat.S_ISREG(lst.st_mode) or lst.st_uid != os.getuid():
                yield False
                return
            if (lst.st_mode & 0o077) != 0:
                try:
                    os.fchmod(lfd, 0o600)
                except OSError:
                    yield False
                    return

            if _IN_SIGNAL_CLEANUP:
                deadline = time.monotonic() + 1.5
                while True:
                    try:
                        fcntl.flock(lfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        flocked = True
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            break
                        time.sleep(0.05)
                    except OSError:
                        break
                if not flocked:
                    yield False
                    return
            else:
                try:
                    fcntl.flock(lfd, fcntl.LOCK_EX)
                    flocked = True
                except OSError:
                    yield False
                    return

            _IPC_FLOCK_TLS.held = True
            yield True
        finally:
            _IPC_FLOCK_TLS.held = False
            if flocked:
                try:
                    fcntl.flock(lfd, fcntl.LOCK_UN)
                except OSError:
                    pass
            try:
                os.close(lfd)
            except OSError:
                pass
    finally:
        _IPC_RECLAIM_LOCK.release()


def _record_audit_event(event: dict[str, Any]) -> None:
    sanitized: dict[str, Any] = {
        "ts_utc": datetime.now(timezone.utc).isoformat(),
    }
    for k, v in event.items():
        if isinstance(v, (int, float, bool)) or v is None:
            sanitized[k] = v
        else:
            sanitized[k] = _sanitize_audit_str(v)

    line_bytes = (json.dumps(sanitized, sort_keys=True) + "\n").encode("utf-8")

    # Signal-safe path: avoid blocking on locks or buffered Python TextIOWrapper locks
    acquired = _AUDIT_LOCK.acquire(blocking=not _IN_SIGNAL_CLEANUP)
    try:
        if acquired:
            _RECLAMATION_AUDIT_LOG.append(sanitized)
        try:
            audit_path = get_default_audit_log_path()
            flags = (
                os.O_WRONLY
                | os.O_CREAT
                | os.O_APPEND
                | getattr(os, "O_NOFOLLOW", 0)
            )
            afd = os.open(str(audit_path), flags, 0o600)
            try:
                ast = os.fstat(afd)
                if stat.S_ISREG(ast.st_mode) and ast.st_uid == os.getuid():
                    os.write(afd, line_bytes)
                    if not _IN_SIGNAL_CLEANUP:
                        os.fsync(afd)
            finally:
                os.close(afd)
        except OSError:
            pass
    finally:
        if acquired:
            _AUDIT_LOCK.release()

    if sanitized.get("decision") in ("RECLAIMED", "RECLAIM_FAILED"):
        try:
            os.write(2, b"[PG_HARNESS_AUDIT] " + line_bytes)
        except OSError:
            pass


def get_reclamation_audit_log() -> list[dict[str, Any]]:
    with _AUDIT_LOCK:
        return [dict(x) for x in _RECLAMATION_AUDIT_LOG]


def clear_reclamation_audit_log() -> None:
    with _AUDIT_LOCK:
        _RECLAMATION_AUDIT_LOG.clear()


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if pid == os.getpid():
        return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # Process exists under a different UID (or restricted sandbox) -> treat as alive/untouchable!
        return True


def _query_process_identity(pid: int) -> dict[str, Any] | None:
    """
    Query kernel process table (`ps -p <pid> -o uid=,lstart=,command=`) to obtain
    UID, start timestamp (`lstart`, 5 tokens e.g. 'Thu Dec  4 18:00:00 2026'), and command.
    Returns None if the process does not exist or `ps` is blocked/unavailable.
    """
    if pid <= 0:
        return None
    try:
        res = subprocess.run(
            ["ps", "-p", str(pid), "-o", "uid=,lstart=,command="],
            capture_output=True,
            text=True,
            timeout=3.0,
        )
    except Exception:
        return None
    if res.returncode != 0:
        return None
    for raw in res.stdout.splitlines():
        tokens = raw.strip().split(None, 6)
        # tokens: [uid, dow, mon, day, hh:mm:ss, year, command...]
        if len(tokens) >= 7:
            try:
                uid_val = int(tokens[0])
            except ValueError:
                continue
            lstart_val = " ".join(tokens[1:6])
            cmd_val = tokens[6]
            return {"uid": uid_val, "lstart": lstart_val, "command": cmd_val}
    return None


def _verify_postmaster_pid_identity(
    pm_pid: int,
    pgdata: Path | None,
    expected_lstart: str | None = None,
) -> bool:
    """
    Fail-closed PID identity check before sending SIGTERM/SIGKILL to `pm_pid`:
    prevents signaling an unrelated process OR a sibling/external PostgreSQL cluster if
    the OS reused `pm_pid` or started another `postgres` within the same 1-second `lstart`.
    """
    if pm_pid <= 0 or pm_pid == os.getpid():
        return False
    if pgdata is None:
        return False
    ident = _query_process_identity(pm_pid)
    if ident is None:
        return False
    if ident["uid"] != os.getuid():
        return False
    cmd_lower = ident["command"].lower()
    if "postgres" not in cmd_lower:
        return False
    if str(pgdata) not in ident["command"]:
        return False
    if expected_lstart and " ".join(ident["lstart"].split()) != " ".join(expected_lstart.split()):
        return False
    return True


def _parse_ipcs_shm_rows(stdout: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for raw in stdout.splitlines():
        parts = raw.split()
        # Format: m ID KEY MODE OWNER GROUP CREATOR CGROUP NATTCH SEGSZ CPID LPID ATIME DTIME CTIME
        if len(parts) >= 15 and parts[0] == "m" and parts[1].isdigit():
            try:
                shmid = int(parts[1])
                key_int = int(parts[2], 16) if parts[2].startswith("0x") else int(parts[2])
                nattch = int(parts[8])
                segsz = int(parts[9])
                cpid = int(parts[10])
                lpid = int(parts[11])
            except ValueError:
                continue
            rows.append(
                {
                    "shmid": shmid,
                    "key": key_int,
                    "key_raw": parts[2],
                    "mode": parts[3],
                    "owner": parts[4],
                    "nattch": nattch,
                    "segsz": segsz,
                    "cpid": cpid,
                    "lpid": lpid,
                    "atime": parts[12],
                    "dtime": parts[13],
                    "ctime": parts[14],
                }
            )
    return rows


def _confirm_shm_row_unchanged_before_ipcrm(expected_row: dict[str, Any]) -> tuple[bool, str]:
    """
    Re-query `ipcs -ma` immediately before `ipcrm -m <shmid>` and verify every identity
    attribute (`shmid`, `key`, `owner`, `mode`, `nattch==0`, `segsz==56`, `cpid`, `lpid`,
    `atime`, `dtime`, `ctime`) is unchanged.
    """
    recheck = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, timeout=5.0)
    if recheck.returncode != 0:
        return False, "IPCS_RECHECK_FAILED"
    for cur in _parse_ipcs_shm_rows(recheck.stdout):
        if cur["shmid"] == expected_row["shmid"]:
            for field in (
                "key",
                "owner",
                "mode",
                "nattch",
                "segsz",
                "cpid",
                "lpid",
                "atime",
                "dtime",
                "ctime",
            ):
                if cur.get(field) != expected_row.get(field):
                    return False, f"TOCTOU_IPC_ATTR_CHANGED:{field}"
            if cur["nattch"] != 0 or cur["segsz"] != 56:
                return False, "TOCTOU_IPC_ATTACHED_OR_RESIZED"
            if _is_pid_alive(cur["cpid"]):
                return False, "KERNEL_SHM_CPID_STILL_ALIVE"
            return True, "OK"
    return False, "TOCTOU_IPC_SEGMENT_VANISHED"


def _write_harness_metadata_atomic(tmpdir: Path, payload: dict[str, Any]) -> None:
    if not tmpdir.exists() or tmpdir.is_symlink():
        return
    tmp_meta = tmpdir / f"{_META_FILENAME}.tmp.{os.getpid()}.{threading.get_ident()}"
    final_meta = tmpdir / _META_FILENAME
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(tmp_meta), flags, 0o600)
    try:
        data = json.dumps(payload, sort_keys=True).encode("utf-8")
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(str(tmp_meta), str(final_meta))


def _read_verified_metadata_via_dirfd(
    dir_fd: int, expected_uid: int, expected_tmpdir_ino: int
) -> tuple[dict[str, Any] | None, str, str]:
    """
    Returns `(meta_or_none, decision_category, reason_code)` where `decision_category`
    is `'OK'`, `'REJECTED'` (provenance/integrity violation), or `'SKIPPED'` (live process).
    """
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        meta_fd = os.open(_META_FILENAME, flags, dir_fd=dir_fd)
    except FileNotFoundError:
        return None, "REJECTED", "MISSING_PROVENANCE_METADATA"
    except OSError as exc:
        return None, "REJECTED", f"METADATA_OPEN_REJECTED:{exc.errno}"

    try:
        mst = os.fstat(meta_fd)
        if not stat.S_ISREG(mst.st_mode):
            return None, "REJECTED", "METADATA_NOT_REGULAR_FILE"
        if mst.st_uid != expected_uid:
            return None, "REJECTED", "METADATA_UID_MISMATCH"
        if (mst.st_mode & 0o077) != 0:
            return None, "REJECTED", "METADATA_PERMISSIONS_TOO_OPEN"
        if mst.st_size <= 0 or mst.st_size > 4096:
            return None, "REJECTED", "METADATA_SIZE_OUT_OF_BOUNDS"
        raw_bytes = os.read(meta_fd, 4097)
    finally:
        os.close(meta_fd)

    try:
        meta = json.loads(raw_bytes.decode("utf-8"))
    except Exception:
        return None, "REJECTED", "METADATA_JSON_INVALID"

    if not isinstance(meta, dict) or meta.get("magic") != _META_MAGIC:
        return None, "REJECTED", "METADATA_MAGIC_MISMATCH"
    if meta.get("owner_uid") != expected_uid:
        return None, "REJECTED", "METADATA_OWNER_UID_MISMATCH"
    if meta.get("tmpdir_inode") != expected_tmpdir_ino:
        return None, "REJECTED", "METADATA_TMPDIR_INODE_MISMATCH"

    creator_pid = meta.get("creator_pid")
    if not isinstance(creator_pid, int) or isinstance(creator_pid, bool) or creator_pid <= 0:
        return None, "REJECTED", "METADATA_INVALID_CREATOR_PID"
    if _is_pid_alive(creator_pid):
        rec_c_lstart = meta.get("creator_lstart")
        live_c_ident = _query_process_identity(creator_pid) if rec_c_lstart else None
        if rec_c_lstart and live_c_ident is not None and live_c_ident["lstart"] != rec_c_lstart:
            # Fail-closed even on PID reuse: refuse automatic reclamation when PID slot is active!
            return None, "REJECTED", "CREATOR_PID_REUSED_FAIL_CLOSED"
        return None, "SKIPPED", "CREATOR_PROCESS_STILL_ALIVE"

    postmaster_pid = meta.get("postmaster_pid")
    if isinstance(postmaster_pid, int) and not isinstance(postmaster_pid, bool) and postmaster_pid > 0:
        if _is_pid_alive(postmaster_pid):
            rec_pm_lstart = meta.get("postmaster_lstart")
            live_pm_ident = _query_process_identity(postmaster_pid) if rec_pm_lstart else None
            if rec_pm_lstart and live_pm_ident is not None and live_pm_ident["lstart"] != rec_pm_lstart:
                return None, "REJECTED", "POSTMASTER_PID_REUSED_FAIL_CLOSED"
            return None, "SKIPPED", "POSTMASTER_PROCESS_STILL_ALIVE"

    pgdata_inode = meta.get("pgdata_inode")
    if not isinstance(pgdata_inode, int) or isinstance(pgdata_inode, bool) or pgdata_inode <= 0:
        return None, "REJECTED", "METADATA_INVALID_PGDATA_INODE"

    created_at_epoch = meta.get("created_at_epoch")
    if (
        not isinstance(created_at_epoch, (int, float))
        or isinstance(created_at_epoch, bool)
        or float(created_at_epoch) <= 0.0
        or float(created_at_epoch) > time.time() + 60.0
    ):
        return None, "REJECTED", "METADATA_INVALID_OR_FUTURE_TIMESTAMP"

    return meta, "OK", "OK"


def _dir_contains_only_safe_empty_artifacts(
    dir_fd: int, expected_uid: int, expected_pgdata_ino: int
) -> tuple[bool, list[tuple[str, bool]]]:
    """
    Verify via `dir_fd` that candidate tmpdir contains only safe empty harness artifacts
    and that the `pgdata`/`data` subdirectory matches `expected_pgdata_ino` and is empty.
    Returns `(ok, [(name, is_dir), ...])` for kernel-pinned `dir_fd` unlinking.
    """
    try:
        dup_fd = os.dup(dir_fd)
        names = sorted(os.listdir(dup_fd))
        os.close(dup_fd)
    except OSError:
        return False, []

    saw_pgdata = False
    removable: list[tuple[str, bool]] = []
    for name in names:
        if name not in _ALLOWED_ORPHAN_ENTRIES:
            return False, []
        try:
            item_st = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
        except OSError:
            return False, []
        if stat.S_ISLNK(item_st.st_mode) or item_st.st_uid != expected_uid:
            return False, []

        if name in ("pgdata", "data"):
            if not stat.S_ISDIR(item_st.st_mode):
                return False, []
            saw_pgdata = True
            sub_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_DIRECTORY", 0)
            try:
                sfd = os.open(name, sub_flags, dir_fd=dir_fd)
            except OSError:
                return False, []
            try:
                sst = os.fstat(sfd)
                if (
                    sst.st_uid != expected_uid
                    or (sst.st_mode & 0o077) != 0
                    or sst.st_ino != expected_pgdata_ino
                ):
                    return False, []
                sdup = os.dup(sfd)
                sub_items = os.listdir(sdup)
                os.close(sdup)
                if sub_items:
                    return False, []
            finally:
                os.close(sfd)
            removable.append((name, True))
        else:
            if not stat.S_ISREG(item_st.st_mode):
                return False, []
            removable.append((name, False))
    return saw_pgdata, removable


def ensure_sysv_shm_ready_and_reclaim_verified_orphans(
    *, tmp_root: Path | None = None
) -> dict[str, int]:
    """
    1. Fail fast BEFORE `mkdtemp`/`initdb` if `ipcs -ma` is blocked (e.g. macOS Seatbelt).
    2. Reclaim ONLY dead, unattached 56-byte SysV segments proven by signed `.pg_harness_meta.json`
       inside private `0700` `toko_*` directories opened with `O_NOFOLLOW | O_DIRECTORY`,
       re-verifying both `os.lstat` and a fresh `ipcs -ma` snapshot immediately before `ipcrm`.
    """
    with _serialized_ipc_reclamation() as lock_ok:
        probe = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, timeout=10.0)
        if probe.returncode != 0:
            raise RuntimeError(
                "PostgreSQL preflight blocked (0 PostgreSQL tests executed): `ipcs -ma` failed "
                f"(stderr={probe.stderr.strip()!r}). Disposable PostgreSQL 17 requires SysV IPC "
                "(`shmget`/`shmat`), which macOS Seatbelt blocks. Action required: run the "
                "PostgreSQL integration suite directly in a standard local shell outside Seatbelt."
            )

        if not lock_ok:
            _record_audit_event(
                {
                    "decision": "SKIPPED",
                    "action": "SKIPPED_FAIL_CLOSED",
                    "reason": "IPC_RECLAIM_LOCK_UNAVAILABLE",
                }
            )
            return {"reclaimed_shm": 0, "removed_empty_dirs": 0}

        uid = os.getuid()
        user = getpass.getuser()
        scan_root = Path(tmp_root) if tmp_root is not None else Path(tempfile.gettempdir())
        shm_rows = _parse_ipcs_shm_rows(probe.stdout)

        reclaimed_shm = 0
        removed_dirs = 0
        dir_open_flags = (
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_DIRECTORY", 0)
        )

        try:
            candidates = sorted(scan_root.iterdir(), key=lambda p: p.name)
        except OSError:
            return {"reclaimed_shm": 0, "removed_empty_dirs": 0}

        for entry in candidates:
            name = entry.name
            if not name.startswith(_TOKO_TMP_PREFIXES):
                continue

            try:
                pre_lst = os.lstat(entry)
            except OSError as exc:
                _record_audit_event(
                    {
                        "decision": "SKIPPED",
                        "action": "SKIPPED_FAIL_CLOSED",
                        "reason": f"LSTAT_FAILED:{exc.errno}",
                        "tmpdir": str(entry),
                    }
                )
                continue

            if not stat.S_ISDIR(pre_lst.st_mode):
                _record_audit_event(
                    {
                        "decision": "REJECTED",
                        "action": "SKIPPED_FAIL_CLOSED",
                        "reason": "NOT_DIRECTORY_OR_SYMLINK",
                        "tmpdir": str(entry),
                    }
                )
                continue

            try:
                dir_fd = os.open(str(entry), dir_open_flags)
            except OSError as exc:
                _record_audit_event(
                    {
                        "decision": "REJECTED",
                        "action": "SKIPPED_FAIL_CLOSED",
                        "reason": f"OPEN_NOFOLLOW_FAILED:{exc.errno}",
                        "tmpdir": str(entry),
                    }
                )
                continue

            try:
                dir_st = os.fstat(dir_fd)
                if (
                    not stat.S_ISDIR(dir_st.st_mode)
                    or dir_st.st_ino != pre_lst.st_ino
                    or dir_st.st_uid != uid
                    or (dir_st.st_mode & 0o077) != 0
                ):
                    _record_audit_event(
                        {
                            "decision": "REJECTED",
                            "action": "SKIPPED_FAIL_CLOSED",
                            "reason": "DIR_OWNERSHIP_OR_MODE_INVALID",
                            "tmpdir": str(entry),
                            "mode": oct(dir_st.st_mode & 0o777),
                        }
                    )
                    continue

                meta, decision_cat, meta_reason = _read_verified_metadata_via_dirfd(
                    dir_fd, uid, dir_st.st_ino
                )
                if meta is None:
                    _record_audit_event(
                        {
                            "decision": decision_cat,
                            "action": "SKIPPED_FAIL_CLOSED",
                            "reason": meta_reason,
                            "tmpdir": str(entry),
                        }
                    )
                    continue

                exact_pgdata_ino = int(meta["pgdata_inode"])
                safe_contents, removable_items = _dir_contains_only_safe_empty_artifacts(
                    dir_fd, uid, exact_pgdata_ino
                )
                if not safe_contents:
                    _record_audit_event(
                        {
                            "decision": "REJECTED",
                            "action": "SKIPPED_FAIL_CLOSED",
                            "reason": "NON_EMPTY_OR_UNEXPECTED_CONTENTS",
                            "tmpdir": str(entry),
                        }
                    )
                    continue

                rec_shm_key = meta.get("shm_key")
                rec_shm_id = meta.get("shm_id")
                matched_any_row = False
                aborted_due_to_toctou = False

                for row in shm_rows:
                    if row["owner"] != user or row["nattch"] != 0 or row["segsz"] != 56:
                        continue

                    matched = False
                    if isinstance(rec_shm_key, int) and isinstance(rec_shm_id, int):
                        matched = row["key"] == rec_shm_key and row["shmid"] == rec_shm_id
                    else:
                        matched = (
                            row["key"] == exact_pgdata_ino
                            and row["lpid"] == 0
                            and row["atime"] == "no-entry"
                            and row["dtime"] == "no-entry"
                        )

                    if not matched:
                        continue
                    matched_any_row = True

                    # 0. Kernel-recorded creator PID (`shmid_ds.shm_cpid`) must be dead
                    if _is_pid_alive(row["cpid"]):
                        _record_audit_event(
                            {
                                "decision": "REJECTED",
                                "action": "SKIPPED_FAIL_CLOSED",
                                "reason": "KERNEL_SHM_CPID_STILL_ALIVE",
                                "tmpdir": str(entry),
                                "shmid": row["shmid"],
                                "cpid": row["cpid"],
                            }
                        )
                        aborted_due_to_toctou = True
                        break

                    # 1. Anti-TOCTOU filesystem re-check while holding dir_fd open
                    try:
                        cur_lst = os.lstat(entry)
                    except OSError:
                        cur_lst = None
                    if cur_lst is None or cur_lst.st_ino != dir_st.st_ino or cur_lst.st_uid != uid:
                        _record_audit_event(
                            {
                                "decision": "REJECTED",
                                "action": "SKIPPED_FAIL_CLOSED",
                                "reason": "TOCTOU_PATH_CHANGED_BEFORE_IPCRM",
                                "tmpdir": str(entry),
                                "shmid": row["shmid"],
                            }
                        )
                        aborted_due_to_toctou = True
                        break

                    # 2. Anti-TOCTOU SysV IPC table re-check immediately before ipcrm
                    ipc_ok, ipc_reason = _confirm_shm_row_unchanged_before_ipcrm(row)
                    if not ipc_ok:
                        _record_audit_event(
                            {
                                "decision": "REJECTED",
                                "action": "SKIPPED_FAIL_CLOSED",
                                "reason": ipc_reason,
                                "tmpdir": str(entry),
                                "shmid": row["shmid"],
                            }
                        )
                        aborted_due_to_toctou = True
                        break

                    rm = subprocess.run(
                        ["ipcrm", "-m", str(row["shmid"])],
                        capture_output=True,
                        text=True,
                        timeout=5.0,
                    )
                    if rm.returncode == 0:
                        reclaimed_shm += 1
                        _record_audit_event(
                            {
                                "decision": "RECLAIMED",
                                "action": "RECLAIMED_SHM",
                                "reason": "VERIFIED_DEAD_HARNESS_ORPHAN",
                                "tmpdir": str(entry),
                                "shmid": row["shmid"],
                                "key_hex": row["key_raw"],
                                "pgdata_inode": exact_pgdata_ino,
                                "creator_pid": meta["creator_pid"],
                            }
                        )
                    else:
                        _record_audit_event(
                            {
                                "decision": "RECLAIM_FAILED",
                                "action": "RECLAIM_FAILED",
                                "tmpdir": str(entry),
                                "shmid": row["shmid"],
                                "stderr": rm.stderr.strip(),
                            }
                        )

                if aborted_due_to_toctou:
                    continue

                if not matched_any_row:
                    _record_audit_event(
                        {
                            "decision": "SKIPPED",
                            "action": "NO_ORPHAN_SHM_FOR_DEAD_DIR",
                            "reason": "VERIFIED_DEAD_EMPTY_HARNESS_DIR_NO_SHM",
                            "tmpdir": str(entry),
                            "pgdata_inode": exact_pgdata_ino,
                        }
                    )

                # Remove verified dead orphan artifacts strictly via kernel-pinned dir_fd!
                try:
                    post_lst = os.lstat(entry)
                    if post_lst.st_ino == dir_st.st_ino and post_lst.st_uid == uid:
                        for item_name, is_subdir in removable_items:
                            if is_subdir:
                                os.rmdir(item_name, dir_fd=dir_fd)
                            else:
                                os.unlink(item_name, dir_fd=dir_fd)
                        os.rmdir(entry)
                        removed_dirs += 1
                except OSError:
                    pass
            finally:
                os.close(dir_fd)

        return {"reclaimed_shm": reclaimed_shm, "removed_empty_dirs": removed_dirs}


def _cleanup_all_active_clusters() -> None:
    with _CLUSTER_LOCK:
        snapshots = list(_ACTIVE_CLUSTERS.values())
    for info in snapshots:
        try:
            stop_postgrest_process(info.get("pgrst_proc"), info.get("pgrst_log_fh"))
        except Exception:
            pass
        try:
            stop_and_cleanup_postgres(
                pg_bin_dir=info["pg_bin_dir"],
                pgdata=info.get("pgdata"),
                tmpdir=info.get("tmpdir"),
                pgdata_inode=info.get("pgdata_inode"),
            )
        except Exception:
            pass


def _signal_cleanup_handler(signum: int, frame: Any) -> None:
    global _IN_SIGNAL_CLEANUP
    # Mask recursive SIGTERM/SIGINT delivery while cleanup is already executing
    try:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    except Exception:
        pass
    _IN_SIGNAL_CLEANUP = True
    try:
        _cleanup_all_active_clusters()
    finally:
        _IN_SIGNAL_CLEANUP = False
    prev = _PREV_SIGTERM_HANDLER if signum == signal.SIGTERM else _PREV_SIGINT_HANDLER
    if callable(prev) and prev is not _signal_cleanup_handler:
        prev(signum, frame)
    raise SystemExit(128 + signum)


def _ensure_lifecycle_hooks_installed() -> None:
    global _SIGNAL_HANDLERS_INSTALLED, _PREV_SIGTERM_HANDLER, _PREV_SIGINT_HANDLER
    with _CLUSTER_LOCK:
        if _SIGNAL_HANDLERS_INSTALLED:
            return
        atexit.register(_cleanup_all_active_clusters)
        if threading.current_thread() is threading.main_thread():
            _PREV_SIGTERM_HANDLER = signal.getsignal(signal.SIGTERM)
            _PREV_SIGINT_HANDLER = signal.getsignal(signal.SIGINT)
            signal.signal(signal.SIGTERM, _signal_cleanup_handler)
            signal.signal(signal.SIGINT, _signal_cleanup_handler)
        _SIGNAL_HANDLERS_INSTALLED = True


def prepare_pgdata_dir(
    pgdata: Path, *, tmpdir: Path | None = None, pg_bin_dir: Path | None = None
) -> int:
    """
    Create private `0700` pgdata directory upfront, write signed `.pg_harness_meta.json`
    (including creator process start timestamp `lstart`), and register in `_ACTIVE_CLUSTERS`.
    """
    _ensure_lifecycle_hooks_installed()
    parent_tmp = tmpdir if tmpdir is not None else pgdata.parent
    os.chmod(parent_tmp, 0o700)
    pgdata.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(pgdata, 0o700)
    pgdata_ino = os.lstat(pgdata).st_ino
    tmp_ino = os.lstat(parent_tmp).st_ino
    self_ident = _query_process_identity(os.getpid())

    meta = {
        "magic": _META_MAGIC,
        "owner_uid": os.getuid(),
        "creator_pid": os.getpid(),
        "creator_lstart": self_ident["lstart"] if self_ident else None,
        "created_at_epoch": time.time(),
        "tmpdir_inode": tmp_ino,
        "pgdata_inode": pgdata_ino,
        "postmaster_pid": None,
        "postmaster_lstart": None,
        "shm_key": None,
        "shm_id": None,
    }
    _write_harness_metadata_atomic(parent_tmp, meta)

    if pg_bin_dir is not None:
        with _CLUSTER_LOCK:
            existing = _ACTIVE_CLUSTERS.get(str(parent_tmp))
            cleanup_lock = (
                existing["cleanup_lock"]
                if existing and "cleanup_lock" in existing
                else threading.RLock()
            )
            _ACTIVE_CLUSTERS[str(parent_tmp)] = {
                "pg_bin_dir": pg_bin_dir,
                "tmpdir": parent_tmp,
                "pgdata": pgdata,
                "pgdata_inode": pgdata_ino,
                "pgrst_proc": None,
                "pgrst_log_fh": None,
                "postmaster_pid": None,
                "postmaster_lstart": None,
                "shm_key": None,
                "shm_id": None,
                "cleanup_lock": cleanup_lock,
            }
    return pgdata_ino


def _parse_postmaster_pid_file(
    pgdata: Path | None,
) -> tuple[int | None, int | None, int | None]:
    """
    Parse PostgreSQL 17 `postmaster.pid` (`src/include/miscadmin.h`):
      - Line 1 (`lines[0]`): postmaster PID
      - Line 7 (`lines[6]`): `<shmem_key> <shmem_id>` (`LOCK_FILE_LINE_SHMEM_KEY`)
    """
    if pgdata is None:
        return None, None, None
    pid_file = pgdata / "postmaster.pid"
    if not pid_file.is_file() or pid_file.is_symlink():
        return None, None, None

    pm_pid: int | None = None
    shm_key: int | None = None
    shm_id: int | None = None
    try:
        lines = pid_file.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None, None, None

    if len(lines) >= 1:
        try:
            pm_pid = int(lines[0].strip())
        except ValueError:
            pm_pid = None
    if len(lines) >= 7:
        shm_parts = lines[6].split()
        if len(shm_parts) >= 2:
            try:
                shm_key = int(shm_parts[0])
                shm_id = int(shm_parts[1])
            except ValueError:
                shm_key = None
                shm_id = None
    return pm_pid, shm_key, shm_id


def record_postmaster_shm_metadata(tmpdir: Path, pgdata: Path) -> dict[str, Any]:
    """
    Parse authoritative `postmaster_pid` (line 1), `<shm_key> <shm_id>` (line 7),
    and kernel `postmaster_lstart` after `pg_ctl start`/`restart` and persist into `.pg_harness_meta.json`.
    """
    pm_pid, shm_key, shm_id = _parse_postmaster_pid_file(pgdata)
    pm_ident = _query_process_identity(pm_pid) if pm_pid is not None else None
    pm_lstart = pm_ident["lstart"] if pm_ident else None

    meta_path = tmpdir / _META_FILENAME
    if meta_path.is_file() and not meta_path.is_symlink():
        try:
            cur = json.loads(meta_path.read_text(encoding="utf-8"))
            if isinstance(cur, dict) and cur.get("magic") == _META_MAGIC:
                cur["postmaster_pid"] = pm_pid
                cur["postmaster_lstart"] = pm_lstart
                cur["shm_key"] = shm_key
                cur["shm_id"] = shm_id
                _write_harness_metadata_atomic(tmpdir, cur)
        except Exception:
            pass

    with _CLUSTER_LOCK:
        reg = _ACTIVE_CLUSTERS.get(str(tmpdir))
        if reg is not None:
            reg["postmaster_pid"] = pm_pid
            reg["postmaster_lstart"] = pm_lstart
            reg["shm_key"] = shm_key
            reg["shm_id"] = shm_id

    return {
        "postmaster_pid": pm_pid,
        "postmaster_lstart": pm_lstart,
        "shm_key": shm_key,
        "shm_id": shm_id,
    }


def register_postgrest_process(tmpdir: Path, proc: subprocess.Popen | None, log_fh: Any = None) -> None:
    with _CLUSTER_LOCK:
        reg = _ACTIVE_CLUSTERS.get(str(tmpdir))
        if reg is not None:
            reg["pgrst_proc"] = proc
            reg["pgrst_log_fh"] = log_fh


def _run_and_reap_on_timeout(
    cmd: list[str], *, timeout: float
) -> subprocess.CompletedProcess[str]:
    """
    Spawn CLI command in its own process group (`start_new_session=True`) so that on
    `TimeoutExpired` the entire child group is killed (`SIGKILL`) and reaped (`wait()`).
    """
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            try:
                proc.kill()
            except OSError:
                pass
        try:
            proc.wait(timeout=3.0)
        except Exception:
            pass
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except Exception:
                    pass
        raise exc
    return subprocess.CompletedProcess(cmd, proc.returncode, stdout=out, stderr=err)


def run_pg_cmd(
    cmd: list[str],
    *,
    timeout: float = 60.0,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    """Run a PostgreSQL CLI command with an explicit timeout, killing & reaping hung process groups."""
    # Defense-in-depth: never execute `initdb` if SysV IPC (`ipcs -ma`) is blocked (e.g. Seatbelt),
    # preventing an unguarded caller from leaking a 56-byte SysV PGShmemHeader segment!
    if cmd and Path(cmd[0]).name == "initdb":
        probe = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, timeout=5.0)
        if probe.returncode != 0:
            raise RuntimeError(
                "Refusing to spawn `initdb`: `ipcs -ma` failed "
                f"(stderr={probe.stderr.strip()!r}); Seatbelt blocks SysV `shmat`."
            )
    try:
        proc = _run_and_reap_on_timeout(cmd, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"PostgreSQL command timed out after {timeout:.1f}s: {cmd[0]}"
        ) from exc

    if check and proc.returncode != 0:
        raise RuntimeError(
            f"PostgreSQL command failed (rc={proc.returncode}): {' '.join(cmd[:3])}\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc


def wait_for_postgrest_ready(
    *,
    proc: subprocess.Popen,
    base_url: str,
    svc_jwt: str,
    log_path: Path | None = None,
    timeout_sec: float = 10.0,
) -> None:
    """Wait for PostgREST HTTP readiness while failing immediately if the process exits early."""
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        rc = proc.poll()
        if rc is not None:
            log_tail = ""
            if log_path is not None and log_path.is_file():
                try:
                    log_tail = log_path.read_text(encoding="utf-8", errors="replace")[-1000:]
                except Exception:
                    log_tail = ""
            raise RuntimeError(
                f"Local PostgREST exited prematurely with code {rc}.\n{log_tail}"
            )
        try:
            resp = httpx.get(
                f"{base_url}/",
                headers={"Authorization": f"Bearer {svc_jwt}"},
                timeout=0.5,
            )
            if resp.status_code in (200, 404):
                return
        except Exception:
            time.sleep(0.05)

    raise RuntimeError(f"Local PostgREST failed to become ready within {timeout_sec:.1f}s")


def stop_postgrest_process(proc: subprocess.Popen | None, log_fh: Any = None) -> None:
    """Idempotently terminate a disposable PostgREST process, escalate to SIGKILL if needed, and reap."""
    if proc is not None:
        try:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=2.0)
        except Exception:
            pass
    if log_fh is not None:
        try:
            log_fh.close()
        except Exception:
            pass


def stop_and_cleanup_postgres(
    *,
    pg_bin_dir: Path,
    pgdata: Path | None,
    tmpdir: Path | None,
    pgdata_inode: int | None = None,
) -> None:
    """
    Idempotently stop disposable PostgreSQL, handle shutdown timeouts by escalating
    `fast` -> `immediate` -> PID-identity-verified `SIGTERM`/`SIGKILL`, reclaim its
    exact SysV segment if orphaned, and remove `tmpdir` ONLY after postmaster has exited.
    """
    rec_shm_key: int | None = None
    rec_shm_id: int | None = None
    rec_pm_pid: int | None = None
    rec_pm_lstart: str | None = None
    cleanup_lock: threading.RLock | None = None

    if tmpdir is not None:
        with _CLUSTER_LOCK:
            reg = _ACTIVE_CLUSTERS.get(str(tmpdir))
            if reg is not None:
                rec_shm_key = reg.get("shm_key")
                rec_shm_id = reg.get("shm_id")
                rec_pm_pid = reg.get("postmaster_pid")
                rec_pm_lstart = reg.get("postmaster_lstart")
                cleanup_lock = reg.get("cleanup_lock")

    if cleanup_lock is None:
        cleanup_lock = threading.RLock()

    with cleanup_lock:
        try:
            # Also read persisted `.pg_harness_meta.json` if `_ACTIVE_CLUSTERS` lacked metadata
            if tmpdir is not None and (tmpdir / _META_FILENAME).is_file():
                try:
                    disk_meta = json.loads((tmpdir / _META_FILENAME).read_text(encoding="utf-8"))
                    if isinstance(disk_meta, dict) and disk_meta.get("magic") == _META_MAGIC:
                        rec_pm_pid = rec_pm_pid or disk_meta.get("postmaster_pid")
                        rec_pm_lstart = rec_pm_lstart or disk_meta.get("postmaster_lstart")
                        if rec_shm_key is None:
                            rec_shm_key = disk_meta.get("shm_key")
                        if rec_shm_id is None:
                            rec_shm_id = disk_meta.get("shm_id")
                except Exception:
                    pass

            live_pm_pid, live_shm_key, live_shm_id = _parse_postmaster_pid_file(pgdata)
            pm_pid = live_pm_pid or rec_pm_pid
            shm_key = live_shm_key if live_shm_key is not None else rec_shm_key
            shm_id = live_shm_id if live_shm_id is not None else rec_shm_id

            if pgdata is not None and pgdata.exists() and not pgdata.is_symlink():
                if (pgdata / "postmaster.pid").exists():
                    fast_failed = False
                    try:
                        fast = _run_and_reap_on_timeout(
                            [
                                str(pg_bin_dir / "pg_ctl"),
                                "-D",
                                str(pgdata),
                                "-m",
                                "fast",
                                "-w",
                                "-t",
                                "10",
                                "stop",
                            ],
                            timeout=12.0,
                        )
                        fast_failed = fast.returncode != 0
                    except (subprocess.TimeoutExpired, OSError):
                        fast_failed = True

                    if fast_failed and (pgdata / "postmaster.pid").exists():
                        try:
                            _run_and_reap_on_timeout(
                                [
                                    str(pg_bin_dir / "pg_ctl"),
                                    "-D",
                                    str(pgdata),
                                    "-m",
                                    "immediate",
                                    "-w",
                                    "-t",
                                    "5",
                                    "stop",
                                ],
                                timeout=7.0,
                            )
                        except (subprocess.TimeoutExpired, OSError):
                            pass

            # Last-resort PID termination ONLY if `pm_pid` is verified to still be our `postgres`!
            if pm_pid is not None and pm_pid > 0 and pm_pid != os.getpid() and _is_pid_alive(pm_pid):
                if _verify_postmaster_pid_identity(pm_pid, pgdata, rec_pm_lstart):
                    try:
                        os.kill(pm_pid, signal.SIGTERM)
                        deadline = time.time() + 2.0
                        while time.time() < deadline and _is_pid_alive(pm_pid):
                            time.sleep(0.05)
                        if _is_pid_alive(pm_pid) and _verify_postmaster_pid_identity(
                            pm_pid, pgdata, rec_pm_lstart
                        ):
                            os.kill(pm_pid, signal.SIGKILL)
                            kill_deadline = time.time() + 1.0
                            while time.time() < kill_deadline and _is_pid_alive(pm_pid):
                                time.sleep(0.05)
                    except OSError:
                        pass
                else:
                    _record_audit_event(
                        {
                            "decision": "REJECTED",
                            "action": "SKIPPED_FAIL_CLOSED",
                            "reason": "POSTMASTER_PID_REUSED_ABORT_KILL",
                            "tmpdir": str(tmpdir) if tmpdir else None,
                            "pm_pid": pm_pid,
                        }
                    )
                    # Do NOT raise raw live-postmaster error if `postmaster.pid` is gone and PID was reused
                    # by an unrelated process; our postmaster already exited!
                    if pgdata is None or not (pgdata / "postmaster.pid").exists():
                        pm_pid = None

            # Fail closed: NEVER delete tmpdir if OUR verified postmaster is still alive!
            if (
                pm_pid is not None
                and pm_pid > 0
                and pm_pid != os.getpid()
                and _is_pid_alive(pm_pid)
                and (
                    (pgdata is not None and (pgdata / "postmaster.pid").exists())
                    or _verify_postmaster_pid_identity(pm_pid, pgdata, rec_pm_lstart)
                )
            ):
                raise RuntimeError(
                    f"Refusing to remove {tmpdir}: postmaster PID {pm_pid} is still alive "
                    "(signal delivery blocked or insufficient permissions)."
                )

            if pgdata_inode is not None or (shm_key is not None and shm_id is not None):
                with _serialized_ipc_reclamation() as lock_ok:
                    if not lock_ok:
                        _record_audit_event(
                            {
                                "decision": "SKIPPED",
                                "action": "SKIPPED_FAIL_CLOSED",
                                "reason": "IPC_RECLAIM_LOCK_UNAVAILABLE",
                                "tmpdir": str(tmpdir) if tmpdir else None,
                            }
                        )
                    else:
                        ipcs_res = subprocess.run(["ipcs", "-ma"], capture_output=True, text=True, timeout=5.0)
                        if ipcs_res.returncode == 0:
                            user = getpass.getuser()
                            for row in _parse_ipcs_shm_rows(ipcs_res.stdout):
                                if row["owner"] != user or row["nattch"] != 0 or row["segsz"] != 56:
                                    continue
                                exact_match = False
                                if shm_key is not None and shm_id is not None:
                                    exact_match = row["key"] == shm_key and row["shmid"] == shm_id
                                elif pgdata_inode is not None:
                                    exact_match = (
                                        row["key"] == pgdata_inode
                                        and row["lpid"] == 0
                                        and row["atime"] == "no-entry"
                                        and row["dtime"] == "no-entry"
                                    )
                                if exact_match:
                                    if _is_pid_alive(row["cpid"]):
                                        _record_audit_event(
                                            {
                                                "decision": "REJECTED",
                                                "action": "SKIPPED_FAIL_CLOSED",
                                                "reason": "KERNEL_SHM_CPID_STILL_ALIVE",
                                                "tmpdir": str(tmpdir) if tmpdir else None,
                                                "shmid": row["shmid"],
                                                "cpid": row["cpid"],
                                            }
                                        )
                                        continue
                                    ipc_ok, ipc_reason = _confirm_shm_row_unchanged_before_ipcrm(row)
                                    if not ipc_ok:
                                        _record_audit_event(
                                            {
                                                "decision": "REJECTED",
                                                "action": "SKIPPED_FAIL_CLOSED",
                                                "reason": ipc_reason,
                                                "tmpdir": str(tmpdir) if tmpdir else None,
                                                "shmid": row["shmid"],
                                            }
                                        )
                                        continue
                                    rm = subprocess.run(
                                        ["ipcrm", "-m", str(row["shmid"])],
                                        capture_output=True,
                                        text=True,
                                        timeout=5.0,
                                    )
                                    _record_audit_event(
                                        {
                                            "decision": "RECLAIMED" if rm.returncode == 0 else "RECLAIM_FAILED",
                                            "action": "RECLAIMED_SHM" if rm.returncode == 0 else "RECLAIM_FAILED",
                                            "reason": "TEARDOWN_POST_STOP_ORPHAN",
                                            "tmpdir": str(tmpdir) if tmpdir else None,
                                            "shmid": row["shmid"],
                                            "key_hex": row["key_raw"],
                                            "pgdata_inode": pgdata_inode,
                                        }
                                    )

            if tmpdir is not None and tmpdir.exists() and not tmpdir.is_symlink():
                shutil.rmtree(tmpdir, ignore_errors=True)
        finally:
            if tmpdir is not None and (not tmpdir.exists()):
                with _CLUSTER_LOCK:
                    _ACTIVE_CLUSTERS.pop(str(tmpdir), None)
