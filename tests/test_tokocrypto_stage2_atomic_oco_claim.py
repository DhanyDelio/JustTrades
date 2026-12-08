"""
Regression tests for Stage 2 — Atomic Cross-Process OCO Claim (P0 Safety).

NOTE ON MOCKS VS REAL POSTGRESQL:
  No local PostgreSQL binary/instance (`psql`/`postgres`/`docker`) is available
  in this workspace environment, and production Supabase must NEVER be touched
  from tests. Therefore, cross-process concurrency and PostgreSQL `FOR UPDATE` +
  CAS semantics are verified here against:
    1) A deterministic thread-locked in-memory PostgreSQL store (`_FakePostgresOcoStore`)
       modeling row-level locking, expected-state validation, retry limits,
       claim-token fencing (`STALE_OWNER`), and Trade #35 exclusion exactly as
       specified in `scripts/add_tokocrypto_atomic_oco_claim.sql`;
    2) Two genuinely independent local monitor/executor contexts (with separate
       process-local `_UNKNOWN_OCO_SUBMISSIONS` sets so ONLY the DB RPC gates
       cross-process mutual exclusion);
    3) Unit contract tests on `services/supabase_client.py` RPC wrappers and static
       structural checks on the SQL migration artifact.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import threading
import unittest
from unittest.mock import MagicMock, patch

from core.clients.tokocrypto_client import (
    ExchangeBalance,
    ExchangeSymbol,
    TokocryptoClient,
    TokocryptoNetworkError,
)
from core.clients import tokocrypto_order_executor as exec_mod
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


class _FakePostgresOcoStore:
    """
    Thread-locked simulator mirroring PostgreSQL row-level `FOR UPDATE` locking
    for `claim_tokocrypto_oco_submission` and `finalize_tokocrypto_oco_claim`.
    """

    def __init__(self, initial_rows: list[dict] | None = None):
        self._lock = threading.Lock()
        self.rows: dict[str, dict] = {}
        self.claim_calls: list[dict] = []
        self.finalize_calls: list[dict] = []
        self.update_calls: list[tuple[str, dict]] = []
        for row in initial_rows or []:
            oid = str(row["entry_order_id"])
            self.rows[oid] = dict(row)

    def rpc_claim(
        self,
        entry_order_id: str,
        claim_token: str,
        *,
        owner: str | None = None,
        max_attempts: int = 3,
        allowed_states: tuple[str, ...] | list[str] = (
            "OCO_NOT_ATTEMPTED",
            "OCO_PLACEMENT_FAILED",
        ),
    ) -> dict:
        oid = str(entry_order_id or "").strip()
        token = str(claim_token or "").strip()
        with self._lock:
            self.claim_calls.append(
                {
                    "entry_order_id": oid,
                    "claim_token": token,
                    "owner": owner,
                    "max_attempts": max_attempts,
                }
            )
            if not oid or not token:
                return {"status": "ERROR", "reason": "INVALID_ARGUMENTS", "entry_order_id": oid}
            if oid == "926294631":
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}

            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}
            if row.get("id") == 35 and str(row.get("symbol") or "").strip().upper() == "VIRTUAL_IDR":
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}

            cur_state = str(row.get("oco_state") or "").strip().upper()
            entry_st = str(row.get("entry_status") or "").strip().upper()
            exit_st = str(row.get("exit_status") or "").strip().upper()
            attempts = int(row.get("oco_placement_attempts") or 0)

            if cur_state == "OCO_SUBMISSION_PENDING":
                return {
                    "status": "ALREADY_CLAIMED",
                    "reason": "SUBMISSION_ALREADY_PENDING",
                    "entry_order_id": oid,
                    "current_state": row.get("oco_state"),
                    "claim_token": row.get("oco_claim_token"),
                    "claimed_at": row.get("oco_claimed_at"),
                    "claim_owner": row.get("oco_claim_owner"),
                    "attempts": attempts,
                }

            if entry_st != "FILLED" or exit_st in (
                "TP_HIT",
                "SL_HIT",
                "CANCELED",
                "REJECTED",
                "EXPIRED",
                "MANUAL_CLOSED",
                "CLOSED",
                "RECONCILIATION_REQUIRED",
            ):
                return {
                    "status": "INVALID_STATE",
                    "reason": "ENTRY_NOT_FILLED_OR_EXIT_CLOSED",
                    "entry_order_id": oid,
                    "current_state": row.get("oco_state"),
                }

            if (
                str(row.get("tp_order_id") or "").strip()
                or str(row.get("sl_order_id") or "").strip()
                or str(row.get("b_order_list_id") or "").strip()
            ):
                return {
                    "status": "INVALID_STATE",
                    "reason": "OCO_IDS_ALREADY_PRESENT",
                    "entry_order_id": oid,
                }

            allowed = {str(s).strip().upper() for s in allowed_states if str(s).strip()}
            if cur_state not in allowed:
                return {
                    "status": "INVALID_STATE",
                    "reason": "STATE_NOT_ELIGIBLE",
                    "entry_order_id": oid,
                    "current_state": row.get("oco_state"),
                }

            if attempts >= max_attempts:
                return {
                    "status": "INVALID_STATE",
                    "reason": "MAX_RETRIES_EXHAUSTED",
                    "entry_order_id": oid,
                    "attempts": attempts,
                }

            now_iso = datetime.now(timezone.utc).isoformat()
            row["oco_state"] = "OCO_SUBMISSION_PENDING"
            row["oco_claim_token"] = token
            row["oco_claimed_at"] = now_iso
            row["oco_claim_owner"] = owner
            row["updated_at"] = now_iso

            return {
                "status": "CLAIMED",
                "entry_order_id": oid,
                "previous_state": cur_state,
                "current_state": "OCO_SUBMISSION_PENDING",
                "claim_token": token,
                "claimed_at": now_iso,
                "claim_owner": owner,
                "attempts": attempts,
            }

    def rpc_finalize(
        self,
        entry_order_id: str,
        claim_token: str,
        next_oco_state: str,
        *,
        b_order_list_id: str | None = None,
        tp_order_id: str | None = None,
        sl_order_id: str | None = None,
        oco_placement_attempts: int | None = None,
        raw_entry_order: dict | None = None,
        clear_claim: bool = True,
    ) -> dict:
        oid = str(entry_order_id or "").strip()
        token = str(claim_token or "").strip()
        target = str(next_oco_state or "").strip().upper()
        with self._lock:
            self.finalize_calls.append(
                {
                    "entry_order_id": oid,
                    "claim_token": token,
                    "next_oco_state": target,
                    "b_order_list_id": b_order_list_id,
                    "tp_order_id": tp_order_id,
                    "sl_order_id": sl_order_id,
                    "oco_placement_attempts": oco_placement_attempts,
                }
            )
            if oid == "926294631":
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}
            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}

            if (
                str(row.get("oco_state") or "").strip().upper() != "OCO_SUBMISSION_PENDING"
                or not str(row.get("oco_claim_token") or "").strip()
                or row.get("oco_claim_token") != token
            ):
                return {
                    "status": "STALE_OWNER",
                    "reason": "CLAIM_TOKEN_MISMATCH_OR_NOT_PENDING",
                    "entry_order_id": oid,
                    "current_state": row.get("oco_state"),
                    "current_claim_token": row.get("oco_claim_token"),
                }

            row["oco_state"] = target
            if b_order_list_id is not None:
                row["b_order_list_id"] = b_order_list_id
            if tp_order_id is not None:
                row["tp_order_id"] = tp_order_id
            if sl_order_id is not None:
                row["sl_order_id"] = sl_order_id
            if oco_placement_attempts is not None:
                row["oco_placement_attempts"] = oco_placement_attempts
            if raw_entry_order is not None:
                row["raw_entry_order"] = raw_entry_order
            if clear_claim:
                row["oco_claim_token"] = None
                row["oco_claimed_at"] = None
                row["oco_claim_owner"] = None
            row["updated_at"] = datetime.now(timezone.utc).isoformat()
            return {
                "status": "FINALIZED",
                "entry_order_id": oid,
                "oco_state": target,
                "claim_token": token,
            }

    def rpc_verify(self, entry_order_id: str, claim_token: str) -> dict:
        oid = str(entry_order_id or "").strip()
        token = str(claim_token or "").strip()
        with self._lock:
            if not oid or not token:
                return {"status": "INVALID_STATE", "reason": "INVALID_ARGUMENTS", "entry_order_id": oid}
            if oid == "926294631":
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}
            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}
            if row.get("id") == 35 and str(row.get("symbol") or "").strip().upper() == "VIRTUAL_IDR":
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}
            if (
                str(row.get("oco_state") or "").strip().upper() != "OCO_SUBMISSION_PENDING"
                or not str(row.get("oco_claim_token") or "").strip()
                or row.get("oco_claim_token") != token
            ):
                return {
                    "status": "STALE_OR_UNCONFIRMED",
                    "reason": "CLAIM_TOKEN_MISMATCH_OR_NOT_PENDING",
                    "entry_order_id": oid,
                    "current_state": row.get("oco_state"),
                }
            if (
                str(row.get("entry_status") or "").strip().upper() != "FILLED"
                or str(row.get("exit_status") or "").strip().upper() in (
                    "TP_HIT", "SL_HIT", "CANCELED", "REJECTED", "EXPIRED",
                    "MANUAL_CLOSED", "CLOSED", "RECONCILIATION_REQUIRED",
                )
                or str(row.get("tp_order_id") or "").strip()
                or str(row.get("sl_order_id") or "").strip()
                or str(row.get("b_order_list_id") or "").strip()
            ):
                return {
                    "status": "INVALID_STATE",
                    "reason": "POSITION_NOT_ELIGIBLE_OR_OCO_PRESENT",
                    "entry_order_id": oid,
                }
            claimed_raw = row.get("oco_claimed_at")
            if claimed_raw is None or not str(claimed_raw).strip():
                return {
                    "status": "CLAIM_EXPIRED",
                    "reason": "OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP",
                    "entry_order_id": oid,
                    "current_state": row.get("oco_state"),
                    "claimed_at": None,
                    "claim_age_sec": None,
                }
            c_dt = datetime.fromisoformat(str(claimed_raw).strip().replace("Z", "+00:00"))
            if c_dt.tzinfo is None:
                c_dt = c_dt.replace(tzinfo=timezone.utc)
            age_s = (datetime.now(timezone.utc) - c_dt).total_seconds()
            if age_s >= 25.0:
                return {
                    "status": "CLAIM_EXPIRED",
                    "reason": "OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP",
                    "entry_order_id": oid,
                    "current_state": row.get("oco_state"),
                    "claimed_at": claimed_raw,
                    "claim_age_sec": age_s,
                }
            return {
                "status": "CONFIRMED",
                "entry_order_id": oid,
                "claim_age_sec": age_s,
                "oco_state": "OCO_SUBMISSION_PENDING",
                "claim_token": token,
                "claimed_at": row.get("oco_claimed_at"),
                "claim_owner": row.get("oco_claim_owner"),
            }

    def rpc_backfill(
        self,
        entry_order_id: str,
        tp_order_id: str,
        sl_order_id: str,
        *,
        b_order_list_id: str | None = None,
        expected_oco_state: str | None = None,
        expected_claim_token: str | None = None,
    ) -> dict:
        oid = str(entry_order_id or "").strip()
        tp = str(tp_order_id or "").strip()
        sl = str(sl_order_id or "").strip()
        exp_tok = str(expected_claim_token or "").strip() or None
        with self._lock:
            if not oid or not tp or not sl or tp == sl:
                return {"status": "INVALID_STATE", "reason": "INVALID_BACKFILL_ARGUMENTS", "entry_order_id": oid}
            if oid == "926294631":
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}
            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}
            cur_tp = str(row.get("tp_order_id") or "").strip() or None
            cur_sl = str(row.get("sl_order_id") or "").strip() or None
            cur_tok = str(row.get("oco_claim_token") or "").strip() or None
            cur_st = str(row.get("oco_state") or "").strip().upper()
            if cur_tp or cur_sl:
                if cur_tp == tp and cur_sl == sl:
                    return {
                        "status": "ALREADY_BACKFILLED",
                        "entry_order_id": oid,
                        "tp_order_id": cur_tp,
                        "sl_order_id": cur_sl,
                        "oco_state": row.get("oco_state"),
                    }
                return {"status": "INVALID_STATE", "reason": "CONFLICTING_OCO_IDS", "entry_order_id": oid}
            if cur_st == "OCO_SUBMISSION_PENDING" and (
                (cur_tok is not None and (exp_tok is None or cur_tok != exp_tok))
                or (cur_tok is None and exp_tok is not None)
            ):
                return {"status": "STALE_OWNER", "reason": "CLAIM_OWNER_CHANGED", "entry_order_id": oid}
            row["tp_order_id"] = tp
            row["sl_order_id"] = sl
            if b_order_list_id:
                row["b_order_list_id"] = b_order_list_id
            row["oco_state"] = "EXECUTING"
            row["oco_claim_token"] = None
            row["oco_claimed_at"] = None
            row["oco_claim_owner"] = None
            return {
                "status": "BACKFILLED",
                "entry_order_id": oid,
                "tp_order_id": tp,
                "sl_order_id": sl,
                "b_order_list_id": row.get("b_order_list_id"),
                "oco_state": "EXECUTING",
            }

    def rpc_escalate_reconciliation(
        self,
        entry_order_id: str,
        *,
        expected_oco_state: str | None,
        extra_fields: dict | None = None,
        allow_tokenless_pending: bool = False,
    ) -> dict:
        oid = str(entry_order_id or "").strip()
        if not oid or oid == "926294631":
            return {"status": "ERROR", "reason": "EXCLUDED_OR_INVALID", "entry_order_id": oid}
        exp_raw = None if expected_oco_state is None else str(expected_oco_state).strip()
        if (exp_raw or "").upper() == "OCO_SUBMISSION_PENDING" and not allow_tokenless_pending:
            return {"status": "STALE_STATE", "reason": "ACTIVE_CLAIM_PENDING_NOT_OWNED", "entry_order_id": oid}
        with self._lock:
            row = self.rows.get(oid)
            if row is None:
                return {"status": "STALE_STATE", "reason": "CONDITIONAL_CAS_ZERO_ROWS", "entry_order_id": oid}
            if row.get("oco_claim_token") is not None:
                return {"status": "STALE_STATE", "reason": "CONDITIONAL_CAS_ZERO_ROWS", "entry_order_id": oid}
            cur_state = row.get("oco_state")
            if not exp_raw:
                if cur_state not in (None, ""):
                    return {"status": "STALE_STATE", "reason": "CONDITIONAL_CAS_ZERO_ROWS", "entry_order_id": oid}
            else:
                if cur_state != exp_raw:
                    return {"status": "STALE_STATE", "reason": "CONDITIONAL_CAS_ZERO_ROWS", "entry_order_id": oid}
            if isinstance(extra_fields, dict):
                for k, v in extra_fields.items():
                    if k not in ("oco_claim_token", "oco_claimed_at", "oco_claim_owner"):
                        row[k] = v
            row["oco_state"] = "RECONCILIATION_REQUIRED"
            return {"status": "UPDATED", "entry_order_id": oid, "oco_state": "RECONCILIATION_REQUIRED", "rows_updated": 1}

    def update_row(self, entry_order_id: str, fields: dict) -> None:
        oid = str(entry_order_id or "").strip()
        with self._lock:
            self.update_calls.append((oid, dict(fields)))
            if oid in self.rows:
                self.rows[oid].update(fields)


class TestStage2AtomicOcoClaim(unittest.TestCase):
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
        client.get_balance.return_value = ExchangeBalance(
            asset="VIRTUAL", free=3.09, locked=0.0
        )
        client.get_open_orders.return_value = []
        client.get_order_history.return_value = []
        client.get_order_trades.return_value = []
        client._signed_post.return_value = {
            "code": 0,
            "data": {
                "bOrderListId": "OCO_LIST_S2",
                "orders": [
                    {"orderId": "TP_S2_1", "type": 1, "stopPrice": "0", "price": "10164"},
                    {"orderId": "SL_S2_1", "type": 4, "stopPrice": "9315", "price": "9296"},
                ],
            },
        }
        return client

    def _base_trade(self, **overrides) -> dict:
        t = {
            "id": 4201,
            "symbol": "VIRTUAL_IDR",
            "entry_order_id": "S2_BUY_4201",
            "entry_status": "FILLED",
            "exit_status": "OPEN",
            "entry_price": 9501.0,
            "entry_fill_price": 9501.0,
            "entry_fill_time": self.ENTRY_MS,
            "entry_notional_idr": 29453.1,
            "entry_qty": 3.1,
            "verified_net_qty": "3.0962118",
            "reconciliation_status": "PROVEN_BASE",
            "reconciliation_verified": True,
            "oco_state": "OCO_NOT_ATTEMPTED",
            "oco_placement_attempts": 0,
            "b_order_list_id": "",
            "tp_order_id": "",
            "sl_order_id": "",
            "tp_price": 10164.0,
            "sl_price": 9315.0,
        }
        t.update(overrides)
        return t

    # 1. Two independent executors competing for the same entry order: only one claim succeeds
    def test_01_two_executors_competing_for_same_entry_only_one_claims(self):
        trade = self._base_trade()
        store = _FakePostgresOcoStore([trade])
        client1 = self._make_client()
        client2 = self._make_client()
        exec1 = TokocryptoOrderExecutor(client1, supervised=False, dry_run=False)
        exec2 = TokocryptoOrderExecutor(client2, supervised=False, dry_run=False)

        # Simulate separate OS processes: each process has its own local claim set
        proc1_local: set[str] = set()
        proc2_local: set[str] = set()
        tl = threading.local()

        def _proc_claim(oid: str) -> bool:
            s = getattr(tl, "local_set", proc1_local)
            if oid in s:
                return False
            s.add(oid)
            return True

        def _proc_release(oid: str) -> None:
            getattr(tl, "local_set", proc1_local).discard(oid)

        barrier = threading.Barrier(2)
        results: list[tuple[str, bool, dict | None, dict]] = []
        res_lock = threading.Lock()

        def worker(name: str, ex: TokocryptoOrderExecutor, local_s: set[str]):
            tl.local_set = local_s
            barrier.wait(timeout=3)
            ok, claimed_t, rpc_res = ex.acquire_oco_claim(dict(trade), owner=name)
            with res_lock:
                results.append((name, ok, claimed_t, rpc_res))

        with patch("core.clients.tokocrypto_order_executor.claim_oco_submission", side_effect=_proc_claim), \
             patch("core.clients.tokocrypto_order_executor.release_oco_submission", side_effect=_proc_release), \
             patch("core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim):
            t1 = threading.Thread(target=worker, args=("proc-1", exec1, proc1_local))
            t2 = threading.Thread(target=worker, args=("proc-2", exec2, proc2_local))
            t1.start()
            t2.start()
            t1.join(timeout=3)
            t2.join(timeout=3)

        self.assertEqual(len(results), 2)
        winners = [r for r in results if r[1] is True]
        losers = [r for r in results if r[1] is False]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(losers), 1)
        self.assertEqual(winners[0][3]["status"], "CLAIMED")
        self.assertEqual(losers[0][3]["status"], "ALREADY_CLAIMED")
        self.assertEqual(store.rows[trade["entry_order_id"]]["oco_state"], "OCO_SUBMISSION_PENDING")
        self.assertEqual(
            store.rows[trade["entry_order_id"]]["oco_claim_token"],
            winners[0][2]["oco_claim_token"],
        )

    # 2 & 3. Two independent monitor instances competing -> single place_oco & exchange POST; loser never calls place_oco
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_02_03_two_independent_monitors_competing_only_winner_places_oco(self, _mock_tg):
        snapshot = self._base_trade()
        store = _FakePostgresOcoStore([snapshot])

        client1 = self._make_client()
        client2 = self._make_client()
        exec1 = TokocryptoOrderExecutor(client1, supervised=False, dry_run=False)
        exec2 = TokocryptoOrderExecutor(client2, supervised=False, dry_run=False)
        mon1 = TokocryptoPositionMonitor(client1, exec1)
        mon2 = TokocryptoPositionMonitor(client2, exec2)

        # True multi-process isolation: separate per-process local locks AND local claim sets
        # so Python process-local locks CANNOT serialize or mask an atomic DB failure.
        tl = threading.local()
        proc_sets = {"mon-1": set(), "mon-2": set()}
        proc_locks = {"mon-1": threading.RLock(), "mon-2": threading.RLock()}

        def _proc_claim(oid: str) -> bool:
            s = getattr(tl, "local_set")
            if oid in s:
                return False
            s.add(oid)
            return True

        def _proc_release(oid: str) -> None:
            getattr(tl, "local_set").discard(oid)

        def _proc_lock(_sym: str):
            return getattr(tl, "proc_lock")

        barrier = threading.Barrier(2)

        with patch("core.executors.tokocrypto_position_monitor.base_asset_lock", side_effect=_proc_lock), \
             patch("core.executors.tokocrypto_position_monitor.lifecycle_lock", side_effect=_proc_lock), \
             patch("core.clients.tokocrypto_order_executor.base_asset_lock", side_effect=_proc_lock), \
             patch("core.clients.tokocrypto_order_executor.lifecycle_lock", side_effect=_proc_lock), \
             patch("core.executors.tokocrypto_position_monitor.claim_oco_submission", side_effect=_proc_claim), \
             patch("core.executors.tokocrypto_position_monitor.release_oco_submission", side_effect=_proc_release), \
             patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim), \
             patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize), \
             patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify), \
             patch("core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize), \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id", side_effect=store.update_row), \
             patch("core.clients.tokocrypto_order_executor._send_toko_telegram"), \
             patch.object(exec1, "place_oco", wraps=exec1.place_oco) as spy_place_1, \
             patch.object(exec2, "place_oco", wraps=exec2.place_oco) as spy_place_2:

            # Synchronize right before claim RPC so both monitors reach DB contention simultaneously
            orig_claim = store.rpc_claim
            claim_barrier = threading.Barrier(2)

            def _contended_claim(*args, **kwargs):
                claim_barrier.wait(timeout=3)
                return orig_claim(*args, **kwargs)

            with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=_contended_claim):
                def run_mon(name: str, mon: TokocryptoPositionMonitor):
                    tl.local_set = proc_sets[name]
                    tl.proc_lock = proc_locks[name]
                    barrier.wait(timeout=3)
                    mon._check_one(dict(snapshot), verbose=False)

                t1 = threading.Thread(target=run_mon, args=("mon-1", mon1))
                t2 = threading.Thread(target=run_mon, args=("mon-2", mon2))
                t1.start()
                t2.start()
                t1.join(timeout=5)
                t2.join(timeout=5)

        total_place_calls = spy_place_1.call_count + spy_place_2.call_count
        total_exchange_posts = client1._signed_post.call_count + client2._signed_post.call_count
        self.assertEqual(total_place_calls, 1)
        self.assertEqual(total_exchange_posts, 1)
        # Losing monitor never called place_oco()
        self.assertIn((spy_place_1.call_count, spy_place_2.call_count), [(1, 0), (0, 1)])

        db_row = store.rows[snapshot["entry_order_id"]]
        self.assertEqual(db_row["oco_state"], "EXECUTING")
        self.assertEqual(db_row["tp_order_id"], "TP_S2_1")
        self.assertEqual(db_row["sl_order_id"], "SL_S2_1")
        self.assertIsNone(db_row["oco_claim_token"])

    # 4. Database RPC error prevents OCO submission
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    def test_04_db_rpc_error_prevents_oco_submission(self, mock_upd, _mock_tg):
        trade = self._base_trade()
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        for err_result in (
            {"status": "ERROR", "reason": "POSTGRES_UNAVAILABLE"},
            RuntimeError("connection refused"),
        ):
            exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
            side_eff = err_result if isinstance(err_result, Exception) else None
            ret_val = None if isinstance(err_result, Exception) else err_result
            with patch(
                "core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission",
                side_effect=side_eff,
                return_value=ret_val,
            ), patch.object(executor, "place_oco") as spy_place:
                monitor._check_one(dict(trade), verbose=False)
                spy_place.assert_not_called()
        client._signed_post.assert_not_called()
        mock_upd.assert_not_called()

    # 5. Unknown RPC outcome prevents OCO submission (including mismatched token & DB timeout)
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id")
    def test_05_unknown_rpc_outcome_prevents_oco_submission(self, mock_upd, _mock_tg):
        trade = self._base_trade()
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        for bad_res in (
            {"status": "UNKNOWN", "reason": "ReadTimeout"},
            {"status": "CLAIMED", "entry_order_id": trade["entry_order_id"], "claim_token": "WRONG_TOKEN"},
            None,
        ):
            exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
            with patch(
                "core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission",
                return_value=bad_res,
            ), patch.object(executor, "place_oco") as spy_place:
                monitor._check_one(dict(trade), verbose=False)
                spy_place.assert_not_called()

        # Verify supabase_client RPC wrapper classifies transient network error as UNKNOWN
        from services.supabase_client import claim_tokocrypto_oco_submission

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client") as mock_get_client:
            mock_get_client.return_value.rpc.return_value.execute.side_effect = TimeoutError(
                "Request timed out"
            )
            res = claim_tokocrypto_oco_submission("S2_BUY_4201", "tok_timeout")
            self.assertEqual(res["status"], "UNKNOWN")

        client._signed_post.assert_not_called()
        mock_upd.assert_not_called()

    # 6. Invalid previous state prevents claim
    def test_06_invalid_previous_state_prevents_claim(self):
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        invalid_rows = [
            self._base_trade(entry_order_id="INV_EXEC", oco_state="EXECUTING"),
            self._base_trade(entry_order_id="INV_RECON", oco_state="RECONCILIATION_REQUIRED"),
            self._base_trade(entry_order_id="INV_NEW", entry_status="NEW"),
            self._base_trade(entry_order_id="INV_CLOSED", exit_status="SL_HIT"),
            self._base_trade(entry_order_id="INV_IDS", tp_order_id="EXISTING_TP"),
            self._base_trade(
                entry_order_id="INV_MAX",
                oco_state="OCO_PLACEMENT_FAILED",
                oco_placement_attempts=3,
            ),
        ]
        store = _FakePostgresOcoStore(invalid_rows)
        for row in invalid_rows:
            with patch(
                "core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission",
                side_effect=store.rpc_claim,
            ):
                ok, claimed_t, res = executor.acquire_oco_claim(row)
            self.assertFalse(ok)
            self.assertIsNone(claimed_t)
            self.assertEqual(res["status"], "INVALID_STATE")
        client._signed_post.assert_not_called()

    # 7. Missing position prevents claim
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_07_missing_position_prevents_claim(self, _mock_tg):
        trade = self._base_trade(entry_order_id="DOES_NOT_EXIST_999")
        store = _FakePostgresOcoStore([])  # Empty DB
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        with patch("core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim):
            ok, claimed_t, res = executor.acquire_oco_claim(trade)
        self.assertFalse(ok)
        self.assertIsNone(claimed_t)
        self.assertEqual(res["status"], "NOT_FOUND")

        with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim), \
             patch.object(executor, "place_oco") as spy_place:
            monitor._check_one(dict(trade), verbose=False)
            spy_place.assert_not_called()
        client._signed_post.assert_not_called()

    # 8. Stale owner cannot finalize a newer owner's claim
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_08_stale_owner_cannot_overwrite_newer_owner_claim(self, _exec_tg, _mon_tg):
        trade = self._base_trade(
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="NEWER_TOKEN_B",
            oco_claim_owner="worker-new",
            tp_order_id="",
            sl_order_id="",
        )
        store = _FakePostgresOcoStore([trade])

        # Stale Owner A tries to finalize into EXECUTING, OCO_PLACEMENT_FAILED, or RECONCILIATION_REQUIRED
        for next_st in ("EXECUTING", "OCO_PLACEMENT_FAILED", "RECONCILIATION_REQUIRED"):
            res = store.rpc_finalize(
                trade["entry_order_id"],
                "STALE_TOKEN_A",
                next_st,
                b_order_list_id="STALE_LIST",
                tp_order_id="STALE_TP",
                sl_order_id="STALE_SL",
                oco_placement_attempts=1,
            )
            self.assertEqual(res["status"], "STALE_OWNER")

        # Newer owner's state & token must remain completely intact
        row = store.rows[trade["entry_order_id"]]
        self.assertEqual(row["oco_state"], "OCO_SUBMISSION_PENDING")
        self.assertEqual(row["oco_claim_token"], "NEWER_TOKEN_B")
        self.assertEqual(row["oco_claim_owner"], "worker-new")
        self.assertEqual(row["tp_order_id"], "")

        # Also test executor._place_oco_locked with stale token fails closed BEFORE exchange POST
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        stale_trade = {
            **trade,
            "oco_claim_token": "STALE_TOKEN_A",
        }
        with patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify), \
             patch("core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize), \
             patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id") as spy_uncond:
            resp = executor.place_oco(stale_trade)
            spy_uncond.assert_not_called()
        self.assertIsNone(resp)
        client._signed_post.assert_not_called()
        self.assertEqual(store.rows[trade["entry_order_id"]]["oco_claim_token"], "NEWER_TOKEN_B")

        # Even if verify returns STALE/CONFIRMED race, finalize STALE_OWNER still protects DB
        with patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", return_value={"status": "CONFIRMED", "entry_order_id": trade["entry_order_id"], "claim_token": "STALE_TOKEN_A", "oco_state": "OCO_SUBMISSION_PENDING"}), \
             patch("core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize), \
             patch("core.clients.tokocrypto_order_executor.update_tokocrypto_by_order_id") as spy_uncond2:
            resp2 = executor.place_oco(stale_trade)
            spy_uncond2.assert_not_called()
        self.assertFalse(resp2.get("_claim_finalized", True))
        self.assertEqual(resp2.get("_finalize_status"), "STALE_OWNER")
        self.assertEqual(store.rows[trade["entry_order_id"]]["oco_claim_token"], "NEWER_TOKEN_B")

        # Also: OCO_SUBMISSION_PENDING without claim token must fail closed before exchange POST
        client2 = self._make_client()
        executor2 = TokocryptoOrderExecutor(client2, supervised=False, dry_run=False)
        self.assertIsNone(executor2.place_oco(self._base_trade(oco_state="OCO_SUBMISSION_PENDING")))
        client2._signed_post.assert_not_called()

    # 9. Crash after claim before submission does not create duplicate OCO
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_09_crash_after_claim_before_submit_never_resubmits_oco(self, _mock_tg):
        expired_iso = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        pending_after_crash = self._base_trade(
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="CRASHED_OWNER_TOK",
            oco_claimed_at=expired_iso,
        )
        store = _FakePostgresOcoStore([pending_after_crash])
        client = self._make_client()
        client.get_open_orders.return_value = []  # Crash occurred before exchange POST
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim), \
             patch("core.executors.tokocrypto_position_monitor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify), \
             patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize), \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id", side_effect=store.update_row), \
             patch.object(executor, "place_oco") as spy_place:
            monitor._check_one(dict(store.rows[pending_after_crash["entry_order_id"]]), verbose=False)
            spy_place.assert_not_called()

        client._signed_post.assert_not_called()
        self.assertEqual(
            store.rows[pending_after_crash["entry_order_id"]]["oco_state"],
            "RECONCILIATION_REQUIRED",
        )
        self.assertIsNone(store.rows[pending_after_crash["entry_order_id"]]["oco_claim_token"])

        # Subsequent cycle must STILL refuse claim / OCO
        with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim), \
             patch.object(executor, "place_oco") as spy_place_2:
            monitor._check_one(dict(store.rows[pending_after_crash["entry_order_id"]]), verbose=False)
            spy_place_2.assert_not_called()
        client._signed_post.assert_not_called()

    # 10. Timeout after exchange submission does not trigger blind resubmission
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_10_timeout_after_exchange_post_never_resubmits_blindly(self, _mock_tg):
        trade = self._base_trade()
        store = _FakePostgresOcoStore([trade])
        client = self._make_client()
        client._signed_post.side_effect = TokocryptoNetworkError("ReadTimeout on /open/v1/orders/oco")
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim), \
             patch("core.executors.tokocrypto_position_monitor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify), \
             patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize), \
             patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify), \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id", side_effect=store.update_row):
            # Cycle 1: Claims, sends POST, times out -> finalized RECONCILIATION_REQUIRED
            monitor._check_one(dict(store.rows[trade["entry_order_id"]]), verbose=False)
            self.assertEqual(client._signed_post.call_count, 1)
            self.assertEqual(
                store.rows[trade["entry_order_id"]]["oco_state"],
                "RECONCILIATION_REQUIRED",
            )

            # Cycle 2 (fresh restarted monitor even if exchange still returns [] open orders): ZERO second POST
            exec_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
            monitor2 = TokocryptoPositionMonitor(client, executor)
            monitor2._check_one(dict(store.rows[trade["entry_order_id"]]), verbose=False)
            self.assertEqual(client._signed_post.call_count, 1)

    # 11. Existing OCO is discovered during recovery without duplicate submission
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_11_existing_oco_discovered_during_recovery_prevents_duplicate_oco(self, _mock_tg):
        trade = self._base_trade(
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="PREV_TIMEOUT_TOK",
            oco_claimed_at=(datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat(),
        )
        store = _FakePostgresOcoStore([trade])
        client = self._make_client()
        client.get_open_orders.return_value = [
            {
                "orderId": "TP_EXIST_1",
                "bOrderListId": "LIST_EXIST_1",
                "type": 1,
                "stopPrice": "0",
                "status": 0,
            },
            {
                "orderId": "SL_EXIST_1",
                "bOrderListId": "LIST_EXIST_1",
                "type": 4,
                "stopPrice": "9315",
                "status": 0,
            },
        ]
        client.get_order_detail.side_effect = lambda _sym, oid: (
            {
                "orderId": "TP_EXIST_1",
                "bOrderListId": "LIST_EXIST_1",
                "type": 1,
                "stopPrice": "0",
                "status": 0,
            }
            if str(oid) == "TP_EXIST_1"
            else {
                "orderId": "SL_EXIST_1",
                "bOrderListId": "LIST_EXIST_1",
                "type": 4,
                "stopPrice": "9315",
                "status": 0,
            }
        )
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim), \
             patch("core.executors.tokocrypto_position_monitor.backfill_tokocrypto_discovered_oco", side_effect=store.rpc_backfill), \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id", side_effect=store.update_row), \
             patch.object(executor, "place_oco") as spy_place:
            monitor._check_one(dict(store.rows[trade["entry_order_id"]]), verbose=False)
            spy_place.assert_not_called()

        client._signed_post.assert_not_called()
        row = store.rows[trade["entry_order_id"]]
        self.assertEqual(row["tp_order_id"], "TP_EXIST_1")
        self.assertEqual(row["sl_order_id"], "SL_EXIST_1")
        self.assertEqual(row["b_order_list_id"], "LIST_EXIST_1")
        self.assertEqual(row["oco_state"], "EXECUTING")
        self.assertIsNone(row["oco_claim_token"])

    # 12. Stage 1 invariants stay intact alongside Stage 2 atomic claim
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_12_stage1_protections_remain_enforced_with_stage2_claim(self, _mock_tg):
        # Missing exchange entry timestamp -> blocked before Stage 2 claim even runs
        trade_no_ts = self._base_trade(entry_fill_time=None)
        store = _FakePostgresOcoStore([trade_no_ts])
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)

        with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim) as spy_claim, \
             patch("core.executors.tokocrypto_position_monitor.transition_tokocrypto_to_reconciliation_required", side_effect=store.rpc_escalate_reconciliation), \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id", side_effect=store.update_row), \
             patch.object(executor, "place_oco") as spy_place:
            monitor._check_one(dict(trade_no_ts), verbose=False)
            spy_claim.assert_not_called()
            spy_place.assert_not_called()
        client._signed_post.assert_not_called()
        self.assertEqual(store.rows[trade_no_ts["entry_order_id"]]["oco_state"], "RECONCILIATION_REQUIRED")

    # 13. Trade #35 (VIRTUAL_IDR, entry_order_id 926294631) remains strictly excluded
    @patch("core.executors.tokocrypto_position_monitor.fetch_all_tokocrypto_strict")
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_13_trade_35_excluded_across_stage2_claim_monitor_and_rpc(self, _mock_tg, mock_fetch):
        from services.supabase_client import (
            claim_tokocrypto_oco_submission,
            finalize_tokocrypto_oco_claim,
        )

        trade_35 = self._base_trade(
            id=35,
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            oco_state="OCO_NOT_ATTEMPTED",
        )
        store = _FakePostgresOcoStore([trade_35])
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        monitor = TokocryptoPositionMonitor(client, executor)
        mock_fetch.return_value = [dict(trade_35)]

        with patch("core.executors.tokocrypto_position_monitor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim) as spy_claim, \
             patch("core.executors.tokocrypto_position_monitor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize) as spy_fin, \
             patch("core.executors.tokocrypto_position_monitor.update_tokocrypto_by_order_id", side_effect=store.update_row), \
             patch.object(executor, "place_oco", wraps=executor.place_oco) as spy_place:
            monitor.check_positions(verbose=False)
            monitor._check_one(dict(trade_35), verbose=False)
            ok, claimed_t, res = executor.acquire_oco_claim(dict(trade_35))
            self.assertFalse(ok)
            self.assertIsNone(claimed_t)
            self.assertEqual(res["status"], "INVALID_STATE")
            self.assertIsNone(executor.place_oco(dict(trade_35)))
            spy_claim.assert_not_called()
            spy_fin.assert_not_called()

        # Even direct Python RPC wrappers block Trade #35 before invoking SQL client
        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client") as mock_get_client:
            c_res = claim_tokocrypto_oco_submission("926294631", "tok_35")
            f_res = finalize_tokocrypto_oco_claim("926294631", "tok_35", "EXECUTING")
            self.assertEqual(c_res["status"], "INVALID_STATE")
            self.assertEqual(f_res["status"], "INVALID_STATE")
            mock_get_client.return_value.rpc.assert_not_called()

        self.assertEqual(store.update_calls, [])
        client._signed_post.assert_not_called()

    # Bonus verification: SQL migration file security & RPC contract
    def test_14_migration_sql_contract_and_least_privilege(self):
        sql_path = Path("scripts/add_tokocrypto_atomic_oco_claim.sql")
        self.assertTrue(sql_path.exists())
        sql = sql_path.read_text(encoding="utf-8")

        self.assertIn('public."Toko_Crypto_Spot"', sql)
        self.assertIn("ADD COLUMN IF NOT EXISTS oco_claim_token TEXT", sql)
        self.assertIn("CREATE OR REPLACE FUNCTION public.claim_tokocrypto_oco_submission", sql)
        self.assertIn("CREATE OR REPLACE FUNCTION public.finalize_tokocrypto_oco_claim", sql)
        self.assertIn("CREATE OR REPLACE FUNCTION public.verify_tokocrypto_oco_claim", sql)
        self.assertIn("CREATE OR REPLACE FUNCTION public.backfill_tokocrypto_discovered_oco", sql)
        self.assertIn("SECURITY DEFINER", sql)
        self.assertIn("SET search_path = pg_catalog, public", sql)
        self.assertIn("FOR UPDATE", sql)
        self.assertIn("926294631", sql)
        self.assertIn("REVOKE ALL ON FUNCTION public.claim_tokocrypto_oco_submission", sql)
        self.assertIn("REVOKE ALL ON FUNCTION public.verify_tokocrypto_oco_claim", sql)
        self.assertIn("REVOKE ALL ON FUNCTION public.backfill_tokocrypto_discovered_oco", sql)
        self.assertIn("GRANT EXECUTE ON FUNCTION public.claim_tokocrypto_oco_submission", sql)
        self.assertIn("GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_oco_claim", sql)
        self.assertIn("GRANT EXECUTE ON FUNCTION public.backfill_tokocrypto_discovered_oco", sql)
        self.assertIn("TO service_role", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.claim_tokocrypto_oco_submission(TEXT, TEXT, TEXT, INT, TEXT[]) TO PUBLIC", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.claim_tokocrypto_oco_submission(TEXT, TEXT, TEXT, INT, TEXT[]) TO anon", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.claim_tokocrypto_oco_submission(TEXT, TEXT, TEXT, INT, TEXT[]) TO authenticated", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_oco_claim(TEXT, TEXT) TO PUBLIC", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_oco_claim(TEXT, TEXT) TO anon", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_oco_claim(TEXT, TEXT) TO authenticated", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.backfill_tokocrypto_discovered_oco(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT) TO PUBLIC", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.backfill_tokocrypto_discovered_oco(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT) TO anon", sql)
        self.assertNotIn("GRANT EXECUTE ON FUNCTION public.backfill_tokocrypto_discovered_oco(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT) TO authenticated", sql)

    def test_15_supabase_rpc_wrapper_contracts(self):
        from services.supabase_client import (
            backfill_tokocrypto_discovered_oco,
            claim_tokocrypto_oco_submission,
            finalize_tokocrypto_oco_claim,
            verify_tokocrypto_oco_claim,
        )

        # Without mocking, test environment guard blocks RPC writes fail-closed
        with self.assertRaises(RuntimeError):
            claim_tokocrypto_oco_submission("ORD_1", "tok_1")
        with self.assertRaises(RuntimeError):
            verify_tokocrypto_oco_claim("ORD_1", "tok_1")
        with self.assertRaises(RuntimeError):
            backfill_tokocrypto_discovered_oco("ORD_1", "TP_1", "SL_1")

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client") as mock_gc:
            rpc_exec = mock_gc.return_value.rpc.return_value.execute

            # Single-element list response normalized properly
            rpc_exec.return_value.data = [
                {
                    "status": "CLAIMED",
                    "entry_order_id": "ORD_1",
                    "claim_token": "tok_1",
                    "claimed_at": "2026-11-16T14:00:00Z",
                }
            ]
            c_res = claim_tokocrypto_oco_submission("ORD_1", "tok_1", owner="w1", max_attempts=3)
            self.assertEqual(c_res["status"], "CLAIMED")
            mock_gc.return_value.table.assert_not_called()

            # Unrecognized RPC status falls closed to UNKNOWN
            rpc_exec.return_value.data = {"status": "BOGUS_STATE"}
            self.assertEqual(claim_tokocrypto_oco_submission("ORD_1", "tok_1")["status"], "UNKNOWN")

            # Non-network exception maps to ERROR
            rpc_exec.side_effect = ValueError("SQL permission denied")
            self.assertEqual(claim_tokocrypto_oco_submission("ORD_1", "tok_1")["status"], "ERROR")

            # Verify CONFIRMED / STALE_OR_UNCONFIRMED / mismatched
            rpc_exec.side_effect = None
            rpc_exec.return_value.data = {
                "status": "CONFIRMED",
                "entry_order_id": "ORD_1",
                "claim_token": "tok_1",
                "oco_state": "OCO_SUBMISSION_PENDING",
            }
            v_res = verify_tokocrypto_oco_claim("ORD_1", "tok_1")
            self.assertEqual(v_res["status"], "CONFIRMED")

            rpc_exec.return_value.data = {
                "status": "CONFIRMED",
                "entry_order_id": "OTHER_ORD",
                "claim_token": "tok_1",
                "oco_state": "OCO_SUBMISSION_PENDING",
            }
            self.assertEqual(verify_tokocrypto_oco_claim("ORD_1", "tok_1")["status"], "UNKNOWN")

            # Finalize STALE_OWNER propagated intact
            rpc_exec.return_value.data = {"status": "STALE_OWNER", "current_claim_token": "tok_2"}
            f_res = finalize_tokocrypto_oco_claim("ORD_1", "tok_1", "EXECUTING")
            self.assertEqual(f_res["status"], "STALE_OWNER")
            mock_gc.return_value.table.assert_not_called()

    # =========================================================================
    # Stage 2.1 Regression Tests — Close Legacy Direct OCO Claim Bypass
    # =========================================================================

    # S2.1 #1: Direct place_oco(trade) without claim cannot POST
    def test_16_direct_place_oco_without_claim_never_posts(self):
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        for un_claimed_state in ("OCO_NOT_ATTEMPTED", "OCO_PLACEMENT_FAILED", "", None, "EXECUTING"):
            t = self._base_trade(oco_state=un_claimed_state)
            self.assertIsNone(executor.place_oco(t))
        # Also verify dry_run has NO bypass
        dry_exec = TokocryptoOrderExecutor(client, supervised=False, dry_run=True)
        self.assertIsNone(dry_exec.place_oco(self._base_trade(oco_state="OCO_NOT_ATTEMPTED")))
        client._signed_post.assert_not_called()

    # S2.1 #2: Manually setting OCO_SUBMISSION_PENDING without token cannot POST
    def test_17_pending_without_token_never_posts(self):
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        for bad_tok in (None, "", "   ", "short", "bad token spaces", True, 1234567890):
            t = self._base_trade(oco_state="OCO_SUBMISSION_PENDING", oco_claim_token=bad_tok)
            self.assertIsNone(executor.place_oco(t))
        client._signed_post.assert_not_called()

    # S2.1 #3: Wrong / locally forged token (even with OCO_SUBMISSION_PENDING set locally) cannot POST
    def test_18_wrong_or_forged_token_never_posts(self):
        trade = self._base_trade(oco_state="OCO_NOT_ATTEMPTED")
        store = _FakePostgresOcoStore([trade])
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        # Acquire a genuine claim first so DB holds real token REAL_TOK_...
        with patch("core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim):
            ok, _claimed_t, _ = executor.acquire_oco_claim(dict(trade))
            self.assertTrue(ok)

        # Attacker/buggy caller manufactures a dict with forged token matching shape rules
        forged_trade = {
            **trade,
            "oco_state": "OCO_SUBMISSION_PENDING",
            "oco_claim_token": "FORGED_TOKEN_1234567890",
        }
        with patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify):
            self.assertIsNone(executor.place_oco(forged_trade))
        client._signed_post.assert_not_called()

    # S2.1 #4: Valid token belonging to another entry_order_id cannot POST
    def test_19_token_bound_to_other_entry_order_cannot_post(self):
        trade_a = self._base_trade(entry_order_id="ENTRY_A_100", oco_state="OCO_NOT_ATTEMPTED")
        trade_b = self._base_trade(entry_order_id="ENTRY_B_200", oco_state="OCO_NOT_ATTEMPTED")
        store = _FakePostgresOcoStore([trade_a, trade_b])
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        with patch("core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim):
            ok_b, claimed_b, _ = executor.acquire_oco_claim(dict(trade_b))
            self.assertTrue(ok_b)

        # Try applying ENTRY_B_200's active token onto ENTRY_A_100
        stolen_for_a = {
            **trade_a,
            "oco_state": "OCO_SUBMISSION_PENDING",
            "oco_claim_token": claimed_b["oco_claim_token"],
        }
        with patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify):
            self.assertIsNone(executor.place_oco(stolen_for_a))
        client._signed_post.assert_not_called()

    # S2.1 #5: Stale token (cleared / superseded / finalized) cannot POST
    def test_20_stale_token_cannot_post(self):
        trade = self._base_trade(oco_state="OCO_NOT_ATTEMPTED")
        store = _FakePostgresOcoStore([trade])
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        with patch("core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim):
            ok, old_claimed, _ = executor.acquire_oco_claim(dict(trade))
            self.assertTrue(ok)

        # DB row was finalized to RECONCILIATION_REQUIRED (or superseded)
        fin = store.rpc_finalize(
            trade["entry_order_id"],
            old_claimed["oco_claim_token"],
            "RECONCILIATION_REQUIRED",
        )
        self.assertEqual(fin["status"], "FINALIZED")

        with patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify):
            self.assertIsNone(executor.place_oco(old_claimed))
        client._signed_post.assert_not_called()

    # S2.1 #6: Confirmed valid claim can POST once and only once (no replay)
    @patch("core.clients.tokocrypto_order_executor._send_toko_telegram")
    def test_21_confirmed_valid_claim_posts_exactly_once(self, _mock_tg):
        trade = self._base_trade(oco_state="OCO_NOT_ATTEMPTED")
        store = _FakePostgresOcoStore([trade])
        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)

        with patch("core.clients.tokocrypto_order_executor.claim_tokocrypto_oco_submission", side_effect=store.rpc_claim), \
             patch("core.clients.tokocrypto_order_executor.verify_tokocrypto_oco_claim", side_effect=store.rpc_verify), \
             patch("core.clients.tokocrypto_order_executor.finalize_tokocrypto_oco_claim", side_effect=store.rpc_finalize):
            ok, claimed_t, _ = executor.acquire_oco_claim(dict(trade))
            self.assertTrue(ok)

            # First submission succeeds with exactly 1 POST
            resp1 = executor.place_oco(claimed_t)
            self.assertIsNotNone(resp1)
            self.assertEqual(client._signed_post.call_count, 1)
            self.assertEqual(store.rows[trade["entry_order_id"]]["oco_state"], "EXECUTING")

            # Replay with same claimed_t is rejected (0 additional POSTs)
            resp2 = executor.place_oco(claimed_t)
            self.assertIsNone(resp2)
            self.assertEqual(client._signed_post.call_count, 1)

    # S2.1 #7: Trade #35 remains blocked even with verify/claim paths
    def test_22_trade_35_excluded_even_with_fabricated_pending_claim(self):
        from services.supabase_client import verify_tokocrypto_oco_claim

        client = self._make_client()
        executor = TokocryptoOrderExecutor(client, supervised=False, dry_run=False)
        forged_35 = self._base_trade(
            id=35,
            symbol="VIRTUAL_IDR",
            entry_order_id="926294631",
            oco_state="OCO_SUBMISSION_PENDING",
            oco_claim_token="FORGED_35_TOKEN_1234",
        )
        self.assertIsNone(executor.place_oco(forged_35))
        client._signed_post.assert_not_called()

        with patch("services.supabase_client._assert_safe_write_environment"), \
             patch("services.supabase_client.get_client") as mock_gc:
            res = verify_tokocrypto_oco_claim("926294631", "FORGED_35_TOKEN_1234")
            self.assertEqual(res["status"], "INVALID_STATE")
            mock_gc.return_value.rpc.assert_not_called()


if __name__ == "__main__":
    unittest.main()
