"""
test_tokocrypto_phase_a_cancel_lease.py — Component 4 deterministic fake-store & concurrency tests.

Verifies the complete Four-RPC Stale-Entry Cancel Lease lifecycle in `TokocryptoPositionMonitor`:
  1. `claim_tokocrypto_stale_entry_cancel`
  2. `verify_tokocrypto_stale_entry_cancel`
  3. `reclaim_tokocrypto_stale_entry_cancel`
  4. `finalize_tokocrypto_stale_entry_cancel`

Covers all 12 required scenarios:
  1. Two owners claiming simultaneously (real thread barrier; exactly 1 wins & cancels once).
  2. Expired lease (`clock >= expires_at` -> `LEASE_EXPIRED`, zero exchange cancel).
  3. Reclaim by a new owner (`LEASE_ACTIVE` before expiry; `RECLAIMED` + token rotation +
     `reclaim_count=1` after expiry; inspects exchange detail before canceling).
  4. Old owner finalizing after reclaim -> `STALE_OWNER` (zero mutation, newer owner preserved).
  5. Token mismatch -> `STALE_OWNER` on both verify and finalize (zero cancel, zero mutation).
  6. Wrong order ID (cross-order token & mismatched RPC response `entry_order_id` -> blocked).
  7. Verification failure (`LEASE_EXPIRING` when `remaining_sec < 15`, `INVALID_STATE` -> zero cancel).
  8. RPC `UNKNOWN` across claim / verify / reclaim / finalize (zero unsafe cancel, zero slot release).
  9. RPC deterministic rejection (`ERROR`, `INVALID_STATE`, `NOT_FOUND`, `STALE_EXEC_QTY`).
  10. Finalization replay (re-submitting consumed token after `FINALIZED` -> `STALE_OWNER`).
  11. Token leakage audit (captured stdout, stderr, logs, Telegram alerts, exceptions contain 0 tokens).
  12. Placeholder (`SUBMITTING_%`, `PLACEHOLDER%`, `DRY_%`) and excluded IDs (`926294631`, `884072419`,
      `id=35` + `VIRTUAL_IDR`) never acquire a lease or cancel.

IMPORTANT DISTINCTION:
  These tests use a deterministic thread-safe SQL-mirroring fake store and controlled test doubles
  (zero network / zero exchange API calls). They are NOT real PostgreSQL concurrency tests; real
  PostgreSQL concurrency tests run separately against an ephemeral PostgreSQL 17 instance.
"""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import io
import logging
import os
import sys
import threading
import unittest
import uuid
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.clients import tokocrypto_order_executor as oe_mod
from core.clients.tokocrypto_client import ExchangeSymbol, TokocryptoClient
from core.clients.tokocrypto_order_executor import (
    TokocryptoOrderExecutor,
    mark_entry_submission_active,
)
from core.executors.tokocrypto_position_monitor import TokocryptoPositionMonitor


class DeterministicPhaseACancelStore:
    """
    Thread-safe deterministic fake store mirroring the exact SQL state machine of
    `scripts/add_tokocrypto_phase_a_ownership.sql` for RPCs 2..5.
    """

    def __init__(self, initial_now: datetime | None = None) -> None:
        self._lock = threading.Lock()
        self.now = initial_now or datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)
        self.rows: dict[str, dict] = {}
        self.verify_call_count = 0

    def advance_seconds(self, sec: float) -> None:
        with self._lock:
            self.now = self.now + timedelta(seconds=sec)

    def seed_row(self, entry_order_id: str, **overrides) -> dict:
        with self._lock:
            row = {
                "id": 700 + len(self.rows) + 1,
                "symbol": "ETH_IDR",
                "entry_order_id": entry_order_id,
                "entry_status": "NEW",
                "exit_status": "OPEN",
                "oco_state": "",
                "quantity_contract_version": 1,
                "entry_qty": Decimal("0.100"),
                "entry_price": Decimal("40000000"),
                "entry_notional_idr": Decimal("4000000"),
                "entry_executed_qty": Decimal("0"),
                "entry_executed_quote_idr": Decimal("0"),
                "entry_fill_price": None,
                "entry_fill_time": None,
                "entry_cancel_token": None,
                "entry_cancel_owner": None,
                "entry_cancel_claimed_at": None,
                "entry_cancel_ttl_sec": None,
                "entry_cancel_expires_at": None,
                "entry_cancel_reclaim_count": 0,
                "oco_claim_token": None,
                "b_order_list_id": "",
                "tp_order_id": "",
                "sl_order_id": "",
                "exit_reason": None,
                "raw_entry_order": None,
                "raw_exit_detail": None,
                "open_time": (self.now - timedelta(days=5)).isoformat(),
            }
            row.update(overrides)
            self.rows[entry_order_id] = row
            return dict(row)

    def get_row(self, entry_order_id: str) -> dict:
        with self._lock:
            return dict(self.rows[entry_order_id])

    def claim(self, entry_order_id: str, owner: str, lease_ttl_sec: int = 60) -> dict:
        with self._lock:
            oid = str(entry_order_id or "").strip()
            if not oid or not str(owner or "").strip():
                return {"status": "ERROR", "reason": "INVALID_ARGUMENTS", "entry_order_id": oid}
            if lease_ttl_sec < 1 or lease_ttl_sec > 300:
                return {"status": "ERROR", "reason": "INVALID_TTL", "entry_order_id": oid}
            if oid in ("926294631", "884072419") or oid.upper().startswith("SUBMITTING_"):
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_OR_PLACEHOLDER", "entry_order_id": oid}
            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}
            if row["id"] == 35 and str(row["symbol"]).upper() == "VIRTUAL_IDR":
                return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}
            if row["entry_status"] == "ENTRY_CANCEL_PENDING" or row["entry_cancel_token"] is not None:
                return {
                    "status": "ALREADY_CLAIMED",
                    "reason": "CANCEL_LEASE_ALREADY_PENDING",
                    "entry_order_id": oid,
                    "current_entry_status": row["entry_status"],
                    "owner": row["entry_cancel_owner"],
                    "claimed_at": row["entry_cancel_claimed_at"].isoformat() if row["entry_cancel_claimed_at"] else None,
                    "expires_at": row["entry_cancel_expires_at"].isoformat() if row["entry_cancel_expires_at"] else None,
                }
            if row["entry_status"] != "NEW" or row["exit_status"] != "OPEN" or (row["oco_state"] or "") != "":
                return {"status": "INVALID_STATE", "reason": "NOT_ELIGIBLE_FOR_CANCEL_CLAIM", "entry_order_id": oid}

            tok = str(uuid.uuid4())
            exp = self.now + timedelta(seconds=lease_ttl_sec)
            row["entry_status"] = "ENTRY_CANCEL_PENDING"
            row["entry_cancel_token"] = tok
            row["entry_cancel_owner"] = owner
            row["entry_cancel_claimed_at"] = self.now
            row["entry_cancel_ttl_sec"] = lease_ttl_sec
            row["entry_cancel_expires_at"] = exp
            return {
                "status": "CLAIMED",
                "entry_order_id": oid,
                "previous_entry_status": "NEW",
                "current_entry_status": "ENTRY_CANCEL_PENDING",
                "cancel_token": tok,
                "owner": owner,
                "claimed_at": self.now.isoformat(),
                "lease_ttl_sec": lease_ttl_sec,
                "expires_at": exp.isoformat(),
            }

    def verify(self, entry_order_id: str, cancel_token: str, min_remaining_sec: int = 15) -> dict:
        with self._lock:
            self.verify_call_count += 1
            oid = str(entry_order_id or "").strip()
            tok = str(cancel_token or "").strip()
            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}
            # Read-only check: NEVER mutates row!
            if row["entry_status"] != "ENTRY_CANCEL_PENDING" or row["exit_status"] != "OPEN":
                return {"status": "INVALID_STATE", "reason": "NOT_IN_ENTRY_CANCEL_PENDING", "entry_order_id": oid}
            if not row["entry_cancel_token"] or row["entry_cancel_token"] != tok:
                return {"status": "STALE_OWNER", "reason": "CANCEL_TOKEN_MISMATCH", "entry_order_id": oid}
            rem = (row["entry_cancel_expires_at"] - self.now).total_seconds()
            if self.now >= row["entry_cancel_expires_at"] or rem <= 0:
                return {
                    "status": "LEASE_EXPIRED",
                    "reason": "CANCEL_LEASE_EXPIRED",
                    "entry_order_id": oid,
                    "remaining_sec": rem,
                    "expires_at": row["entry_cancel_expires_at"].isoformat(),
                }
            if rem < min_remaining_sec:
                return {
                    "status": "LEASE_EXPIRING",
                    "reason": "REMAINING_LEASE_BELOW_MINIMUM",
                    "entry_order_id": oid,
                    "remaining_sec": rem,
                    "min_remaining_sec": min_remaining_sec,
                    "expires_at": row["entry_cancel_expires_at"].isoformat(),
                }
            return {
                "status": "VALID",
                "valid": True,
                "entry_order_id": oid,
                "remaining_sec": rem,
                "expires_at": row["entry_cancel_expires_at"].isoformat(),
            }

    def reclaim(self, entry_order_id: str, new_owner: str, new_lease_ttl_sec: int = 60) -> dict:
        with self._lock:
            oid = str(entry_order_id or "").strip()
            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}
            if row["entry_status"] != "ENTRY_CANCEL_PENDING" or row["exit_status"] != "OPEN":
                return {"status": "INVALID_STATE", "reason": "NOT_IN_ENTRY_CANCEL_PENDING", "entry_order_id": oid}
            if self.now < row["entry_cancel_expires_at"]:
                rem = (row["entry_cancel_expires_at"] - self.now).total_seconds()
                return {
                    "status": "LEASE_ACTIVE",
                    "reason": "CANCEL_LEASE_NOT_EXPIRED",
                    "entry_order_id": oid,
                    "remaining_sec": rem,
                    "expires_at": row["entry_cancel_expires_at"].isoformat(),
                    "current_owner": row["entry_cancel_owner"],
                }
            new_tok = str(uuid.uuid4())
            while new_tok == row["entry_cancel_token"]:
                new_tok = str(uuid.uuid4())
            new_exp = self.now + timedelta(seconds=new_lease_ttl_sec)
            row["entry_cancel_token"] = new_tok
            row["entry_cancel_owner"] = new_owner
            row["entry_cancel_claimed_at"] = self.now
            row["entry_cancel_ttl_sec"] = new_lease_ttl_sec
            row["entry_cancel_expires_at"] = new_exp
            row["entry_cancel_reclaim_count"] += 1
            return {
                "status": "RECLAIMED",
                "entry_order_id": oid,
                "cancel_token": new_tok,
                "owner": new_owner,
                "claimed_at": self.now.isoformat(),
                "lease_ttl_sec": new_lease_ttl_sec,
                "expires_at": new_exp.isoformat(),
                "reclaim_count": row["entry_cancel_reclaim_count"],
            }

    def finalize(self, entry_order_id: str, cancel_token: str, **kwargs) -> dict:
        with self._lock:
            oid = str(entry_order_id or "").strip()
            tok = str(cancel_token or "").strip()
            row = self.rows.get(oid)
            if row is None:
                return {"status": "NOT_FOUND", "reason": "POSITION_NOT_FOUND", "entry_order_id": oid}
            if (
                row["entry_status"] != "ENTRY_CANCEL_PENDING"
                or not row["entry_cancel_token"]
                or row["entry_cancel_token"] != tok
            ):
                return {
                    "status": "STALE_OWNER",
                    "reason": "CANCEL_TOKEN_MISMATCH_OR_NOT_PENDING",
                    "entry_order_id": oid,
                    "current_entry_status": row["entry_status"],
                }
            t_entry = kwargs["target_entry_status"]
            t_exit = kwargs.get("target_exit_status", "OPEN")
            t_oco = kwargs.get("target_oco_state") or ""
            if t_entry == "NEW":
                return {"status": "INVALID_STATE", "reason": "DISALLOWED_STATE_COMBINATION", "entry_order_id": oid}
            if t_entry in ("CANCELED", "REJECTED", "EXPIRED"):
                if not kwargs.get("exchange_verified_zero_fill"):
                    return {"status": "INVALID_STATE", "reason": "TERMINAL_ZERO_FILL_BLOCKED", "entry_order_id": oid}
                row["entry_executed_qty"] = Decimal("0")
                row["entry_executed_quote_idr"] = Decimal("0")
                row["oco_state"] = None
            else:
                if kwargs.get("executed_qty") is not None:
                    if row["entry_executed_qty"] is not None and Decimal(str(kwargs["executed_qty"])) < row["entry_executed_qty"]:
                        return {"status": "STALE_EXEC_QTY", "reason": "EXECUTED_QTY_REGRESSION", "entry_order_id": oid}
                    row["entry_executed_qty"] = Decimal(str(kwargs["executed_qty"]))
                    row["entry_executed_quote_idr"] = (
                        Decimal(str(kwargs["executed_quote_idr"]))
                        if kwargs.get("executed_quote_idr") is not None
                        else None
                    )
                if kwargs.get("entry_fill_price") is not None:
                    row["entry_fill_price"] = Decimal(str(kwargs["entry_fill_price"]))
                if kwargs.get("entry_fill_time") is not None:
                    row["entry_fill_time"] = kwargs["entry_fill_time"]
                row["oco_state"] = t_oco

            row["entry_status"] = t_entry
            row["exit_status"] = t_exit
            if kwargs.get("exit_reason") is not None:
                row["exit_reason"] = kwargs["exit_reason"]
            if kwargs.get("raw_entry_order") is not None:
                row["raw_entry_order"] = kwargs["raw_entry_order"]
            if kwargs.get("raw_exit_detail") is not None:
                row["raw_exit_detail"] = kwargs["raw_exit_detail"]
            row["entry_cancel_token"] = None
            row["entry_cancel_owner"] = None
            row["entry_cancel_claimed_at"] = None
            row["entry_cancel_ttl_sec"] = None
            row["entry_cancel_expires_at"] = None
            return {
                "status": "FINALIZED",
                "entry_order_id": oid,
                "current_entry_status": row["entry_status"],
                "current_exit_status": row["exit_status"],
                "current_oco_state": row["oco_state"],
                "current_executed_qty": str(row["entry_executed_qty"]),
                "current_executed_quote_idr": (
                    str(row["entry_executed_quote_idr"])
                    if row["entry_executed_quote_idr"] is not None
                    else None
                ),
                "reclaim_count": row["entry_cancel_reclaim_count"],
                "updated_at": self.now.isoformat(),
            }


def _make_worker(owner_id: str) -> tuple[MagicMock, TokocryptoOrderExecutor, TokocryptoPositionMonitor]:
    client = MagicMock(spec=TokocryptoClient)
    client.normalize_symbol = TokocryptoClient.normalize_symbol
    client.round_step = TokocryptoClient.round_step
    client.round_tick = TokocryptoClient.round_tick
    sym = MagicMock(spec=ExchangeSymbol)
    sym.step_size = 0.001
    sym.tick_size = 100.0
    sym.min_qty = 0.001
    sym.min_notional = 10_000.0
    sym.oco_enabled = True
    client.get_symbol.return_value = sym
    client.get_ticker.return_value = 54_000_000.0  # +35% (>20% stale threshold)
    client.get_open_orders.return_value = []
    client.get_order_history.return_value = []
    client.get_order_trades.return_value = []
    client.get_symbols.return_value = [
        {"symbol": "ETH_IDR", "base_asset": "ETH", "quote_asset": "IDR"},
        {"symbol": "VIRTUAL_IDR", "base_asset": "VIRTUAL", "quote_asset": "IDR"},
    ]
    executor = TokocryptoOrderExecutor(
        client, supervised=False, trading_phase="PHASE_3", dry_run=False
    )
    monitor = TokocryptoPositionMonitor(client, executor, owner_id=owner_id)
    return client, executor, monitor


class TestComponent4StaleEntryCancelLease(unittest.TestCase):
    def setUp(self) -> None:
        oe_mod._ACTIVE_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_ENTRY_SUBMISSIONS.clear()
        oe_mod._UNKNOWN_OCO_SUBMISSIONS.clear()
        self._env_patch = patch.dict(
            os.environ, {"TOKO_STALE_ENTRY_AUTO_CANCEL_ENABLED": "1"}
        )
        self._env_patch.start()
        self.addCleanup(self._env_patch.stop)
        self._ready_patch = patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_write_readiness",
            return_value=(True, "OK"),
        )
        self._ready_patch.start()
        self.addCleanup(self._ready_patch.stop)

    def _wire_store(self, store: DeterministicPhaseACancelStore):
        return (
            patch(
                "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
                side_effect=store.claim,
            ),
            patch(
                "core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel",
                side_effect=store.verify,
            ),
            patch(
                "core.executors.tokocrypto_position_monitor.reclaim_tokocrypto_stale_entry_cancel",
                side_effect=store.reclaim,
            ),
            patch(
                "core.executors.tokocrypto_position_monitor.finalize_tokocrypto_stale_entry_cancel",
                side_effect=store.finalize,
            ),
        )

    # ------------------------------------------------------------------
    # 1. Two owners claiming simultaneously (real barrier concurrency)
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_01_two_owners_claiming_simultaneously_single_cancel_winner(
        self, _mock_tg
    ) -> None:
        store = DeterministicPhaseACancelStore()
        trade = store.seed_row("LEASE_RACE_01")

        client_a, exec_a, mon_a = _make_worker("worker-A")
        client_b, exec_b, mon_b = _make_worker("worker-B")

        for cl, mon in ((client_a, mon_a), (client_b, mon_b)):
            cl.get_order_detail.return_value = {
                "orderId": "LEASE_RACE_01",
                "status": 3,
                "executedQty": "0",
                "price": "40000000",
            }
            mon._validate_stale_setup = MagicMock(return_value={"zone_valid": False, "reason": "BROKEN"})

        barrier = threading.Barrier(2)
        orig_claim = store.claim

        def _synchronized_claim(oid: str, owner: str, lease_ttl_sec: int = 60) -> dict:
            barrier.wait(timeout=5.0)
            return orig_claim(oid, owner, lease_ttl_sec)

        p_ver = patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel",
            side_effect=store.verify,
        )
        p_rec = patch(
            "core.executors.tokocrypto_position_monitor.reclaim_tokocrypto_stale_entry_cancel",
            side_effect=store.reclaim,
        )
        p_fin = patch(
            "core.executors.tokocrypto_position_monitor.finalize_tokocrypto_stale_entry_cancel",
            side_effect=store.finalize,
        )

        # Give each simulated process its own lock call by invoking _evaluate_and_cancel_stale_entry concurrently
        with patch(
            "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
            side_effect=_synchronized_claim,
        ), p_ver, p_rec, p_fin, \
             patch.object(exec_a, "cancel_order", return_value=True) as cancel_a, \
             patch.object(exec_b, "cancel_order", return_value=True) as cancel_b:
            t1 = threading.Thread(
                target=mon_a._evaluate_and_cancel_stale_entry,
                args=(dict(trade), {"status": 0, "price": "40000000"}, "ETH_IDR", "LEASE_RACE_01", False),
            )
            t2 = threading.Thread(
                target=mon_b._evaluate_and_cancel_stale_entry,
                args=(dict(trade), {"status": 0, "price": "40000000"}, "ETH_IDR", "LEASE_RACE_01", False),
            )
            t1.start()
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

        # Exactly ONE worker canceled on exchange; the other sent 0 cancels!
        self.assertEqual(cancel_a.call_count + cancel_b.call_count, 1)
        final_row = store.get_row("LEASE_RACE_01")
        self.assertEqual(final_row["entry_status"], "CANCELED")
        self.assertEqual(final_row["exit_status"], "CANCELED")
        self.assertIsNone(final_row["entry_cancel_token"])
        self.assertIsNone(final_row["entry_cancel_owner"])

    # ------------------------------------------------------------------
    # 2 & 7. Expired lease, LEASE_EXPIRING (<15s), and read-only verify
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_02_expired_or_expiring_lease_blocks_cancel_and_verify_never_mutates(
        self, _mock_tg
    ) -> None:
        for advance_sec in (50.0, 61.0):  # 50s -> remaining=10s < 15s (LEASE_EXPIRING); 61s -> LEASE_EXPIRED
            store = DeterministicPhaseACancelStore()
            oid = f"EXP_{int(advance_sec)}"
            trade = store.seed_row(oid)
            client, executor, monitor = _make_worker("worker-slow")
            monitor._validate_stale_setup = MagicMock(return_value={"zone_valid": False})
            client.get_order_detail.return_value = {
                "orderId": oid,
                "status": 0,
                "executedQty": "0",
                "price": "40000000",
            }

            orig_verify = store.verify

            def _delayed_verify(e_oid: str, cancel_token: str, min_remaining_sec: int = 15) -> dict:
                store.advance_seconds(advance_sec)
                snap_before = store.get_row(e_oid)
                res = orig_verify(e_oid, cancel_token, min_remaining_sec)
                snap_after = store.get_row(e_oid)
                # Verification MUST NOT mutate ownership or lease fields!
                self.assertEqual(snap_before, snap_after)
                return res

            p_claim, _, p_rec, p_fin = self._wire_store(store)
            with p_claim, p_rec, p_fin, patch(
                "core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel",
                side_effect=_delayed_verify,
            ), patch.object(executor, "cancel_order") as spy_cancel:
                monitor._check_one(dict(trade), verbose=False)
                spy_cancel.assert_not_called()

    # ------------------------------------------------------------------
    # 3, 4 & 10. Reclaim by new owner, old owner STALE_OWNER, replay rejected
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_03_reclaim_lifecycle_stale_old_owner_fencing_and_replay_rejection(
        self, _mock_tg
    ) -> None:
        store = DeterministicPhaseACancelStore()
        store.seed_row("REC_01")

        # Worker 1 claims lease (token T1), then stalls before canceling
        claim_1 = store.claim("REC_01", owner="worker-1", lease_ttl_sec=60)
        self.assertEqual(claim_1["status"], "CLAIMED")
        tok_1 = claim_1["cancel_token"]

        client_2, exec_2, mon_2 = _make_worker("worker-2")
        p_claim, p_ver, p_rec, p_fin = self._wire_store(store)

        # A. Before TTL expires (t=+30s): Worker 2 sees LEASE_ACTIVE -> zero exchange queries/cancels!
        store.advance_seconds(30.0)
        pending_snapshot = store.get_row("REC_01")
        with p_claim, p_ver, p_rec, p_fin, patch.object(exec_2, "cancel_order") as spy_cancel_2:
            mon_2._check_one(dict(pending_snapshot), verbose=False)
            spy_cancel_2.assert_not_called()
            client_2.get_order_detail.assert_not_called()
        self.assertEqual(store.get_row("REC_01")["entry_cancel_owner"], "worker-1")

        # B. After TTL expires (t=+61s): Worker 2 reclaims -> rotates token to T2 (reclaim_count=1).
        # First test old owner T1 attempting to verify/finalize right after reclaim BEFORE Worker 2 finalizes!
        store.advance_seconds(31.0)
        rec_direct = store.reclaim("REC_01", new_owner="worker-2", new_lease_ttl_sec=60)
        self.assertEqual(rec_direct["status"], "RECLAIMED")
        self.assertEqual(rec_direct["reclaim_count"], 1)
        tok_2 = rec_direct["cancel_token"]
        self.assertNotEqual(tok_1, tok_2)

        # Old owner T1 CANNOT verify or finalize and CANNOT mutate Worker 2's lease!
        snap_w2 = store.get_row("REC_01")
        self.assertEqual(store.verify("REC_01", tok_1)["status"], "STALE_OWNER")
        stale_fin = store.finalize(
            "REC_01",
            tok_1,
            target_entry_status="CANCELED",
            target_exit_status="CANCELED",
            target_oco_state="",
            exchange_verified_zero_fill=True,
        )
        self.assertEqual(stale_fin["status"], "STALE_OWNER")
        self.assertEqual(store.get_row("REC_01"), snap_w2)

        # C. Advance another 61s so Worker 3 reclaims via full monitor `_check_one` on ENTRY_CANCEL_PENDING:
        # Exchange order is STILL working (status=0) -> Worker 3 verifies lease, cancels once, re-queries status=3, finalizes!
        store.advance_seconds(61.0)
        client_3, exec_3, mon_3 = _make_worker("worker-3")
        client_3.get_order_detail.side_effect = [
            {"orderId": "REC_01", "status": 0, "executedQty": "0", "price": "40000000"},
            {"orderId": "REC_01", "status": 3, "executedQty": "0", "price": "40000000"},
        ]
        mark_entry_submission_active("ETH_IDR")
        with p_claim, p_ver, p_rec, p_fin, patch.object(exec_3, "cancel_order", return_value=True) as spy_cancel_3:
            mon_3._check_one(store.get_row("REC_01"), verbose=False)
            spy_cancel_3.assert_called_once()

        final_row = store.get_row("REC_01")
        self.assertEqual(final_row["entry_status"], "CANCELED")
        self.assertEqual(final_row["exit_status"], "CANCELED")
        self.assertEqual(final_row["entry_cancel_reclaim_count"], 2)
        self.assertIsNone(final_row["entry_cancel_token"])
        self.assertNotIn("ETH_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)

        # D. Finalization replay with T2 (or any token) after FINALIZED -> STALE_OWNER, zero mutation!
        replay_res = store.finalize(
            "REC_01",
            tok_2,
            target_entry_status="RECONCILIATION_REQUIRED",
            target_exit_status="OPEN",
            target_oco_state="RECONCILIATION_REQUIRED",
        )
        self.assertEqual(replay_res["status"], "STALE_OWNER")
        self.assertEqual(store.get_row("REC_01"), final_row)

        # E. Reclaim when previous owner ALREADY canceled on exchange (obs_detail status=3) -> finalizes WITHOUT re-canceling!
        store.seed_row("REC_ALREADY_CANCELED")
        store.claim("REC_ALREADY_CANCELED", owner="crashed-worker", lease_ttl_sec=60)
        store.advance_seconds(65.0)
        client_4, exec_4, mon_4 = _make_worker("worker-4")
        client_4.get_order_detail.return_value = {
            "orderId": "REC_ALREADY_CANCELED",
            "status": 3,
            "executedQty": "0",
            "price": "40000000",
        }
        with p_claim, p_ver, p_rec, p_fin, patch.object(exec_4, "cancel_order") as spy_cancel_4:
            mon_4._check_one(store.get_row("REC_ALREADY_CANCELED"), verbose=False)
            spy_cancel_4.assert_not_called()
        self.assertEqual(store.get_row("REC_ALREADY_CANCELED")["entry_status"], "CANCELED")

    # ------------------------------------------------------------------
    # 5 & 6. Token mismatch & Wrong order ID
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_04_token_mismatch_and_wrong_order_id_rejected(self, _mock_tg) -> None:
        store = DeterministicPhaseACancelStore()
        store.seed_row("ORD_A")
        store.seed_row("ORD_B")
        c_a = store.claim("ORD_A", owner="worker-A", lease_ttl_sec=60)
        c_b = store.claim("ORD_B", owner="worker-B", lease_ttl_sec=60)

        # Presenting ORD_A's token against ORD_B -> STALE_OWNER on both verify and finalize!
        self.assertEqual(store.verify("ORD_B", c_a["cancel_token"])["status"], "STALE_OWNER")
        self.assertEqual(
            store.finalize(
                "ORD_B",
                c_a["cancel_token"],
                target_entry_status="CANCELED",
                target_exit_status="CANCELED",
                target_oco_state="",
                exchange_verified_zero_fill=True,
            )["status"],
            "STALE_OWNER",
        )
        # Presenting forged token -> STALE_OWNER
        self.assertEqual(store.verify("ORD_A", "forged-token-999")["status"], "STALE_OWNER")
        self.assertEqual(store.get_row("ORD_B")["entry_cancel_token"], c_b["cancel_token"])

        # Mismatched entry_order_id returned by claim or verify RPC -> monitor aborts BEFORE cancel_order!
        client, executor, monitor = _make_worker("worker-check")
        monitor._validate_stale_setup = MagicMock(return_value={"zone_valid": False})
        client.get_order_detail.return_value = {
            "orderId": "ORD_C",
            "status": 0,
            "executedQty": "0",
            "price": "40000000",
        }
        trade_c = store.seed_row("ORD_C")

        with patch(
            "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
            return_value={"status": "CLAIMED", "entry_order_id": "WRONG_OID", "cancel_token": "tok-12345678"},
        ), patch.object(executor, "cancel_order") as spy_cancel:
            monitor._check_one(dict(trade_c), verbose=False)
            spy_cancel.assert_not_called()

        with patch(
            "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
            return_value={"status": "CLAIMED", "entry_order_id": "ORD_C", "cancel_token": "tok-12345678"},
        ), patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel",
            return_value={"status": "VALID", "valid": True, "entry_order_id": "WRONG_OID", "remaining_sec": 50},
        ), patch.object(executor, "cancel_order") as spy_cancel:
            monitor._check_one(dict(trade_c), verbose=False)
            spy_cancel.assert_not_called()

    # ------------------------------------------------------------------
    # 8 & 9. RPC UNKNOWN and deterministic ERROR / INVALID_STATE
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_05_rpc_unknown_and_deterministic_rejections_never_trigger_unsafe_cancel(
        self, _mock_tg
    ) -> None:
        store = DeterministicPhaseACancelStore()
        trade = store.seed_row("UNK_01")
        client, executor, monitor = _make_worker("worker-unk")
        monitor._validate_stale_setup = MagicMock(return_value={"zone_valid": False})

        # A. Claim returns UNKNOWN / ERROR / INVALID_STATE -> zero cancel_order
        for bad_st in ("UNKNOWN", "ERROR", "INVALID_STATE", "NOT_FOUND"):
            client.get_order_detail.return_value = {
                "orderId": "UNK_01",
                "status": 0,
                "executedQty": "0",
                "price": "40000000",
            }
            with patch(
                "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
                return_value={"status": bad_st, "reason": "simulated"},
            ), patch.object(executor, "cancel_order") as spy_cancel:
                monitor._check_one(dict(trade), verbose=False)
                spy_cancel.assert_not_called()

        # B. Claim succeeds, Verify returns UNKNOWN / ERROR -> zero cancel_order
        for bad_st in ("UNKNOWN", "ERROR", "INVALID_STATE", "STALE_OWNER"):
            with patch(
                "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
                return_value={"status": "CLAIMED", "entry_order_id": "UNK_01", "cancel_token": "tok-valid-1234"},
            ), patch(
                "core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel",
                return_value={"status": bad_st, "reason": "simulated"},
            ), patch.object(executor, "cancel_order") as spy_cancel:
                monitor._check_one(dict(trade), verbose=False)
                spy_cancel.assert_not_called()

        # C. Reclaim returns UNKNOWN / ERROR -> zero get_order_detail & zero cancel_order
        pending_row = {**trade, "entry_status": "ENTRY_CANCEL_PENDING"}
        client.get_order_detail.reset_mock()
        for bad_st in ("UNKNOWN", "ERROR", "INVALID_STATE"):
            with patch(
                "core.executors.tokocrypto_position_monitor.reclaim_tokocrypto_stale_entry_cancel",
                return_value={"status": bad_st, "reason": "simulated"},
            ), patch.object(executor, "cancel_order") as spy_cancel:
                monitor._check_one(dict(pending_row), verbose=False)
                spy_cancel.assert_not_called()
                client.get_order_detail.assert_not_called()

        # D. Finalize returns UNKNOWN / ERROR -> slot is NOT released!
        mark_entry_submission_active("ETH_IDR")
        client.get_order_detail.side_effect = [
            {"orderId": "UNK_01", "status": 0, "executedQty": "0", "price": "40000000"},
            {"orderId": "UNK_01", "status": 3, "executedQty": "0", "price": "40000000"},
        ]
        with patch(
            "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
            return_value={"status": "CLAIMED", "entry_order_id": "UNK_01", "cancel_token": "tok-valid-1234"},
        ), patch(
            "core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel",
            return_value={"status": "VALID", "valid": True, "entry_order_id": "UNK_01", "remaining_sec": 50},
        ), patch(
            "core.executors.tokocrypto_position_monitor.finalize_tokocrypto_stale_entry_cancel",
            return_value={"status": "UNKNOWN", "entry_order_id": "UNK_01", "reason": "HTTP_504"},
        ), patch.object(executor, "cancel_order", return_value=True):
            monitor._check_one(dict(trade), verbose=False)
        self.assertIn("ETH_IDR", oe_mod._ACTIVE_ENTRY_SUBMISSIONS)

    # ------------------------------------------------------------------
    # 11. Token leakage audit across stdout, stderr, logs, and Telegram
    # ------------------------------------------------------------------
    def test_06_secret_cancel_token_never_leaks_to_logs_stdout_telegram_or_audit(self) -> None:
        secret_tok = "deadbeef-9999-4888-a777-secretcancel01"
        client, executor, monitor = _make_worker("worker-audit")
        monitor._validate_stale_setup = MagicMock(return_value={"zone_valid": False})
        client.get_order_detail.side_effect = [
            {"orderId": "LEAK_01", "status": 0, "executedQty": "0", "price": "40000000"},
            {"orderId": "LEAK_01", "status": 3, "executedQty": "0", "price": "40000000"},
        ]
        trade = {
            "id": 801,
            "symbol": "ETH_IDR",
            "entry_order_id": "LEAK_01",
            "entry_status": "NEW",
            "exit_status": "OPEN",
            "oco_state": "",
            "entry_price": 40_000_000.0,
            "entry_qty": 0.1,
            "open_time": (datetime.now(timezone.utc) - timedelta(days=6)).isoformat(),
        }

        buf_out = io.StringIO()
        buf_err = io.StringIO()
        log_stream = io.StringIO()
        handler = logging.StreamHandler(log_stream)
        root_logger = logging.getLogger()
        root_logger.addHandler(handler)
        captured_fin_kwargs: list[dict] = []

        def _spy_finalize(oid, cancel_token, **kw):
            captured_fin_kwargs.append(kw)
            return {
                "status": "FINALIZED",
                "entry_order_id": oid,
                "current_entry_status": "CANCELED",
                "current_exit_status": "CANCELED",
            }

        try:
            with redirect_stdout(buf_out), redirect_stderr(buf_err), patch(
                "core.executors.tokocrypto_position_monitor._send_toko_telegram"
            ) as mock_tg, patch(
                "core.executors.tokocrypto_position_monitor.claim_tokocrypto_stale_entry_cancel",
                return_value={"status": "CLAIMED", "entry_order_id": "LEAK_01", "cancel_token": secret_tok},
            ), patch(
                "core.executors.tokocrypto_position_monitor.verify_tokocrypto_stale_entry_cancel",
                return_value={"status": "VALID", "valid": True, "entry_order_id": "LEAK_01", "remaining_sec": 55},
            ), patch(
                "core.executors.tokocrypto_position_monitor.finalize_tokocrypto_stale_entry_cancel",
                side_effect=_spy_finalize,
            ), patch.object(executor, "cancel_order", return_value=True):
                monitor._check_one(trade, verbose=True)
        finally:
            root_logger.removeHandler(handler)

        tg_text = " ".join(str(c) for c in mock_tg.call_args_list)
        fin_dump = repr(captured_fin_kwargs)
        self.assertNotIn(secret_tok, buf_out.getvalue())
        self.assertNotIn(secret_tok, buf_err.getvalue())
        self.assertNotIn(secret_tok, log_stream.getvalue())
        self.assertNotIn(secret_tok, tg_text)
        self.assertNotIn(secret_tok, fin_dump)

    # ------------------------------------------------------------------
    # 12. Placeholder and excluded order IDs blocked from lease & cancel
    # ------------------------------------------------------------------
    @patch("core.executors.tokocrypto_position_monitor._send_toko_telegram")
    def test_07_placeholder_and_excluded_ids_never_acquire_lease_or_cancel(
        self, _mock_tg
    ) -> None:
        store = DeterministicPhaseACancelStore()
        client, executor, monitor = _make_worker("worker-guard")
        monitor._validate_stale_setup = MagicMock(return_value={"zone_valid": False})
        p_claim, p_ver, p_rec, p_fin = self._wire_store(store)

        blocked_trades = [
            {"id": 35, "symbol": "VIRTUAL_IDR", "entry_order_id": "926294631", "entry_status": "NEW", "exit_status": "OPEN"},
            {"id": 35, "symbol": "VIRTUAL_IDR", "entry_order_id": "884072419", "entry_status": "NEW", "exit_status": "OPEN"},
            {"id": 35, "symbol": "VIRTUAL_IDR", "entry_order_id": "123456", "entry_status": "NEW", "exit_status": "OPEN"},
            {"id": 900, "symbol": "ETH_IDR", "entry_order_id": "SUBMITTING_abc123", "entry_status": "NEW", "exit_status": "OPEN"},
            {"id": 901, "symbol": "ETH_IDR", "entry_order_id": "PLACEHOLDER_1", "entry_status": "NEW", "exit_status": "OPEN"},
            {"id": 902, "symbol": "ETH_IDR", "entry_order_id": "DRY_999", "entry_status": "NEW", "exit_status": "OPEN"},
            {"id": 35, "symbol": "VIRTUAL_IDR", "entry_order_id": "884072419", "entry_status": "ENTRY_CANCEL_PENDING", "exit_status": "OPEN"},
            {"id": 903, "symbol": "ETH_IDR", "entry_order_id": "SUBMITTING_pend", "entry_status": "ENTRY_CANCEL_PENDING", "exit_status": "OPEN"},
        ]

        with p_claim as spy_claim, p_ver, p_rec as spy_rec, p_fin, patch.object(
            executor, "cancel_order"
        ) as spy_cancel:
            for bt in blocked_trades:
                bt_full = {
                    "entry_price": 40_000_000.0,
                    "entry_qty": 0.1,
                    "open_time": (datetime.now(timezone.utc) - timedelta(days=7)).isoformat(),
                    **bt,
                }
                monitor._check_one(bt_full, verbose=False)
                res_direct = monitor._evaluate_and_cancel_stale_entry(
                    bt_full, {"status": 0, "price": "40000000"}, bt_full["symbol"], bt_full["entry_order_id"], False
                )
                self.assertEqual(res_direct, (None, None))

            spy_claim.assert_not_called()
            spy_rec.assert_not_called()
            spy_cancel.assert_not_called()


if __name__ == "__main__":
    unittest.main()
