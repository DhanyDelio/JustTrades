"""
ml/confirm_spot_n195.py
=======================
Pre-Registered Out-of-Sample Confirmation Evaluator for Spot ML (Post-N=195).

Implements the locked confirmation protocol from:
  - ml/specs/spot_confirmation_rule_n195.json (v1.4.0)
  - ml/specs/spot_frozen_spec_n195.json (v1.1.0)

Core Guarantees:
1. Frozen Training Set:
   - Verifies SHA-256 of ml/snapshots/spot_trades_snapshot_20261024.json.
   - Extracts the exact 299 clean resolved rows (Effective N = 195 clusters).
   - Trains baseline_v2, baseline_v2 + btc_momentum (Primary), and
     baseline_v2 + own_symbol_1d_trend (Exploratory Secondary) strictly ONCE.
2. Strict Confirmation Pool Admission & Fixed Cluster Cohort (v1.4.0):
   - Boundary: id > 371 AND created_at > '2026-10-24T17:01:23Z'.
   - Stage 1 cohort = exact first 75 clusters ordered by cluster entry (min(entry_fill_time)).
   - Stage 2 cohort = exact first 150 clusters ordered by cluster entry (min(entry_fill_time)).
   - Formal evaluation is permitted ONLY when >= 90% of canonical filled trades inside
     the fixed cluster cohort are resolved (TP_HIT or SL_HIT); remaining unresolved (OPEN)
     fills (<= 10%) are reported as censored with win/loss sensitivity bounds.
   - Provenance exclusion: exit_reason not in SPOT_EXCLUDED_EXIT_REASONS.
   - Strict protection contract: oco_placed is True AND oco_reconciliation_status
     not in EXCLUDED_RECONCILIATION_STATES (excludes TP_ONLY, SL_ONLY, UNPROTECTED,
     EMERGENCY_CLOSED, UNPROTECTED_SL_BREACH, UNPROTECTED_TP_BREACH, RECONCILIATION_REQUIRED).
3. Two-Stage Decision Gate:
   - < 75 new clusters (e.g. Effective N = 225, ~30 new clusters): DESCRIPTIVE_ONLY.
   - >= 75 and < 150 new clusters (Stage 1):
       * Delta AUC vs baseline_v2 > 0.0
       * Placebo circular shift p-value < 0.05 (1,000 shifts, min 3-day / 18-candle offset)
       * Daily time-block bootstrap 95% CI lower bound > 0.0 (min 14 daily blocks)
     If all 3 met -> SUPPORTED; otherwise -> INCONCLUSIVE (proceed to >= 150 new clusters).
   - >= 150 new clusters (Stage 2, tightened thresholds):
       * Delta AUC vs baseline_v2 > 0.0
       * Placebo circular shift p-value < 0.025 (one-sided)
       * Daily time-block bootstrap 97.5% CI lower bound > 0.0 (1.25th percentile > 0.0)
4. Secondary Sensitivity (Wick-Fill Flag):
   - Locked definition on 1m klines around entry_fill_time:
       (max(open, close_prev) - low) / max(open, close_prev) >= 0.03 on the 1m fill candle
       AND (close_next - low) / (max(open, close_prev) - low) >= 0.50 on the next 1m candle.
   - Evaluates the non-wick subset (is_wick_fill == False) as a secondary sensitivity
     report without overriding the primary decision gate.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import warnings
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

import numpy as np
import pandas as pd
import requests
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from ml.train_spot_checkpoint_n195 import (
    CANDLE_MS,
    compute_btc_momentum,
    compute_ece,
    compute_own_symbol_1d_trend,
    fetch_btc_4h_map,
    fetch_symbol_4h_map,
)

SEP = "=" * 78
RULE_FILE = ROOT / "ml" / "specs" / "spot_confirmation_rule_n195.json"
FROZEN_SPEC_FILE = ROOT / "ml" / "specs" / "spot_frozen_spec_n195.json"
SNAPSHOT_FILE = ROOT / "ml" / "snapshots" / "spot_trades_snapshot_20261024.json"
SNAPSHOT_1M_CACHE_FILE = ROOT / "ml" / "cache" / "spot_1m_fill_klines_n195.json"
MAINNET_1M_CACHE_FILE = ROOT / "ml" / "cache" / "spot_1m_mainnet_klines_n195.json"
POST_N195_1M_CACHE_DIR = ROOT / "ml" / "cache" / "klines_1m_fills"
POST_N195_MAINNET_1M_CACHE_DIR = ROOT / "ml" / "cache" / "klines_1m_mainnet_fills"
RUN_LOG_FILE = ROOT / "ml" / "confirm_runs.jsonl"
EXPECTED_SNAPSHOT_SHA256 = "15b892cf3385123e843afc0ba13c34ad6d6831ec890ca93a04e474deb7d3c4eb"

BOUNDARY_ID = 371
BOUNDARY_CREATED_AT_UTC = pd.Timestamp("2026-10-24T17:01:23Z")

SPOT_EXCLUDED_EXIT_REASONS = {
    "PRICE_GUARD_SL",
    "UNPROTECTED_SL_BREACH",
    "UNPROTECTED_TP_BREACH",
    "OCO_STUCK_MANUAL_RESOLUTION",
    "EMERGENCY_CLOSED",
    "RECOVERED_SL_HIT",
    "STALE_SETUP_CANCELLED",
}

EXCLUDED_RECONCILIATION_STATES = {
    "TP_ONLY",
    "SL_ONLY",
    "UNPROTECTED",
    "EMERGENCY_CLOSED",
    "UNPROTECTED_SL_BREACH",
    "UNPROTECTED_TP_BREACH",
    "RECONCILIATION_REQUIRED",
}


# ---------------------------------------------------------------------------
# Frozen Pipeline Builders (Invariance Constraints)
# ---------------------------------------------------------------------------

def make_pipe() -> Pipeline:
    """Frozen base model pipeline from spot_frozen_spec_n195.json."""
    return Pipeline([
        ("scaler", StandardScaler()),
        ("lr", LogisticRegression(
            max_iter=1000,
            solver="lbfgs",
            C=1.0,
            class_weight="balanced",
            random_state=42,
        )),
    ])


def build_X(df: pd.DataFrame, extra_cols: list[str]) -> pd.DataFrame:
    """Frozen feature matrix builder for baseline_v2 and candidate extensions."""
    base = ["zone_touches", "planned_rr", "risk_pct", "atr_pct_at_entry"]
    cols = base + extra_cols
    cat = pd.get_dummies(
        df["zone_type"].fillna("T1").astype(str), prefix="zone_type", drop_first=True
    )
    X = pd.concat([
        df[cols].apply(pd.to_numeric, errors="coerce").fillna(0.0), cat
    ], axis=1)
    return X


def align_train_test_X(X_train: pd.DataFrame, X_test: pd.DataFrame) -> pd.DataFrame:
    """Align test feature columns strictly to training feature columns."""
    return X_test.reindex(columns=X_train.columns, fill_value=0.0)


def assign_cluster_group(df: pd.DataFrame) -> pd.Series:
    """Assign cluster key using correlation_cluster_id or singleton row ID."""
    def _grp(r: pd.Series) -> str:
        cid = r.get("correlation_cluster_id")
        return str(cid) if cid and pd.notna(cid) else f"single_{r['id']}"

    return df.apply(_grp, axis=1)


# ---------------------------------------------------------------------------
# Locked Wick-Fill Detector (Secondary Sensitivity)
# ---------------------------------------------------------------------------

def is_wick_fill_from_1m_klines(
    entry_fill_ms: int,
    klines_1m: list[list[Any]],
    source: str = "testnet",
) -> dict[str, Any]:
    """
    Evaluate locked wick-fill definition on 1m klines around entry_fill_time (Testnet only):
      1) (max(open, close_prev) - low) / max(open, close_prev) >= 0.03 on the 1m fill candle
      2) (close_next - low) / (max(open, close_prev) - low) >= 0.50 on the next 1m candle

    No Mainnet fallback: if `source != "testnet"` or 1m klines are missing/incomplete,
    fails open (gagal-terbuka) with `wick = "tidak diketahui"` and `is_wick_fill = False`.
    """
    if source != "testnet" or not entry_fill_ms or not klines_1m:
        return {
            "kline_found": False,
            "source": source if (entry_fill_ms and klines_1m) else (source if source != "testnet" else "none"),
            "wick": "tidak diketahui",
            "is_wick_fill": False,
            "drop_pct": np.nan,
            "rebound_frac": np.nan,
        }

    candle_open = (int(entry_fill_ms) // 60000) * 60000
    kmap = {int(k[0]): k for k in klines_1m}
    c_prev = kmap.get(candle_open - 60000)
    c_fill = kmap.get(candle_open)
    c_next = kmap.get(candle_open + 60000)

    if not c_prev or not c_fill or not c_next:
        return {
            "kline_found": False,
            "source": source,
            "wick": "tidak diketahui",
            "is_wick_fill": False,
            "drop_pct": np.nan,
            "rebound_frac": np.nan,
        }

    open_fill = float(c_fill[1])
    low_fill = float(c_fill[3])
    close_prev = float(c_prev[4])
    close_next = float(c_next[4])

    ref_top = max(open_fill, close_prev)
    depth = ref_top - low_fill
    drop_pct = (depth / ref_top) if ref_top > 0 else 0.0
    rebound_frac = ((close_next - low_fill) / depth) if depth > 0 else 0.0

    is_wick = bool((drop_pct >= 0.03) and (rebound_frac >= 0.50))
    return {
        "kline_found": True,
        "source": "testnet",
        "wick": "wick" if is_wick else "non-wick",
        "is_wick_fill": is_wick,
        "drop_pct": drop_pct * 100.0,
        "rebound_frac": rebound_frac * 100.0,
    }


_SNAPSHOT_1M_MEM_CACHE: dict[str, Any] | None = None
_MAINNET_1M_MEM_CACHE: dict[str, Any] | None = None


def fetch_1m_klines_window(
    symbol: str,
    fill_ms: int,
    trade_id: int | None = None,
    client: Any = None,
) -> list[list[Any]]:
    """
    Fetch 1m klines [-2m, +3m] around fill_ms strictly from local Testnet cache
    or Binance Spot Testnet client. Mainnet fallback is prohibited; if cache entry
    has `source != 'testnet'`, returns `[]` so wick evaluation fails open ('tidak diketahui').
    """
    global _SNAPSHOT_1M_MEM_CACHE
    if trade_id is not None:
        per_trade_cache = POST_N195_1M_CACHE_DIR / f"trade_{int(trade_id)}_{symbol}_{int(fill_ms)}.json"
        if per_trade_cache.exists():
            try:
                rec = json.loads(per_trade_cache.read_text())
                if rec is not None and rec.get("source", "testnet") == "testnet" and "klines" in rec:
                    return rec["klines"]
                return []
            except Exception:
                pass
        if SNAPSHOT_1M_CACHE_FILE.exists():
            try:
                if _SNAPSHOT_1M_MEM_CACHE is None:
                    _SNAPSHOT_1M_MEM_CACHE = json.loads(SNAPSHOT_1M_CACHE_FILE.read_text())
                rec = _SNAPSHOT_1M_MEM_CACHE.get(str(int(trade_id)))
                if rec is not None:
                    if rec.get("source") == "testnet" and "klines" in rec:
                        return rec["klines"]
                    return []
            except Exception:
                pass

    candle_open = (int(fill_ms) // 60000) * 60000
    start_ts = candle_open - 2 * 60000
    end_ts = candle_open + 3 * 60000

    if client is not None:
        try:
            klines = client.get_klines(
                symbol=symbol, interval="1m", startTime=start_ts, endTime=end_ts, limit=10
            )
            if klines:
                return klines
        except Exception:
            pass

    return []


def fetch_mainnet_1m_klines_window(
    symbol: str,
    fill_ms: int,
    trade_id: int | None = None,
    window_minutes: int = 2,
    allow_network: bool = False,
) -> list[list[Any]]:
    """
    Fetch 1m Mainnet klines [-window_minutes, +window_minutes] around fill_ms
    from local Mainnet cache (or data-api.binance.vision if allow_network=True).
    """
    global _MAINNET_1M_MEM_CACHE, _SNAPSHOT_1M_MEM_CACHE
    if trade_id is not None:
        per_trade_mn = POST_N195_MAINNET_1M_CACHE_DIR / f"trade_{int(trade_id)}_{symbol}_{int(fill_ms)}.json"
        if per_trade_mn.exists():
            try:
                rec = json.loads(per_trade_mn.read_text())
                if rec is not None and "klines" in rec:
                    return rec["klines"] or []
            except Exception:
                pass
        if MAINNET_1M_CACHE_FILE.exists():
            try:
                if _MAINNET_1M_MEM_CACHE is None:
                    _MAINNET_1M_MEM_CACHE = json.loads(MAINNET_1M_CACHE_FILE.read_text())
                rec = _MAINNET_1M_MEM_CACHE.get(str(int(trade_id)))
                if rec is not None and "klines" in rec:
                    return rec["klines"] or []
            except Exception:
                pass
        if SNAPSHOT_1M_CACHE_FILE.exists():
            try:
                if _SNAPSHOT_1M_MEM_CACHE is None:
                    _SNAPSHOT_1M_MEM_CACHE = json.loads(SNAPSHOT_1M_CACHE_FILE.read_text())
                rec = _SNAPSHOT_1M_MEM_CACHE.get(str(int(trade_id)))
                if rec is not None and rec.get("source") == "mainnet" and "klines" in rec:
                    return rec["klines"] or []
            except Exception:
                pass

    if not allow_network:
        return []

    candle_open = (int(fill_ms) // 60000) * 60000
    start_ts = candle_open - int(window_minutes) * 60000
    end_ts = candle_open + int(window_minutes) * 60000
    limit = 2 * int(window_minutes) + 5
    try:
        r = requests.get(
            "https://data-api.binance.vision/api/v3/klines",
            params={
                "symbol": symbol,
                "interval": "1m",
                "startTime": start_ts,
                "endTime": end_ts,
                "limit": limit,
            },
            timeout=10,
        )
        if r.status_code == 200:
            data = r.json()
            if isinstance(data, list):
                return data
    except Exception:
        pass
    return []


def classify_mainnet_reproducibility(
    entry_fill_ms: int,
    entry_price: float,
    mainnet_klines: list[list[Any]],
    window_minutes: int = 2,
) -> dict[str, Any]:
    """
    Evaluate locked Mainnet reproducibility definition (Rule v1.4.1 secondary sensitivity):
      - Window: [candle_open - window_minutes*60s, candle_open + window_minutes*60s] inclusive.
      - If no Mainnet 1m klines exist in the window: status = 'unknown' (never counted as 'reproducible').
      - Else let min_low = min(low of 1m candles in window):
          * min_low <= entry_price -> 'reproducible'
          * min_low >  entry_price -> 'not_reproducible'
    """
    candle_open = (int(entry_fill_ms) // 60000) * 60000
    w_ms = int(window_minutes) * 60000
    window_candles = [
        k for k in (mainnet_klines or [])
        if (candle_open - w_ms) <= int(k[0]) <= (candle_open + w_ms)
    ]
    if not window_candles:
        return {
            "repro_status": "unknown",
            "is_mainnet_reproducible": False,
            "min_low_mainnet": np.nan,
            "low_minus_entry_pct": np.nan,
            "distance_bucket": "unknown",
            "n_window_candles": 0,
        }

    min_low = float(min(float(k[3]) for k in window_candles))
    ep = float(entry_price)
    diff_pct = ((min_low - ep) / ep * 100.0) if ep > 0 else np.nan
    is_repro = bool(min_low <= ep)
    if is_repro:
        bucket = "reproducible"
    elif diff_pct < 1.0:
        bucket = "<1%"
    elif diff_pct <= 3.0:
        bucket = "1-3%"
    else:
        bucket = ">3%"
    return {
        "repro_status": "reproducible" if is_repro else "not_reproducible",
        "is_mainnet_reproducible": is_repro,
        "min_low_mainnet": min_low,
        "low_minus_entry_pct": diff_pct,
        "distance_bucket": bucket,
        "n_window_candles": len(window_candles),
    }


# ---------------------------------------------------------------------------
# Frozen Training Set Loader & Validator
# ---------------------------------------------------------------------------

def load_and_verify_frozen_training_set() -> pd.DataFrame:
    """Load the 299 clean resolved rows from the SHA256-verified frozen snapshot."""
    if not SNAPSHOT_FILE.exists():
        raise FileNotFoundError(f"Frozen snapshot missing: {SNAPSHOT_FILE}")

    raw_bytes = SNAPSHOT_FILE.read_bytes()
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    if actual_sha != EXPECTED_SNAPSHOT_SHA256:
        raise ValueError(
            f"Snapshot SHA-256 mismatch! Expected {EXPECTED_SNAPSHOT_SHA256}, got {actual_sha}"
        )

    snapshot = json.loads(raw_bytes.decode("utf-8"))
    raw_df = pd.DataFrame(snapshot["data"])
    if len(raw_df) != 371:
        raise ValueError(f"Expected 371 total rows in frozen snapshot, got {len(raw_df)}")

    raw_resolved = raw_df[raw_df["exit_status"].isin(["TP_HIT", "SL_HIT"])].copy()
    clean = raw_resolved[~raw_resolved["exit_reason"].isin(SPOT_EXCLUDED_EXIT_REASONS)].copy().reset_index(drop=True)
    if len(clean) != 299:
        raise ValueError(f"Expected 299 clean resolved rows, got {len(clean)}")

    clean["_group"] = assign_cluster_group(clean)
    clean["win"] = (clean["exit_status"] == "TP_HIT").astype(int)
    if clean["_group"].nunique() != 195:
        raise ValueError(f"Expected Effective N == 195 clusters, got {clean['_group'].nunique()}")

    return clean


# ---------------------------------------------------------------------------
# Confirmation Pool Filtering (Strict Protection Contract)
# ---------------------------------------------------------------------------

def filter_confirmation_pool(raw_pool_df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    """
    Apply pre-registered confirmation_pool filters from spot_confirmation_rule_n195.json:
      1. id > 371 AND created_at > '2026-10-24T17:01:23Z'
      2. exit_status in {'TP_HIT', 'SL_HIT'}
      3. exit_reason not in SPOT_EXCLUDED_EXIT_REASONS
      4. Strict protection contract:
         oco_placed == True AND oco_reconciliation_status not in EXCLUDED_RECONCILIATION_STATES
    """
    stats = {"total_input": len(raw_pool_df)}
    if raw_pool_df.empty:
        return raw_pool_df.copy(), stats

    df = raw_pool_df.copy()
    df["created_dt"] = pd.to_datetime(df["created_at"], utc=True, errors="coerce")
    df["id_num"] = pd.to_numeric(df["id"], errors="coerce").fillna(-1).astype(int)

    # 1. Post-N=195 boundary filter
    b_mask = (df["id_num"] > BOUNDARY_ID) & (df["created_dt"] > BOUNDARY_CREATED_AT_UTC)
    df_boundary = df[b_mask].copy()
    stats["post_boundary"] = len(df_boundary)

    # 2. Target resolved classes
    r_mask = df_boundary["exit_status"].isin(["TP_HIT", "SL_HIT"])
    df_resolved = df_boundary[r_mask].copy()
    stats["resolved_tp_sl"] = len(df_resolved)

    # 3. Provenance exclusion filter
    prov_excl_mask = df_resolved["exit_reason"].isin(SPOT_EXCLUDED_EXIT_REASONS)
    stats["dropped_provenance_exit_reason"] = int(prov_excl_mask.sum())
    df_prov = df_resolved[~prov_excl_mask].copy()

    # 4. Strict protection contract (oco_placed == True & canonical reconciliation state)
    oco_ok_mask = df_prov["oco_placed"].fillna(False).astype(bool) == True
    recon_col = df_prov["oco_reconciliation_status"].fillna("").astype(str)
    recon_ok_mask = ~recon_col.isin(EXCLUDED_RECONCILIATION_STATES)
    strict_mask = oco_ok_mask & recon_ok_mask

    stats["dropped_non_canonical_protection"] = int((~strict_mask).sum())
    clean_pool = df_prov[strict_mask].copy().reset_index(drop=True)
    if not clean_pool.empty:
        clean_pool["_group"] = assign_cluster_group(clean_pool)
        clean_pool["win"] = (clean_pool["exit_status"] == "TP_HIT").astype(int)
        clean_pool["fill_dt"] = pd.to_datetime(clean_pool["entry_fill_time"], unit="ms", utc=True)
        clean_pool["day_block"] = clean_pool["fill_dt"].dt.floor("D")

    stats["admitted_clean_pool"] = len(clean_pool)
    stats["admitted_clusters"] = int(clean_pool["_group"].nunique()) if not clean_pool.empty else 0
    stats["admitted_daily_blocks"] = int(clean_pool["day_block"].nunique()) if not clean_pool.empty else 0
    return clean_pool, stats


def select_fixed_cluster_cohort(
    raw_pool_df: pd.DataFrame,
    target_clusters: int = 75,
    min_resolution_rate: float = 0.90,
) -> dict[str, Any]:
    """
    Rule v1.4.0 Fixed Cluster Cohort Selector:
      - Filters post-boundary (id > 371 AND created_at > '2026-10-24T17:01:23Z')
        canonical OCO filled trades (entry_status == 'FILLED' or entry_fill_time present,
        oco_placed == True, oco_reconciliation_status not in EXCLUDED_RECONCILIATION_STATES,
        exit_reason not in SPOT_EXCLUDED_EXIT_REASONS, exit_status in {'TP_HIT', 'SL_HIT', 'OPEN'}).
      - Orders clusters chronologically by earliest cluster entry fill time:
        (min(entry_fill_time), min(id_num)).
      - Selects the exact first `target_clusters` clusters (Stage 1 = 75, Stage 2 = 150).
      - Checks whether >= 90% of filled trades inside that fixed cluster cohort are resolved
        (exit_status in {'TP_HIT', 'SL_HIT'}); remaining OPEN trades (<= 10%) are returned
        as `censored_open_df` for mandatory win/loss sensitivity reporting.
    """
    if target_clusters not in (75, 150):
        raise ValueError(f"target_clusters must be 75 (Stage 1) or 150 (Stage 2), got {target_clusters}")

    if raw_pool_df.empty:
        empty = raw_pool_df.copy()
        return {
            "target_clusters": target_clusters,
            "n_available_clusters": 0,
            "n_clusters": 0,
            "n_filled_total": 0,
            "n_resolved": 0,
            "n_censored_open": 0,
            "resolution_rate": 0.0,
            "min_resolution_rate": min_resolution_rate,
            "cohort_complete": False,
            "resolution_ok": False,
            "status": "INSUFFICIENT_CLUSTERS",
            "selected_clusters": [],
            "cohort_df": empty,
            "resolved_df": empty,
            "censored_open_df": empty,
        }

    df = raw_pool_df.copy()
    df["created_dt"] = pd.to_datetime(df["created_at"], utc=True, errors="coerce")
    df["id_num"] = pd.to_numeric(df["id"], errors="coerce").fillna(-1).astype(int)
    df["fill_ms_num"] = pd.to_numeric(df["entry_fill_time"], errors="coerce")

    # 1. Post-N=195 boundary filter
    b_mask = (df["id_num"] > BOUNDARY_ID) & (df["created_dt"] > BOUNDARY_CREATED_AT_UTC)
    df_b = df[b_mask].copy()

    # 2. Filled entry filter (resolved TP_HIT/SL_HIT or still OPEN after fill)
    if "entry_status" in df_b.columns:
        filled_mask = (df_b["entry_status"] == "FILLED") | df_b["fill_ms_num"].notna()
    else:
        filled_mask = df_b["fill_ms_num"].notna()
    status_mask = df_b["exit_status"].isin(["TP_HIT", "SL_HIT", "OPEN"])
    df_filled = df_b[filled_mask & status_mask & df_b["fill_ms_num"].notna()].copy()

    # 3. Provenance & strict canonical OCO protection contract
    prov_excl = df_filled["exit_reason"].isin(SPOT_EXCLUDED_EXIT_REASONS)
    df_prov = df_filled[~prov_excl].copy()
    oco_ok = df_prov["oco_placed"].fillna(False).astype(bool) == True
    recon_col = df_prov["oco_reconciliation_status"].fillna("").astype(str)
    recon_ok = ~recon_col.isin(EXCLUDED_RECONCILIATION_STATES)
    df_canon = df_prov[oco_ok & recon_ok].copy().reset_index(drop=True)

    if df_canon.empty:
        return {
            "target_clusters": target_clusters,
            "n_available_clusters": 0,
            "n_clusters": 0,
            "n_filled_total": 0,
            "n_resolved": 0,
            "n_censored_open": 0,
            "resolution_rate": 0.0,
            "min_resolution_rate": min_resolution_rate,
            "cohort_complete": False,
            "resolution_ok": False,
            "status": "INSUFFICIENT_CLUSTERS",
            "selected_clusters": [],
            "cohort_df": df_canon,
            "resolved_df": df_canon,
            "censored_open_df": df_canon,
        }

    df_canon["_group"] = assign_cluster_group(df_canon)
    df_canon["fill_dt"] = pd.to_datetime(df_canon["fill_ms_num"], unit="ms", utc=True)
    df_canon["day_block"] = df_canon["fill_dt"].dt.floor("D")

    # 4. Chronological ordering of clusters by earliest entry fill timestamp (tie-breaker min id_num)
    cluster_order_df = (
        df_canon.groupby("_group", as_index=False)
        .agg(min_fill_ms=("fill_ms_num", "min"), min_id=("id_num", "min"))
        .sort_values(["min_fill_ms", "min_id"], ascending=[True, True])
        .reset_index(drop=True)
    )
    all_ordered_clusters = cluster_order_df["_group"].tolist()
    n_available = len(all_ordered_clusters)
    cohort_complete = n_available >= target_clusters

    selected_clusters = all_ordered_clusters[:target_clusters]
    cohort_df = (
        df_canon[df_canon["_group"].isin(selected_clusters)]
        .sort_values(["fill_ms_num", "id_num"], ascending=[True, True])
        .copy()
        .reset_index(drop=True)
    )

    resolved_mask = cohort_df["exit_status"].isin(["TP_HIT", "SL_HIT"])
    resolved_df = cohort_df[resolved_mask].copy().reset_index(drop=True)
    if not resolved_df.empty:
        resolved_df["win"] = (resolved_df["exit_status"] == "TP_HIT").astype(int)

    censored_open_df = cohort_df[~resolved_mask].copy().reset_index(drop=True)

    n_filled_total = len(cohort_df)
    n_resolved = len(resolved_df)
    n_censored_open = len(censored_open_df)
    resolution_rate = float(n_resolved / n_filled_total) if n_filled_total > 0 else 0.0
    resolution_ok = bool(cohort_complete and (resolution_rate >= min_resolution_rate))

    if not cohort_complete:
        status = "INSUFFICIENT_CLUSTERS"
    elif not resolution_ok:
        status = "PENDING_RESOLUTION"
    else:
        status = "READY_FOR_FORMAL_EVAL"

    return {
        "target_clusters": target_clusters,
        "n_available_clusters": n_available,
        "n_clusters": len(selected_clusters),
        "n_filled_total": n_filled_total,
        "n_resolved": n_resolved,
        "n_censored_open": n_censored_open,
        "resolution_rate": resolution_rate,
        "min_resolution_rate": min_resolution_rate,
        "cohort_complete": cohort_complete,
        "resolution_ok": resolution_ok,
        "status": status,
        "selected_clusters": selected_clusters,
        "cohort_df": cohort_df,
        "resolved_df": resolved_df,
        "censored_open_df": censored_open_df,
    }


def _compute_row_r_multiple(row: pd.Series) -> float:
    """Compute realized R multiple for a resolved trade (realized_pnl_usd / max_loss_usd, fallback structural)."""
    pnl = pd.to_numeric(row.get("realized_pnl_usd"), errors="coerce")
    max_loss = pd.to_numeric(row.get("max_loss_usd"), errors="coerce")
    if pd.notna(pnl) and pd.notna(max_loss) and float(max_loss) > 0:
        return float(pnl) / float(max_loss)
    if row.get("exit_status") == "TP_HIT" or int(row.get("win", 0)) == 1:
        return float(pd.to_numeric(row.get("planned_rr"), errors="coerce") or 2.0)
    return -1.0


def _compute_open_structural_win_r(row: pd.Series) -> float:
    """Compute winning R multiple for an open trade using structural RR at fill (fallback planned_rr)."""
    fill_px = pd.to_numeric(row.get("entry_fill_price"), errors="coerce")
    sl = pd.to_numeric(row.get("sl"), errors="coerce")
    tp1 = pd.to_numeric(row.get("tp1"), errors="coerce")
    if pd.notna(fill_px) and pd.notna(sl) and pd.notna(tp1) and float(fill_px - sl) > 0:
        return float((tp1 - fill_px) / (fill_px - sl))
    return float(pd.to_numeric(row.get("planned_rr"), errors="coerce") or 2.0)


def evaluate_censoring_sensitivity(
    train_df: pd.DataFrame,
    resolved_df: pd.DataFrame,
    censored_open_df: pd.DataFrame,
) -> dict[str, Any]:
    """
    Rule v1.4.0 Censored OPEN Sensitivity Evaluator:
      For the remaining unresolved (OPEN) filled trades (<= 10%) inside a fixed stage cohort,
      evaluates win/loss sensitivity across all N = n_resolved + n_censored_open trades:
        - Scenario ALL_WIN: all censored OPEN rows imputed as TP_HIT (win = 1).
        - Scenario ALL_LOSS: all censored OPEN rows imputed as SL_HIT (win = 0).
      Reports both AUC / Delta AUC (+btc_momentum vs baseline_v2) and Mean R bounds.
    """
    n_res = len(resolved_df)
    n_open = len(censored_open_df)
    n_total = n_res + n_open

    resolved_r = (
        np.array([_compute_row_r_multiple(r) for _, r in resolved_df.iterrows()], dtype=float)
        if n_res > 0
        else np.array([], dtype=float)
    )
    resolved_mean_r = float(np.mean(resolved_r)) if n_res > 0 else np.nan
    win_mask = (resolved_df["win"] == 1).to_numpy() if n_res > 0 else np.array([], dtype=bool)
    emp_r_win = float(np.mean(resolved_r[win_mask])) if np.any(win_mask) else 3.5
    emp_r_loss = float(np.mean(resolved_r[~win_mask])) if np.any(~win_mask) else -1.0

    if n_open == 0:
        return {
            "n_resolved": n_res,
            "n_censored_open": 0,
            "n_total": n_total,
            "resolved_mean_r": resolved_mean_r,
            "all_win": None,
            "all_loss": None,
        }

    open_struct_r_wins = np.array(
        [_compute_open_structural_win_r(r) for _, r in censored_open_df.iterrows()], dtype=float
    )

    # Fit frozen models on train_df strictly once
    y_train = train_df["win"]
    X_tr_base = build_X(train_df, [])
    pipe_base = make_pipe()
    X_tr_btc = build_X(train_df, ["btc_4h_change_pct"])
    pipe_btc = make_pipe()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pipe_base.fit(X_tr_base, y_train)
        pipe_btc.fit(X_tr_btc, y_train)

    combined_df = pd.concat([resolved_df, censored_open_df], ignore_index=True)
    X_te_base = align_train_test_X(X_tr_base, build_X(combined_df, []))
    X_te_btc = align_train_test_X(X_tr_btc, build_X(combined_df, ["btc_4h_change_pct"]))
    preds_base = pipe_base.predict_proba(X_te_base)[:, 1]
    preds_btc = pipe_btc.predict_proba(X_te_btc)[:, 1]

    y_res = resolved_df["win"].to_numpy(dtype=int)

    # 1. ALL_WIN scenario (all censored OPEN -> win = 1)
    y_all_win = np.concatenate([y_res, np.ones(n_open, dtype=int)])
    if len(np.unique(y_all_win)) >= 2:
        auc_base_win = float(roc_auc_score(y_all_win, preds_base))
        auc_btc_win = float(roc_auc_score(y_all_win, preds_btc))
        delta_win = auc_btc_win - auc_base_win
    else:
        auc_base_win, auc_btc_win, delta_win = np.nan, np.nan, np.nan

    mean_r_all_win_emp = float((np.sum(resolved_r) + n_open * emp_r_win) / n_total)
    mean_r_all_win_struct = float((np.sum(resolved_r) + np.sum(open_struct_r_wins)) / n_total)

    # 2. ALL_LOSS scenario (all censored OPEN -> win = 0)
    y_all_loss = np.concatenate([y_res, np.zeros(n_open, dtype=int)])
    if len(np.unique(y_all_loss)) >= 2:
        auc_base_loss = float(roc_auc_score(y_all_loss, preds_base))
        auc_btc_loss = float(roc_auc_score(y_all_loss, preds_btc))
        delta_loss = auc_btc_loss - auc_base_loss
    else:
        auc_base_loss, auc_btc_loss, delta_loss = np.nan, np.nan, np.nan

    mean_r_all_loss_emp = float((np.sum(resolved_r) + n_open * emp_r_loss) / n_total)
    mean_r_all_loss_struct = float((np.sum(resolved_r) - n_open * 1.0) / n_total)

    return {
        "n_resolved": n_res,
        "n_censored_open": n_open,
        "n_total": n_total,
        "resolved_mean_r": resolved_mean_r,
        "empirical_r_win_used": emp_r_win,
        "empirical_r_loss_used": emp_r_loss,
        "open_mean_structural_r_win": float(np.mean(open_struct_r_wins)),
        "all_win": {
            "baseline_v2_auc": auc_base_win,
            "btc_momentum_auc": auc_btc_win,
            "delta_btc_momentum": delta_win,
            "mean_r_empirical_payoff": mean_r_all_win_emp,
            "mean_r_structural_payoff": mean_r_all_win_struct,
        },
        "all_loss": {
            "baseline_v2_auc": auc_base_loss,
            "btc_momentum_auc": auc_btc_loss,
            "delta_btc_momentum": delta_loss,
            "mean_r_empirical_payoff": mean_r_all_loss_emp,
            "mean_r_structural_payoff": mean_r_all_loss_struct,
        },
    }


# ---------------------------------------------------------------------------
# Statistical Confirmation Evaluators (Bootstrap & Placebo Circular Shift)
# ---------------------------------------------------------------------------

def run_daily_time_block_bootstrap(
    pool_df: pd.DataFrame,
    probs_dict: dict[str, np.ndarray],
    base_name: str = "baseline_v2",
    n_rounds: int = 2000,
    seed: int = 42,
) -> dict[str, dict[str, float]]:
    """Daily time-block bootstrap for Holdout/Confirmation AUC and Delta vs baseline_v2."""
    rng = np.random.RandomState(seed)
    unique_blocks = pool_df["day_block"].unique()
    K = len(unique_blocks)
    b_indices = {b: pool_df.index[pool_df["day_block"] == b].to_numpy() for b in unique_blocks}

    aucs = {c: [] for c in probs_dict}
    deltas = {c: [] for c in probs_dict}

    for _ in range(n_rounds):
        sampled_b = rng.choice(unique_blocks, size=K, replace=True)
        idx = np.concatenate([b_indices[b] for b in sampled_b])
        yb = pool_df["win"].iloc[idx].to_numpy()
        if len(np.unique(yb)) < 2:
            continue

        r_aucs = {}
        for c, preds in probs_dict.items():
            auc_val = float(roc_auc_score(yb, preds[idx]))
            r_aucs[c] = auc_val
            aucs[c].append(auc_val)

        base_val = r_aucs[base_name]
        for c in probs_dict:
            deltas[c].append(r_aucs[c] - base_val)

    res = {}
    for c in probs_dict:
        a = np.array(aucs[c])
        d = np.array(deltas[c])
        res[c] = {
            "auc_mean": float(np.mean(a)) if len(a) else np.nan,
            "auc_ci95_lower": float(np.percentile(a, 2.5)) if len(a) else np.nan,
            "auc_ci95_upper": float(np.percentile(a, 97.5)) if len(a) else np.nan,
            "delta_mean": float(np.mean(d)) if len(d) else np.nan,
            "delta_ci95_lower": float(np.percentile(d, 2.5)) if len(d) else np.nan,
            "delta_ci95_upper": float(np.percentile(d, 97.5)) if len(d) else np.nan,
            "delta_ci975_lower": float(np.percentile(d, 1.25)) if len(d) else np.nan,
            "delta_ci975_upper": float(np.percentile(d, 98.75)) if len(d) else np.nan,
        }
    return res


def run_placebo_circular_shift_btc(
    train_df: pd.DataFrame,
    pool_df: pd.DataFrame,
    btc_map: dict[int, dict],
    base_auc: float,
    observed_delta: float,
    n_shifts: int = 1000,
    seed: int = 42,
) -> dict[str, float]:
    """
    Circular-shift BTC 4h return series by 1,000 random offsets (min 3 days = 18 candles)
    and compute empirical one-sided p-value: mean(placebo_deltas >= observed_delta).
    """
    sorted_btc_ts = sorted(btc_map.keys())
    M = len(sorted_btc_ts)
    btc_returns_ordered = []
    for i, ts in enumerate(sorted_btc_ts):
        c_curr = btc_map[ts]["close"]
        if i == 0 or c_curr <= 0:
            btc_returns_ordered.append(0.0)
        else:
            c_prev = btc_map[sorted_btc_ts[i - 1]]["close"]
            btc_returns_ordered.append((c_curr - c_prev) / c_prev * 100.0)
    btc_returns_ordered = np.array(btc_returns_ordered)

    min_shift = 18
    max_shift = M - 18
    rng = np.random.RandomState(seed)
    offsets = rng.randint(min_shift, max_shift + 1, size=n_shifts)

    placebo_deltas = []
    y_pool = pool_df["win"].to_numpy()

    for shift_k in offsets:
        shifted_returns = np.roll(btc_returns_ordered, shift_k)
        shifted_map = {ts: ret for ts, ret in zip(sorted_btc_ts, shifted_returns)}

        def _get_shifted(ms: float) -> float:
            c_open = (int(ms) // CANDLE_MS) * CANDLE_MS
            p_open = c_open - CANDLE_MS
            return shifted_map.get(p_open, 0.0)

        df_tr = train_df.copy()
        df_tr["placebo_btc"] = [_get_shifted(ms) for ms in train_df["entry_fill_time"]]
        df_te = pool_df.copy()
        df_te["placebo_btc"] = [_get_shifted(ms) for ms in pool_df["entry_fill_time"]]

        Xtr = build_X(df_tr, ["placebo_btc"])
        Xte = align_train_test_X(Xtr, build_X(df_te, ["placebo_btc"]))

        pipe = make_pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            pipe.fit(Xtr, df_tr["win"])
            preds = pipe.predict_proba(Xte)[:, 1]

        p_auc = float(roc_auc_score(y_pool, preds))
        placebo_deltas.append(p_auc - base_auc)

    arr = np.array(placebo_deltas)
    p_val = float(np.mean(arr >= observed_delta))
    rank = int(np.sum(arr > observed_delta) + 1)
    return {
        "mean": float(arr.mean()),
        "std": float(arr.std()),
        "p95": float(np.percentile(arr, 95)),
        "max": float(arr.max()),
        "p_value": p_val,
        "count_ge": int(np.sum(arr >= observed_delta)),
        "rank": rank,
        "n_shifts": n_shifts,
    }


def determine_gate_verdict(
    n_clusters: int,
    n_daily_blocks: int,
    delta_auc: float,
    placebo_p: float,
    ci95_lower: float,
    ci975_lower: float,
    resolution_rate: float = 1.0,
    min_resolution_rate: float = 0.90,
    n_censored_open: int = 0,
) -> dict[str, Any]:
    """
    Evaluate pre-registered decision gate from spot_confirmation_rule_n195.json (v1.4.0):
      - n_clusters < 75: DESCRIPTIVE_ONLY (e.g., Effective N = 225 policy)
      - resolution_rate < min_resolution_rate (0.90): PENDING_RESOLUTION
        (formal evaluation blocked until >= 90% of filled trades in the fixed cohort resolve)
      - 75 <= n_clusters < 150 (Stage 1: exact first 75 clusters by entry order):
          delta_auc > 0.0 AND placebo_p < 0.05 AND ci95_lower > 0.0 (with n_daily_blocks >= 14)
          -> SUPPORTED if all met, else INCONCLUSIVE (proceed to Stage 2 = 150 clusters)
      - n_clusters >= 150 (Stage 2 tightened: exact first 150 clusters by entry order):
          delta_auc > 0.0 AND placebo_p < 0.025 AND ci975_lower > 0.0 (with n_daily_blocks >= 14)
          -> SUPPORTED if all met, else NOT_SUPPORTED
    """
    if n_clusters < 75:
        return {
            "stage": "PRE_GATE_DESCRIPTIVE",
            "verdict": "DESCRIPTIVE_ONLY",
            "resolution_rate": resolution_rate,
            "n_censored_open": n_censored_open,
            "reason": f"Confirmation pool has {n_clusters} clusters (< 75 minimum required for statistical confirmation).",
        }

    stage_name = "STAGE_1_75_CLUSTERS" if n_clusters < 150 else "STAGE_2_150_CLUSTERS_TIGHTENED"
    if resolution_rate < min_resolution_rate:
        return {
            "stage": stage_name,
            "verdict": "PENDING_RESOLUTION",
            "resolution_rate": resolution_rate,
            "min_resolution_rate": min_resolution_rate,
            "n_censored_open": n_censored_open,
            "reason": (
                f"Cohort resolution rate is {resolution_rate * 100:.2f}% (< {min_resolution_rate * 100:.1f}% minimum required); "
                f"{n_censored_open} filled trade(s) remain OPEN."
            ),
        }

    if n_clusters < 150:
        c_delta = delta_auc > 0.0
        c_placebo = placebo_p < 0.05
        c_ci = (n_daily_blocks >= 14) and (ci95_lower > 0.0)
        all_ok = c_delta and c_placebo and c_ci
        return {
            "stage": "STAGE_1_75_CLUSTERS",
            "verdict": "SUPPORTED" if all_ok else "INCONCLUSIVE",
            "resolution_rate": resolution_rate,
            "n_censored_open": n_censored_open,
            "criteria": {
                "resolution_rate_ge_90pct": True,
                "delta_auc_gt_0": c_delta,
                "placebo_p_lt_005": c_placebo,
                "daily_ci95_lower_gt_0_and_min_14_days": c_ci,
            },
            "next_action": (
                "Hypothesis confirmed."
                if all_ok
                else "Proceed to Stage 2 (exact first 150 clusters by entry order, >= 90% resolved) with tightened thresholds (p < 0.025, 97.5% CI lower > 0.0)."
            ),
        }

    c_delta = delta_auc > 0.0
    c_placebo = placebo_p < 0.025
    c_ci = (n_daily_blocks >= 14) and (ci975_lower > 0.0)
    all_ok = c_delta and c_placebo and c_ci
    return {
        "stage": "STAGE_2_150_CLUSTERS_TIGHTENED",
        "verdict": "SUPPORTED" if all_ok else "NOT_SUPPORTED",
        "resolution_rate": resolution_rate,
        "n_censored_open": n_censored_open,
        "criteria": {
            "resolution_rate_ge_90pct": True,
            "delta_auc_gt_0": c_delta,
            "placebo_p_lt_0025": c_placebo,
            "daily_ci975_lower_gt_0_and_min_14_days": c_ci,
        },
        "next_action": "Final Stage 2 decision reached.",
    }


def evaluate_confirmation_subset(
    train_df: pd.DataFrame,
    pool_df: pd.DataFrame,
    btc_map: dict[int, dict],
    label: str,
    censored_open_df: pd.DataFrame | None = None,
    min_resolution_rate: float = 0.90,
) -> dict[str, Any]:
    """Run frozen model training on train_df (299 rows) and evaluate once on pool_df (with v1.4.0 censoring support)."""
    n_rows = len(pool_df)
    n_open = len(censored_open_df) if censored_open_df is not None else 0
    n_filled_total = n_rows + n_open
    resolution_rate = float(n_rows / n_filled_total) if n_filled_total > 0 else 1.0

    if censored_open_df is not None and not censored_open_df.empty and n_rows > 0:
        combined_groups = pd.concat([pool_df["_group"], censored_open_df["_group"]], ignore_index=True)
        n_clusters = int(combined_groups.nunique())
    else:
        n_clusters = int(pool_df["_group"].nunique()) if n_rows > 0 else 0
    n_days = int(pool_df["day_block"].nunique()) if n_rows > 0 else 0

    if n_rows > 0:
        if "wick_status" in pool_df.columns:
            n_wick_unknown = int((pool_df["wick_status"] == "tidak diketahui").sum())
        else:
            unk_count = 0
            for _, r in pool_df.iterrows():
                kl_1m = fetch_1m_klines_window(
                    symbol=str(r["symbol"]),
                    fill_ms=int(r["entry_fill_time"]),
                    trade_id=int(r["id"]) if pd.notna(r.get("id")) else None,
                )
                w_info = is_wick_fill_from_1m_klines(int(r["entry_fill_time"]), kl_1m)
                if w_info["wick"] == "tidak diketahui":
                    unk_count += 1
            n_wick_unknown = unk_count
    else:
        n_wick_unknown = 0

    if n_rows == 0 or pool_df["win"].nunique() < 2:
        print(f"\n  [{label}] Insufficient rows/classes for AUC evaluation (N={n_rows}, clusters={n_clusters}).")
        return {
            "n_rows": n_rows,
            "n_censored_open": n_open,
            "n_filled_total": n_filled_total,
            "resolution_rate": resolution_rate,
            "n_wick_unknown": n_wick_unknown,
            "n_clusters": n_clusters,
            "verdict": "INSUFFICIENT_DATA",
        }

    candidates = {
        "baseline_v2": [],
        "baseline_v2 + btc_momentum": ["btc_4h_change_pct"],
        "baseline_v2 + own_symbol_1d_trend": ["own_symbol_1d_return"],
    }

    y_train = train_df["win"]
    y_pool = pool_df["win"].to_numpy()

    probs_dict = {}
    aucs_dict = {}
    eces_dict = {}
    briers_dict = {}

    for c_name, extra_cols in candidates.items():
        X_tr = build_X(train_df, extra_cols)
        X_te = align_train_test_X(X_tr, build_X(pool_df, extra_cols))

        pipe = make_pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            pipe.fit(X_tr, y_train)
            preds = pipe.predict_proba(X_te)[:, 1]

        probs_dict[c_name] = preds
        aucs_dict[c_name] = float(roc_auc_score(y_pool, preds))
        eces_dict[c_name] = compute_ece(y_pool, preds, n_bins=5)
        briers_dict[c_name] = float(brier_score_loss(y_pool, preds))

    base_auc = aucs_dict["baseline_v2"]
    btc_auc = aucs_dict["baseline_v2 + btc_momentum"]
    delta_btc = btc_auc - base_auc

    daily_boot = run_daily_time_block_bootstrap(pool_df, probs_dict)
    placebo_res = run_placebo_circular_shift_btc(train_df, pool_df, btc_map, base_auc, delta_btc)

    btc_boot = daily_boot["baseline_v2 + btc_momentum"]
    gate = determine_gate_verdict(
        n_clusters=n_clusters,
        n_daily_blocks=n_days,
        delta_auc=delta_btc,
        placebo_p=placebo_res["p_value"],
        ci95_lower=btc_boot["delta_ci95_lower"],
        ci975_lower=btc_boot["delta_ci975_lower"],
        resolution_rate=resolution_rate,
        min_resolution_rate=min_resolution_rate,
        n_censored_open=n_open,
    )

    censoring_sens = None
    if censored_open_df is not None and not censored_open_df.empty:
        censoring_sens = evaluate_censoring_sensitivity(train_df, pool_df, censored_open_df)

    print(
        f"\n  === {label} (Resolved={n_rows}/{n_filled_total} [{resolution_rate*100:.1f}%], "
        f"Censored OPEN={n_open}, Wick Unknown={n_wick_unknown}, Clusters={n_clusters}, Daily Blocks={n_days}) ==="
    )
    for c_name in candidates:
        d_val = aucs_dict[c_name] - base_auc
        b_info = daily_boot[c_name]
        print(
            f"    {c_name:<34}: AUC={aucs_dict[c_name]:.4f} (Delta={d_val:+.4f}) | "
            f"Daily Boot 95% CI Delta=[{b_info['delta_ci95_lower']:+.4f}, {b_info['delta_ci95_upper']:+.4f}] | "
            f"ECE={eces_dict[c_name]:.4f}, Brier={briers_dict[c_name]:.4f}"
        )
    print(
        f"    Placebo Circular Shift (1,000x):   Mean={placebo_res['mean']:+.4f}, "
        f"95th%={placebo_res['p95']:+.4f}, p={placebo_res['p_value']:.4f} "
        f"({placebo_res['count_ge']}/1000, Rank #{placebo_res['rank']}/1001)"
    )
    if censoring_sens is not None and censoring_sens.get("all_win") is not None:
        aw = censoring_sens["all_win"]
        al = censoring_sens["all_loss"]
        print(
            f"    Censoring Sensitivity ({n_open} OPEN):   "
            f"ALL_WIN -> Delta AUC={aw['delta_btc_momentum']:+.4f}, Mean R(emp)={aw['mean_r_empirical_payoff']:+.4f}R | "
            f"ALL_LOSS -> Delta AUC={al['delta_btc_momentum']:+.4f}, Mean R(emp)={al['mean_r_empirical_payoff']:+.4f}R"
        )
    print(f"    Wick-Fill Unknown (gagal-terbuka): {n_wick_unknown} / {n_rows}")
    print(f"    Decision Gate Stage:               {gate['stage']}")
    print(f"    Verdict:                           {gate['verdict']} ({gate.get('reason') or gate.get('next_action')})")

    return {
        "n_rows": n_rows,
        "n_censored_open": n_open,
        "n_filled_total": n_filled_total,
        "resolution_rate": resolution_rate,
        "n_wick_unknown": n_wick_unknown,
        "n_clusters": n_clusters,
        "n_daily_blocks": n_days,
        "aucs": aucs_dict,
        "delta_btc_momentum": delta_btc,
        "daily_bootstrap": daily_boot,
        "placebo": placebo_res,
        "censoring_sensitivity": censoring_sens,
        "gate": gate,
    }


# ---------------------------------------------------------------------------
# Append-Only Audit Run Log (ml/confirm_runs.jsonl)
# ---------------------------------------------------------------------------

def compute_spec_hashes() -> dict[str, str]:
    """Compute SHA-256 digests of rule spec, frozen spec, and frozen snapshot."""
    return {
        "rule_sha256": hashlib.sha256(RULE_FILE.read_bytes()).hexdigest() if RULE_FILE.exists() else "",
        "frozen_spec_sha256": hashlib.sha256(FROZEN_SPEC_FILE.read_bytes()).hexdigest() if FROZEN_SPEC_FILE.exists() else "",
        "snapshot_sha256": hashlib.sha256(SNAPSHOT_FILE.read_bytes()).hexdigest() if SNAPSHOT_FILE.exists() else "",
    }


def append_confirm_run_log(
    eval_result: dict[str, Any],
    log_path: Path = RUN_LOG_FILE,
    timestamp_utc: str | None = None,
) -> dict[str, Any]:
    """
    Append an evaluation record to ml/confirm_runs.jsonl (append-only).
    Rule (v1.4.0):
      - Stage 1 = exact first 75 clusters by entry order; Stage 2 = exact first 150 clusters.
      - Formal evaluation requires >= 90% of filled trades in the fixed cohort to be resolved.
        If resolution_rate < 0.90 (or raw_verdict == 'PENDING_RESOLUTION'), is_formal_evaluation=False
        and verdict='PENDING_RESOLUTION' (does not consume the formal evaluation slot).
      - Only the FIRST evaluation reaching >= 75 new clusters with >= 90% resolution is recorded
        as the official formal Stage 1 evaluation (is_formal_evaluation=True).
      - All subsequent runs in Stage 1 (or any run after Stage 1 is SUPPORTED)
        are marked as descriptive (verdict='DESCRIPTIVE_ONLY', is_formal_evaluation=False).
      - If Stage 1 was INCONCLUSIVE, only the FIRST evaluation reaching >= 150 new
        clusters with >= 90% resolution is recorded as the official formal Stage 2 evaluation;
        subsequent runs are marked descriptive.
    """
    prior_entries: list[dict[str, Any]] = []
    if log_path.exists():
        for line in log_path.read_text().splitlines():
            line = line.strip()
            if line:
                try:
                    prior_entries.append(json.loads(line))
                except Exception:
                    pass

    n_clusters = int(eval_result.get("n_clusters", 0))
    resolution_rate = float(eval_result.get("resolution_rate", 1.0))
    n_censored_open = int(eval_result.get("n_censored_open", 0))
    n_wick_unknown = int(eval_result.get("n_wick_unknown", 0))
    gate = eval_result.get("gate") or {}
    raw_stage = str(gate.get("stage", "PRE_GATE_DESCRIPTIVE"))
    raw_verdict = str(gate.get("verdict", "DESCRIPTIVE_ONLY"))

    prior_stage1_formal = next(
        (e for e in prior_entries if e.get("stage") == "STAGE_1_75_CLUSTERS" and e.get("is_formal_evaluation") is True),
        None,
    )
    prior_stage2_formal = next(
        (e for e in prior_entries if e.get("stage") == "STAGE_2_150_CLUSTERS_TIGHTENED" and e.get("is_formal_evaluation") is True),
        None,
    )

    if n_clusters < 75:
        is_formal = False
        effective_verdict = "DESCRIPTIVE_ONLY"
        run_policy_note = "Pre-gate descriptive run (< 75 new clusters)."
    elif raw_verdict == "PENDING_RESOLUTION" or resolution_rate < 0.90:
        is_formal = False
        effective_verdict = "PENDING_RESOLUTION"
        run_policy_note = (
            f"Cohort resolution rate {resolution_rate * 100:.2f}% < 90.0% minimum required "
            f"({n_censored_open} OPEN trade(s) remaining); formal evaluation deferred."
        )
    elif n_clusters < 150:
        if prior_stage1_formal is None:
            is_formal = True
            effective_verdict = raw_verdict
            run_policy_note = (
                f"First formal evaluation at Stage 1 (75-cluster cohort, "
                f"resolution={resolution_rate * 100:.1f}%, censored_open={n_censored_open})."
            )
        else:
            is_formal = False
            effective_verdict = "DESCRIPTIVE_ONLY"
            run_policy_note = (
                f"Subsequent run at Stage 1; formal evaluation already locked at "
                f"{prior_stage1_formal.get('timestamp')} with verdict={prior_stage1_formal.get('verdict')}."
            )
    else:
        if prior_stage1_formal is not None and prior_stage1_formal.get("verdict") == "SUPPORTED":
            is_formal = False
            effective_verdict = "DESCRIPTIVE_ONLY"
            run_policy_note = "Stage 1 already formally SUPPORTED; subsequent runs are descriptive."
        elif prior_stage2_formal is None:
            is_formal = True
            effective_verdict = raw_verdict
            run_policy_note = (
                f"First formal evaluation at Stage 2 (150-cluster cohort tightened, "
                f"resolution={resolution_rate * 100:.1f}%, censored_open={n_censored_open})."
            )
        else:
            is_formal = False
            effective_verdict = "DESCRIPTIVE_ONLY"
            run_policy_note = (
                f"Subsequent run at Stage 2; formal evaluation already locked at "
                f"{prior_stage2_formal.get('timestamp')} with verdict={prior_stage2_formal.get('verdict')}."
            )

    hashes = compute_spec_hashes()
    ts = timestamp_utc or datetime.now(timezone.utc).isoformat()
    record = {
        "timestamp": ts,
        "n_cluster": n_clusters,
        "n_rows": int(eval_result.get("n_rows", 0)),
        "n_censored_open": n_censored_open,
        "n_wick_unknown": n_wick_unknown,
        "resolution_rate": round(resolution_rate, 6),
        "stage": raw_stage,
        "is_formal_evaluation": is_formal,
        "verdict": effective_verdict,
        "raw_gate_verdict": raw_verdict,
        "delta_btc_momentum": eval_result.get("delta_btc_momentum"),
        "placebo_p_value": (eval_result.get("placebo") or {}).get("p_value"),
        "spec_hash": hashes["rule_sha256"],
        "frozen_spec_hash": hashes["frozen_spec_sha256"],
        "snapshot_hash": hashes["snapshot_sha256"],
        "note": run_policy_note,
    }

    log_path.parent.mkdir(parents=True, exist_ok=True)
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")

    return record


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Spot ML Post-N=195 Pre-Registered Confirmation Evaluator"
    )
    parser.add_argument(
        "--pool-file",
        type=str,
        default=None,
        help="Path to JSON file containing post-N=195 Spot trades to evaluate.",
    )
    parser.add_argument(
        "--dry-run-check",
        action="store_true",
        help="Verify frozen snapshot SHA-256, rule spec, and training fit without evaluating new data.",
    )
    parser.add_argument(
        "--stage-clusters",
        type=int,
        choices=[75, 150],
        default=75,
        help="Fixed cluster cohort target (75 for Stage 1, 150 for Stage 2; ordered by cluster entry).",
    )
    parser.add_argument(
        "--skip-wick-sensitivity",
        action="store_true",
        help="Skip secondary sensitivity evaluation on non-wick subset.",
    )
    args = parser.parse_args()

    print(f"\n{SEP}")
    print("  SPOT ML PRE-REGISTERED CONFIRMATION EVALUATOR (POST-N=195)")
    print(f"{SEP}")

    with open(RULE_FILE) as f:
        rule_spec = json.load(f)
    print(f"  Loaded Rule Spec: {rule_spec['name']} (v{rule_spec['rule_version']}, status={rule_spec['status']})")

    train_df = load_and_verify_frozen_training_set()
    print(f"  Verified Frozen Training Set: {len(train_df)} clean rows, {train_df['_group'].nunique()} clusters (SHA-256 OK)")

    btc_map = fetch_btc_4h_map()
    train_df["btc_4h_change_pct"] = [
        compute_btc_momentum(r["entry_fill_time"], btc_map)[0] for _, r in train_df.iterrows()
    ]

    sym_cache_dir = ROOT / "ml" / "cache" / "symbols_4h"
    sym_maps: dict[str, dict] = {}
    if sym_cache_dir.exists():
        for p in sym_cache_dir.glob("*.json"):
            with open(p) as f:
                sym_maps[p.stem] = {int(k): v for k, v in json.load(f).items()}

    train_df["own_symbol_1d_return"] = [
        compute_own_symbol_1d_trend(r["entry_fill_time"], sym_maps.get(r["symbol"], {}), lookback=6)[0]
        for _, r in train_df.iterrows()
    ]

    if args.dry_run_check or not args.pool_file:
        print("  [DRY-RUN / NO POOL FILE] Frozen training pipeline verified. Exiting without running on new data.")
        return

    pool_path = Path(args.pool_file)
    with open(pool_path) as f:
        payload = json.load(f)
    rows = payload["data"] if isinstance(payload, dict) and "data" in payload else payload
    raw_pool_df = pd.DataFrame(rows)

    cohort_info = select_fixed_cluster_cohort(
        raw_pool_df, target_clusters=args.stage_clusters, min_resolution_rate=0.90
    )
    print(
        f"\n  Fixed Cohort Summary (Target={args.stage_clusters} clusters): "
        f"available_clusters={cohort_info['n_available_clusters']}, "
        f"selected_clusters={cohort_info['n_clusters']}, "
        f"filled_total={cohort_info['n_filled_total']}, "
        f"resolved={cohort_info['n_resolved']} ({cohort_info['resolution_rate']*100:.2f}%), "
        f"censored_open={cohort_info['n_censored_open']}, status={cohort_info['status']}"
    )

    cohort_df = cohort_info["cohort_df"]
    if cohort_df.empty or cohort_info["resolved_df"].empty:
        print("  No eligible resolved confirmation rows in fixed cohort.")
        return

    for sym in sorted(cohort_df["symbol"].unique()):
        if sym not in sym_maps:
            sym_maps[sym] = fetch_symbol_4h_map(sym)

    for sub_key in ("resolved_df", "censored_open_df"):
        sub_df = cohort_info[sub_key]
        if not sub_df.empty:
            sub_df["btc_4h_change_pct"] = [
                compute_btc_momentum(r["entry_fill_time"], btc_map)[0] for _, r in sub_df.iterrows()
            ]
            sub_df["own_symbol_1d_return"] = [
                compute_own_symbol_1d_trend(r["entry_fill_time"], sym_maps.get(r["symbol"], {}), lookback=6)[0]
                for _, r in sub_df.iterrows()
            ]

    clean_pool = cohort_info["resolved_df"]
    censored_open_df = cohort_info["censored_open_df"]

    wick_flags = []
    wick_statuses = []
    for _, r in clean_pool.iterrows():
        klines_1m = fetch_1m_klines_window(
            str(r["symbol"]), int(r["entry_fill_time"]), trade_id=int(r["id"])
        )
        w_info = is_wick_fill_from_1m_klines(int(r["entry_fill_time"]), klines_1m)
        wick_flags.append(w_info["is_wick_fill"])
        wick_statuses.append(w_info["wick"])
    clean_pool["is_wick_fill"] = wick_flags
    clean_pool["wick_status"] = wick_statuses

    # Primary Confirmation Evaluation (Fixed Cohort Resolved + Censored OPEN Sensitivity)
    primary_res = evaluate_confirmation_subset(
        train_df=train_df,
        pool_df=clean_pool,
        btc_map=btc_map,
        label=f"PRIMARY FIXED COHORT (FIRST {args.stage_clusters} CLUSTERS BY ENTRY ORDER)",
        censored_open_df=censored_open_df,
        min_resolution_rate=0.90,
    )
    log_entry = append_confirm_run_log(primary_res, log_path=RUN_LOG_FILE)
    print(
        f"  [RUN LOG APPENDED] {RUN_LOG_FILE.name}: n_cluster={log_entry['n_cluster']}, "
        f"resolution={log_entry['resolution_rate']*100:.1f}%, "
        f"n_wick_unknown={log_entry['n_wick_unknown']}, "
        f"is_formal={log_entry['is_formal_evaluation']}, verdict={log_entry['verdict']}"
    )

    # Secondary Sensitivity: Wick-Fill Tagging & Non-Wick Subset Evaluation
    if not args.skip_wick_sensitivity:
        n_wick = int(clean_pool["is_wick_fill"].sum())
        n_wick_unk = int((clean_pool["wick_status"] == "tidak diketahui").sum())
        print(
            f"\n  [SECONDARY SENSITIVITY 1: WICK-FILL EXCLUSION] Tagged {n_wick} / {len(clean_pool)} resolved cohort rows as wick-fill "
            f"(n_wick_unknown={n_wick_unk})."
        )

        non_wick_pool = clean_pool[~clean_pool["is_wick_fill"]].copy().reset_index(drop=True)
        evaluate_confirmation_subset(
            train_df=train_df,
            pool_df=non_wick_pool,
            btc_map=btc_map,
            label="SECONDARY SENSITIVITY (WITHOUT WICK-FILL ROWS)",
        )

        repro_statuses = []
        for _, r in clean_pool.iterrows():
            mn_klines = fetch_mainnet_1m_klines_window(
                str(r["symbol"]),
                int(r["entry_fill_time"]),
                trade_id=int(r["id"]),
                window_minutes=2,
                allow_network=True,
            )
            r_info = classify_mainnet_reproducibility(
                int(r["entry_fill_time"]),
                float(r["entry_price"]),
                mn_klines,
                window_minutes=2,
            )
            repro_statuses.append(r_info["repro_status"])

        clean_pool["mainnet_repro_status"] = repro_statuses
        n_repro = int((clean_pool["mainnet_repro_status"] == "reproducible").sum())
        n_not_repro = int((clean_pool["mainnet_repro_status"] == "not_reproducible").sum())
        n_repro_unk = int((clean_pool["mainnet_repro_status"] == "unknown").sum())
        print(
            f"\n  [SECONDARY SENSITIVITY 2: MAINNET REPRODUCIBLE ONLY] "
            f"reproducible={n_repro}/{len(clean_pool)}, not_reproducible={n_not_repro}, unknown={n_repro_unk}."
        )

        repro_pool = clean_pool[clean_pool["mainnet_repro_status"] == "reproducible"].copy().reset_index(drop=True)
        evaluate_confirmation_subset(
            train_df=train_df,
            pool_df=repro_pool,
            btc_map=btc_map,
            label="SECONDARY SENSITIVITY (MAINNET REPRODUCIBLE ONLY)",
        )


if __name__ == "__main__":
    main()
