"""
ml/confirm_spot_n195.py
=======================
Pre-Registered Out-of-Sample Confirmation Evaluator for Spot ML (Post-N=195).

Implements the locked confirmation protocol from:
  - ml/specs/spot_confirmation_rule_n195.json (v1.3.0)
  - ml/specs/spot_frozen_spec_n195.json (v1.1.0)

Core Guarantees:
1. Frozen Training Set:
   - Verifies SHA-256 of ml/snapshots/spot_trades_snapshot_20261024.json.
   - Extracts the exact 299 clean resolved rows (Effective N = 195 clusters).
   - Trains baseline_v2, baseline_v2 + btc_momentum (Primary), and
     baseline_v2 + own_symbol_1d_trend (Exploratory Secondary) strictly ONCE.
2. Strict Confirmation Pool Admission:
   - Boundary: id > 371 AND created_at > '2026-10-24T17:01:23Z'.
   - Target classes: exit_status in {'TP_HIT', 'SL_HIT'}.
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
POST_N195_1M_CACHE_DIR = ROOT / "ml" / "cache" / "klines_1m_fills"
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

def is_wick_fill_from_1m_klines(entry_fill_ms: int, klines_1m: list[list[Any]]) -> dict[str, Any]:
    """
    Evaluate locked wick-fill definition on 1m klines around entry_fill_time:
      1) (max(open, close_prev) - low) / max(open, close_prev) >= 0.03 on the 1m fill candle
      2) (close_next - low) / (max(open, close_prev) - low) >= 0.50 on the next 1m candle
    """
    if not entry_fill_ms or not klines_1m:
        return {"kline_found": False, "is_wick_fill": False, "drop_pct": np.nan, "rebound_frac": np.nan}

    candle_open = (int(entry_fill_ms) // 60000) * 60000
    kmap = {int(k[0]): k for k in klines_1m}
    c_prev = kmap.get(candle_open - 60000)
    c_fill = kmap.get(candle_open)
    c_next = kmap.get(candle_open + 60000)

    if not c_prev or not c_fill or not c_next:
        return {"kline_found": False, "is_wick_fill": False, "drop_pct": np.nan, "rebound_frac": np.nan}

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
        "is_wick_fill": is_wick,
        "drop_pct": drop_pct * 100.0,
        "rebound_frac": rebound_frac * 100.0,
    }


_SNAPSHOT_1M_MEM_CACHE: dict[str, Any] | None = None


def fetch_1m_klines_window(
    symbol: str,
    fill_ms: int,
    trade_id: int | None = None,
    client: Any = None,
) -> list[list[Any]]:
    """Fetch 1m klines [-2m, +3m] around fill_ms from local cache, Testnet client, or public Binance vision."""
    global _SNAPSHOT_1M_MEM_CACHE
    if trade_id is not None:
        per_trade_cache = POST_N195_1M_CACHE_DIR / f"trade_{int(trade_id)}_{symbol}_{int(fill_ms)}.json"
        if per_trade_cache.exists():
            try:
                rec = json.loads(per_trade_cache.read_text())
                if rec is not None and "klines" in rec:
                    return rec["klines"]
            except Exception:
                pass
        if SNAPSHOT_1M_CACHE_FILE.exists():
            try:
                if _SNAPSHOT_1M_MEM_CACHE is None:
                    _SNAPSHOT_1M_MEM_CACHE = json.loads(SNAPSHOT_1M_CACHE_FILE.read_text())
                rec = _SNAPSHOT_1M_MEM_CACHE.get(str(int(trade_id)))
                if rec is not None and "klines" in rec:
                    return rec["klines"]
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

    try:
        url = (
            f"https://data-api.binance.vision/api/v3/klines"
            f"?symbol={symbol}&interval=1m&startTime={start_ts}&endTime={end_ts}&limit=10"
        )
        r = requests.get(url, timeout=10)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass
    return []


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
) -> dict[str, Any]:
    """
    Evaluate pre-registered decision gate from spot_confirmation_rule_n195.json:
      - n_clusters < 75: DESCRIPTIVE_ONLY (e.g., Effective N = 225 policy)
      - 75 <= n_clusters < 150 (Stage 1):
          delta_auc > 0.0 AND placebo_p < 0.05 AND ci95_lower > 0.0 (with n_daily_blocks >= 14)
          -> SUPPORTED if all met, else INCONCLUSIVE (proceed to Stage 2 >= 150 clusters)
      - n_clusters >= 150 (Stage 2 tightened):
          delta_auc > 0.0 AND placebo_p < 0.025 AND ci975_lower > 0.0 (with n_daily_blocks >= 14)
          -> SUPPORTED if all met, else NOT_SUPPORTED
    """
    if n_clusters < 75:
        return {
            "stage": "PRE_GATE_DESCRIPTIVE",
            "verdict": "DESCRIPTIVE_ONLY",
            "reason": f"Confirmation pool has {n_clusters} clusters (< 75 minimum required for statistical confirmation).",
        }

    if n_clusters < 150:
        c_delta = delta_auc > 0.0
        c_placebo = placebo_p < 0.05
        c_ci = (n_daily_blocks >= 14) and (ci95_lower > 0.0)
        all_ok = c_delta and c_placebo and c_ci
        return {
            "stage": "STAGE_1_75_CLUSTERS",
            "verdict": "SUPPORTED" if all_ok else "INCONCLUSIVE",
            "criteria": {
                "delta_auc_gt_0": c_delta,
                "placebo_p_lt_005": c_placebo,
                "daily_ci95_lower_gt_0_and_min_14_days": c_ci,
            },
            "next_action": (
                "Hypothesis confirmed."
                if all_ok
                else "Proceed to next +75 new clusters (total >= 150) with tightened thresholds (p < 0.025, 97.5% CI lower > 0.0)."
            ),
        }

    c_delta = delta_auc > 0.0
    c_placebo = placebo_p < 0.025
    c_ci = (n_daily_blocks >= 14) and (ci975_lower > 0.0)
    all_ok = c_delta and c_placebo and c_ci
    return {
        "stage": "STAGE_2_150_CLUSTERS_TIGHTENED",
        "verdict": "SUPPORTED" if all_ok else "NOT_SUPPORTED",
        "criteria": {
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
) -> dict[str, Any]:
    """Run frozen model training on train_df (299 rows) and evaluate once on pool_df."""
    n_rows = len(pool_df)
    n_clusters = int(pool_df["_group"].nunique()) if n_rows > 0 else 0
    n_days = int(pool_df["day_block"].nunique()) if n_rows > 0 else 0

    if n_rows == 0 or pool_df["win"].nunique() < 2:
        print(f"\n  [{label}] Insufficient rows/classes for AUC evaluation (N={n_rows}, clusters={n_clusters}).")
        return {"n_rows": n_rows, "n_clusters": n_clusters, "verdict": "INSUFFICIENT_DATA"}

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
    )

    print(f"\n  === {label} (N={n_rows} rows, Effective Clusters={n_clusters}, Daily Blocks={n_days}) ===")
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
    print(f"    Decision Gate Stage:               {gate['stage']}")
    print(f"    Verdict:                           {gate['verdict']} ({gate.get('reason') or gate.get('next_action')})")

    return {
        "n_rows": n_rows,
        "n_clusters": n_clusters,
        "n_daily_blocks": n_days,
        "aucs": aucs_dict,
        "delta_btc_momentum": delta_btc,
        "daily_bootstrap": daily_boot,
        "placebo": placebo_res,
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
    Rule:
      - Only the FIRST evaluation reaching >= 75 new clusters is recorded as the
        official formal Stage 1 evaluation (is_formal_evaluation=True).
      - All subsequent runs in Stage 1 (or any run after Stage 1 is SUPPORTED)
        are marked as descriptive (verdict='DESCRIPTIVE_ONLY', is_formal_evaluation=False).
      - If Stage 1 was INCONCLUSIVE, only the FIRST evaluation reaching >= 150 new
        clusters is recorded as the official formal Stage 2 evaluation; subsequent
        runs are marked descriptive.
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
    elif n_clusters < 150:
        if prior_stage1_formal is None:
            is_formal = True
            effective_verdict = raw_verdict
            run_policy_note = "First formal evaluation at >= 75 new clusters (Stage 1)."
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
            run_policy_note = "First formal evaluation at >= 150 new clusters (Stage 2 tightened)."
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

    clean_pool, filter_stats = filter_confirmation_pool(raw_pool_df)
    print(f"\n  Confirmation Pool Admission Summary: {filter_stats}")

    if clean_pool.empty:
        print("  No eligible confirmation rows admitted under strict protection contract.")
        return

    for sym in sorted(clean_pool["symbol"].unique()):
        if sym not in sym_maps:
            sym_maps[sym] = fetch_symbol_4h_map(sym)

    clean_pool["btc_4h_change_pct"] = [
        compute_btc_momentum(r["entry_fill_time"], btc_map)[0] for _, r in clean_pool.iterrows()
    ]
    clean_pool["own_symbol_1d_return"] = [
        compute_own_symbol_1d_trend(r["entry_fill_time"], sym_maps.get(r["symbol"], {}), lookback=6)[0]
        for _, r in clean_pool.iterrows()
    ]

    # Primary Confirmation Evaluation (All Admitted Canonical OCO Rows)
    primary_res = evaluate_confirmation_subset(
        train_df=train_df,
        pool_df=clean_pool,
        btc_map=btc_map,
        label="PRIMARY CONFIRMATION POOL (ALL CANONICAL OCO ROWS)",
    )
    log_entry = append_confirm_run_log(primary_res, log_path=RUN_LOG_FILE)
    print(
        f"  [RUN LOG APPENDED] {RUN_LOG_FILE.name}: n_cluster={log_entry['n_cluster']}, "
        f"is_formal={log_entry['is_formal_evaluation']}, verdict={log_entry['verdict']}"
    )

    # Secondary Sensitivity: Wick-Fill Tagging & Non-Wick Subset Evaluation
    if not args.skip_wick_sensitivity:
        wick_flags = []
        for _, r in clean_pool.iterrows():
            klines_1m = fetch_1m_klines_window(
                str(r["symbol"]), int(r["entry_fill_time"]), trade_id=int(r["id"])
            )
            w_info = is_wick_fill_from_1m_klines(int(r["entry_fill_time"]), klines_1m)
            wick_flags.append(w_info["is_wick_fill"])

        clean_pool["is_wick_fill"] = wick_flags
        n_wick = int(clean_pool["is_wick_fill"].sum())
        print(f"\n  [SECONDARY SENSITIVITY] Tagged {n_wick} / {len(clean_pool)} confirmation rows as wick-fill.")

        non_wick_pool = clean_pool[~clean_pool["is_wick_fill"]].copy().reset_index(drop=True)
        evaluate_confirmation_subset(
            train_df=train_df,
            pool_df=non_wick_pool,
            btc_map=btc_map,
            label="SECONDARY SENSITIVITY (WITHOUT WICK-FILL ROWS)",
        )


if __name__ == "__main__":
    main()
