#!/usr/bin/env python3
"""
ml/diag_mainnet_reproducible_fills.py
=====================================
Standalone Diagnostic (NOT a decision gate):
1. Mainnet Reproducibility Window Sensitivity (±2m baseline, ±10m, ±30m) and
   Not-Reproducible Distance Buckets ((low_mainnet - limit) / limit: <1%, 1-3%, >3%)
   with N, Win Rate, and Mean R (Wilson 95% CI & 2,000x Cluster-Bootstrap 95% CI, seed=42)
   per bucket and per period (Dev, Holdout Full, Holdout Non-Wick, Straddle, All Clean).
2. Frozen Pipeline Evaluation (build_X / make_pipe / align_train_test_X) on
   Holdout Reproducible-Only (78 rows), plus AUC of btc_momentum for predicting
   not-reproducible in Holdout (105 rows, 27 positives).
3. Mainnet 1m Replay Diagnostic for the 190 Reproducible Entries:
   Replay from fill minute on 1m Mainnet klines up to 30 days:
     - SL if low <= SL, TP if high >= TP; if both in the same 1m candle, count SL.
     - 30-day limit; unresolved after 30 days marked CENSORED.
   Compare Replay R & WR vs Testnet R & WR per period.
"""
from __future__ import annotations

import json
import math
import sys
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import numpy as np
import pandas as pd
import requests
from sklearn.metrics import roc_auc_score

from ml.confirm_spot_n195 import (
    CANDLE_MS,
    MAINNET_1M_CACHE_FILE,
    SNAPSHOT_1M_CACHE_FILE,
    SNAPSHOT_FILE,
    SPOT_EXCLUDED_EXIT_REASONS,
    align_train_test_X,
    assign_cluster_group,
    build_X,
    classify_mainnet_reproducibility,
    compute_btc_momentum,
    compute_own_symbol_1d_trend,
    evaluate_confirmation_subset,
    fetch_1m_klines_window,
    fetch_btc_4h_map,
    is_wick_fill_from_1m_klines,
    make_pipe,
    run_placebo_circular_shift_btc,
)

CUTOFF_T_EXIT_TIME_MS = 1791003617360.0
MAINNET_1M_PM30M_CACHE_FILE = ROOT / "ml" / "cache" / "spot_1m_mainnet_klines_pm30m_n195.json"
MAINNET_REPLAY_CACHE_FILE = ROOT / "ml" / "cache" / "spot_mainnet_replay_190_n195.json"


def wilson_ci(wins: float, n: float, z: float = 1.959963984540054) -> tuple[float, float]:
    if n <= 0:
        return (0.0, 0.0)
    p = wins / n
    denom = 1.0 + (z * z) / n
    center = (p + (z * z) / (2.0 * n)) / denom
    half = (z * math.sqrt((p * (1.0 - p) + (z * z) / (4.0 * n)) / n)) / denom
    return (max(0.0, center - half), min(1.0, center + half))


def fetch_mainnet_1m_pm30m_for_row(
    row: dict[str, Any],
    existing_cache: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    tid_str = str(int(row["id"]))
    sym = str(row["symbol"])
    fill_ms = int(float(row["entry_fill_time"]))
    candle_open = (fill_ms // 60000) * 60000
    start_ts = candle_open - 30 * 60000
    end_ts = candle_open + 30 * 60000

    if tid_str in existing_cache and existing_cache[tid_str].get("fetched") is True:
        return tid_str, existing_cache[tid_str]

    klines: list[list[Any]] = []
    http_status: int | None = None
    err_msg: str | None = None
    try:
        r = requests.get(
            "https://data-api.binance.vision/api/v3/klines",
            params={
                "symbol": sym,
                "interval": "1m",
                "startTime": start_ts,
                "endTime": end_ts,
                "limit": 100,
            },
            timeout=12,
        )
        http_status = r.status_code
        if r.status_code == 200:
            data = r.json()
            if isinstance(data, list):
                klines = data
        else:
            err_msg = r.text[:200]
    except Exception as e:
        err_msg = str(e)

    rec = {
        "id": int(row["id"]),
        "symbol": sym,
        "fill_ms": fill_ms,
        "candle_open": candle_open,
        "http_status": http_status,
        "error": err_msg,
        "fetched": http_status is not None,
        "klines": klines,
    }
    return tid_str, rec


def compute_group_metrics(
    df_sub: pd.DataFrame,
    label: str,
    win_col: str = "win",
    r_col: str = "R_usd",
    indent: str = "    ",
) -> dict[str, Any]:
    df_sub = df_sub.copy().reset_index(drop=True)
    n_trades = len(df_sub)
    if n_trades == 0:
        print(f"{indent}* {label:<26} | N=  0 (empty)")
        return {"n_trades": 0, "n_clusters": 0}

    unique_g = df_sub["_group"].unique()
    K = len(unique_g)
    wins_t = int(df_sub[win_col].sum())
    losses_t = n_trades - wins_t
    wr_t = wins_t / n_trades
    w_t_lo, w_t_hi = wilson_ci(wins_t, n_trades)

    c_agg = df_sub.groupby("_group").agg(win_rate=(win_col, "mean"), R_val=(r_col, "mean"))
    eff_wins_c = float(c_agg["win_rate"].sum())
    wr_c = float(c_agg["win_rate"].mean())
    w_c_lo, w_c_hi = wilson_ci(eff_wins_c, K)

    g_to_idx = {g: df_sub.index[df_sub["_group"] == g].to_numpy() for g in unique_g}
    g_wr_arr = c_agg["win_rate"].to_numpy()
    g_r_arr = c_agg["R_val"].to_numpy()

    rng = np.random.RandomState(42)
    boot_t_wr, boot_t_mean_r, boot_t_med_r = [], [], []
    boot_c_wr, boot_c_mean_r, boot_c_med_r = [], [], []

    for _ in range(2000):
        sampled_g = rng.choice(unique_g, size=K, replace=True)
        boot_idx = np.concatenate([g_to_idx[g] for g in sampled_g])
        w_vals = df_sub[win_col].iloc[boot_idx].to_numpy()
        r_vals = df_sub[r_col].iloc[boot_idx].to_numpy()
        boot_t_wr.append(np.mean(w_vals))
        boot_t_mean_r.append(np.mean(r_vals))
        boot_t_med_r.append(np.median(r_vals))

        c_idx = rng.choice(K, size=K, replace=True)
        boot_c_wr.append(np.mean(g_wr_arr[c_idx]))
        boot_c_mean_r.append(np.mean(g_r_arr[c_idx]))
        boot_c_med_r.append(np.median(g_r_arr[c_idx]))

    pt_t_mean_r = float(df_sub[r_col].mean())
    pt_t_med_r = float(df_sub[r_col].median())
    pt_c_mean_r = float(c_agg["R_val"].mean())
    pt_c_med_r = float(c_agg["R_val"].median())
    tot_r = float(df_sub[r_col].sum())

    print(
        f"{indent}* {label:<26} | N={n_trades:3d} (TP={wins_t:2d}, SL={losses_t:3d}), K={K:3d} | "
        f"WR={wr_t*100:6.2f}% (Wilson:[{w_t_lo*100:5.2f}%,{w_t_hi*100:5.2f}%], Boot:[{np.percentile(boot_t_wr, 2.5)*100:5.2f}%,{np.percentile(boot_t_wr, 97.5)*100:5.2f}%]) | "
        f"Mean R={pt_t_mean_r:+7.4f}R (Boot:[{np.percentile(boot_t_mean_r, 2.5):+7.4f}R,{np.percentile(boot_t_mean_r, 97.5):+7.4f}R]) | "
        f"Cluster WR={wr_c*100:6.2f}%, Cluster Mean R={pt_c_mean_r:+7.4f}R ([{np.percentile(boot_c_mean_r, 2.5):+7.4f}R,{np.percentile(boot_c_mean_r, 97.5):+7.4f}R]) | "
        f"Total R={tot_r:+7.4f}R"
    )
    return {
        "n_trades": n_trades,
        "n_clusters": K,
        "wins": wins_t,
        "losses": losses_t,
        "wr_trade": wr_t,
        "wr_trade_wilson": (w_t_lo, w_t_hi),
        "wr_trade_boot": (float(np.percentile(boot_t_wr, 2.5)), float(np.percentile(boot_t_wr, 97.5))),
        "mean_r_trade": pt_t_mean_r,
        "mean_r_trade_boot": (float(np.percentile(boot_t_mean_r, 2.5)), float(np.percentile(boot_t_mean_r, 97.5))),
        "med_r_trade": pt_t_med_r,
        "wr_cluster": wr_c,
        "mean_r_cluster": pt_c_mean_r,
        "mean_r_cluster_boot": (float(np.percentile(boot_c_mean_r, 2.5)), float(np.percentile(boot_c_mean_r, 97.5))),
        "total_r": tot_r,
    }


def replay_single_reproducible_trade_1m(
    row: dict[str, Any],
    existing_replay_cache: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    """
    Exact 1m Mainnet Replay starting from fill minute (`candle_open = (fill_ms // 60000) * 60000`)
    up to 30 days (`candle_open + 30 * 24 * 60 * 60000`):
      - SL if low <= SL
      - TP if high >= TP
      - If BOTH low <= SL and high >= TP in the same 1m candle -> count SL (tie-break to SL).
      - Uses 1h Mainnet klines as an exact bounding envelope for full hours after the entry hour,
        and fetches exact 1m Mainnet klines for the entry hour and for any hour where
        `low_1h <= SL` or `high_1h >= TP`.
    """
    tid = int(row["id"])
    tid_str = str(tid)
    if tid_str in existing_replay_cache and existing_replay_cache[tid_str].get("replay_done") is True:
        return tid_str, existing_replay_cache[tid_str]

    sym = str(row["symbol"])
    fill_ms = int(float(row["entry_fill_time"]))
    fill_min_open = (fill_ms // 60000) * 60000
    horizon_ms = 30 * 24 * 60 * 60000
    end_min_open = fill_min_open + horizon_ms  # exclusive upper bound (43,200 minutes)

    sl = float(row["sl"])
    tp = float(row["tp1"])
    entry_limit = float(row["entry_price"])
    entry_fill_px = float(row.get("entry_fill_price") or entry_limit)

    hour_ms = 3600 * 1000
    first_hour_open = (fill_min_open // hour_ms) * hour_ms

    # Fetch 1h Mainnet klines covering [first_hour_open, end_min_open] (721 hours -> 1 request)
    r_1h = requests.get(
        "https://data-api.binance.vision/api/v3/klines",
        params={
            "symbol": sym,
            "interval": "1h",
            "startTime": first_hour_open,
            "endTime": end_min_open,
            "limit": 750,
        },
        timeout=15,
    )
    klines_1h = r_1h.json() if (r_1h.status_code == 200 and isinstance(r_1h.json(), list)) else []

    outcome = "CENSORED_30D"
    exit_min_open: int | None = None
    exit_low_1m: float | None = None
    exit_high_1m: float | None = None
    exit_close_1m: float | None = None
    both_hit_same_1m = False
    last_seen_close: float | None = None
    last_seen_ts: int | None = None

    for k1h in klines_1h:
        h_open = int(k1h[0])
        if h_open >= end_min_open:
            break
        h_high = float(k1h[2])
        h_low = float(k1h[3])
        h_close = float(k1h[4])
        last_seen_close = h_close
        last_seen_ts = int(k1h[6])

        # Check if this 1h candle could possibly contain a 1m SL or TP trigger
        if h_low <= sl or h_high >= tp:
            m_start = max(fill_min_open, h_open)
            m_end = min(end_min_open - 60000, h_open + hour_ms - 60000)
            if m_start > m_end:
                continue
            r_1m = requests.get(
                "https://data-api.binance.vision/api/v3/klines",
                params={
                    "symbol": sym,
                    "interval": "1m",
                    "startTime": m_start,
                    "endTime": m_end,
                    "limit": 65,
                },
                timeout=12,
            )
            klines_1m = r_1m.json() if (r_1m.status_code == 200 and isinstance(r_1m.json(), list)) else []
            for k1m in klines_1m:
                m_open = int(k1m[0])
                if m_open < fill_min_open or m_open >= end_min_open:
                    continue
                m_high = float(k1m[2])
                m_low = float(k1m[3])
                m_close = float(k1m[4])
                hit_sl = m_low <= sl
                hit_tp = m_high >= tp
                if hit_sl and hit_tp:
                    outcome = "SL_HIT"
                    both_hit_same_1m = True
                    exit_min_open = m_open
                    exit_low_1m = m_low
                    exit_high_1m = m_high
                    exit_close_1m = m_close
                    break
                elif hit_sl:
                    outcome = "SL_HIT"
                    exit_min_open = m_open
                    exit_low_1m = m_low
                    exit_high_1m = m_high
                    exit_close_1m = m_close
                    break
                elif hit_tp:
                    outcome = "TP_HIT"
                    exit_min_open = m_open
                    exit_low_1m = m_low
                    exit_high_1m = m_high
                    exit_close_1m = m_close
                    break
            if outcome in ("SL_HIT", "TP_HIT"):
                break

    # Structural RR using limit entry_price (and entry_fill_price)
    risk_per_unit = entry_limit - sl
    struct_rr = ((tp - entry_limit) / risk_per_unit) if risk_per_unit > 0 else float(row.get("planned_rr") or 2.0)
    mtm_r_30d = (
        ((last_seen_close - entry_limit) / risk_per_unit)
        if (last_seen_close is not None and risk_per_unit > 0)
        else 0.0
    )

    testnet_exit = str(row["exit_status"])
    testnet_r = float(row["R_usd"])

    if outcome == "TP_HIT":
        replay_r_struct = struct_rr
        replay_r_matched = testnet_r if testnet_exit == "TP_HIT" else struct_rr
        replay_win = 1
    elif outcome == "SL_HIT":
        replay_r_struct = -1.0
        replay_r_matched = testnet_r if testnet_exit == "SL_HIT" else -1.0456
        replay_win = 0
    else:
        replay_r_struct = np.nan
        replay_r_matched = np.nan
        replay_win = np.nan

    rec = {
        "id": tid,
        "symbol": sym,
        "fill_ms": fill_ms,
        "fill_min_open": fill_min_open,
        "entry_price": entry_limit,
        "entry_fill_price": entry_fill_px,
        "sl": sl,
        "tp1": tp,
        "struct_rr": struct_rr,
        "testnet_exit": testnet_exit,
        "testnet_r": testnet_r,
        "replay_outcome": outcome,
        "replay_win": replay_win,
        "replay_r_struct": replay_r_struct,
        "replay_r_matched": replay_r_matched,
        "both_hit_same_1m": both_hit_same_1m,
        "exit_min_open": exit_min_open,
        "exit_low_1m": exit_low_1m,
        "exit_high_1m": exit_high_1m,
        "exit_close_1m": exit_close_1m,
        "hold_minutes_replay": ((exit_min_open - fill_min_open) / 60000.0) if exit_min_open is not None else np.nan,
        "last_seen_close_30d": last_seen_close,
        "last_seen_ts_30d": last_seen_ts,
        "mtm_r_30d": mtm_r_30d,
        "n_1h_candles": len(klines_1h),
        "replay_done": True,
    }
    return tid_str, rec


def main() -> None:
    snapshot = json.loads(SNAPSHOT_FILE.read_text())
    raw_df = pd.DataFrame(snapshot["data"])
    snap_cache = json.loads(SNAPSHOT_1M_CACHE_FILE.read_text())

    # 1. Load / Fetch [-30m, +30m] Mainnet 1m klines for all 318 FILLED rows
    pm30_cache: dict[str, Any] = {}
    if MAINNET_1M_PM30M_CACHE_FILE.exists():
        try:
            pm30_cache = json.loads(MAINNET_1M_PM30M_CACHE_FILE.read_text())
        except Exception:
            pm30_cache = {}

    filled_df = raw_df[raw_df["entry_status"] == "FILLED"].copy().reset_index(drop=True)
    rows_to_query_pm30 = [
        r.to_dict()
        for _, r in filled_df.iterrows()
        if str(int(r["id"])) not in pm30_cache or not pm30_cache[str(int(r["id"]))].get("fetched")
    ]
    if rows_to_query_pm30:
        print(f"  Fetching [-30m, +30m] Mainnet 1m klines for {len(rows_to_query_pm30)} FILLED rows...")
        with ThreadPoolExecutor(max_workers=12) as ex:
            futs = [ex.submit(fetch_mainnet_1m_pm30m_for_row, r, pm30_cache) for r in rows_to_query_pm30]
            for f in as_completed(futs):
                k_str, rec = f.result()
                pm30_cache[k_str] = rec
        MAINNET_1M_PM30M_CACHE_FILE.write_text(
            json.dumps(pm30_cache, separators=(",", ":")), encoding="utf-8"
        )

    # Also ensure MAINNET_1M_CACHE_FILE ([-2m, +3m]) is populated for confirm_spot_n195.py
    if not MAINNET_1M_CACHE_FILE.exists():
        mn_short = {}
        for k_str, rec in pm30_cache.items():
            c_open = int(rec["candle_open"])
            kl_sub = [
                k for k in (rec.get("klines") or [])
                if (c_open - 2 * 60000) <= int(k[0]) <= (c_open + 3 * 60000)
            ]
            mn_short[k_str] = {**rec, "klines": kl_sub}
        MAINNET_1M_CACHE_FILE.write_text(json.dumps(mn_short, separators=(",", ":")), encoding="utf-8")

    # Classify each FILLED row under W in {2, 10, 30} minutes
    meta_rows = []
    for _, r in filled_df.iterrows():
        tid = int(r["id"])
        fill_ms = int(float(r["entry_fill_time"]))
        ep = float(r["entry_price"])
        kl_pm30 = (pm30_cache.get(str(tid)) or {}).get("klines") or []

        tn_klines = fetch_1m_klines_window(str(r["symbol"]), fill_ms, trade_id=tid)
        w_info = is_wick_fill_from_1m_klines(fill_ms, tn_klines)

        row_meta: dict[str, Any] = {
            "id": tid,
            "is_wick_fill": w_info["is_wick_fill"],
            "wick_status": w_info["wick"],
        }
        for w_min in (2, 10, 30):
            c_info = classify_mainnet_reproducibility(
                entry_fill_ms=fill_ms,
                entry_price=ep,
                mainnet_klines=kl_pm30,
                window_minutes=w_min,
            )
            row_meta[f"status_pm{w_min}"] = c_info["repro_status"]
            row_meta[f"bucket_pm{w_min}"] = c_info["distance_bucket"]
            row_meta[f"gap_pct_pm{w_min}"] = c_info["low_minus_entry_pct"]
            row_meta[f"min_low_pm{w_min}"] = c_info["min_low_mainnet"]
        meta_rows.append(row_meta)

    meta_df = pd.DataFrame(meta_rows)
    merged = filled_df.merge(meta_df, on="id", how="left")
    merged["_group"] = assign_cluster_group(merged)
    merged["win"] = (merged["exit_status"] == "TP_HIT").astype(int)
    merged["R_usd"] = (
        pd.to_numeric(merged["realized_pnl_usd"], errors="coerce")
        / pd.to_numeric(merged["max_loss_usd"], errors="coerce")
    )

    is_res = merged["exit_status"].isin(["TP_HIT", "SL_HIT"])
    is_excl = merged["exit_reason"].isin(SPOT_EXCLUDED_EXIT_REASONS)
    clean = merged[is_res & (~is_excl)].copy().reset_index(drop=True)

    # Add 4h features for Task 2
    btc_map = fetch_btc_4h_map()
    sym_cache_dir = ROOT / "ml" / "cache" / "symbols_4h"
    sym_maps = {}
    for p in sym_cache_dir.glob("*.json"):
        with open(p) as f:
            sym_maps[p.stem] = {int(k): v for k, v in json.load(f).items()}

    clean["btc_4h_change_pct"] = [
        compute_btc_momentum(r["entry_fill_time"], btc_map)[0] for _, r in clean.iterrows()
    ]
    clean["own_symbol_1d_return"] = [
        compute_own_symbol_1d_trend(r["entry_fill_time"], sym_maps.get(r["symbol"], {}), lookback=6)[0]
        for _, r in clean.iterrows()
    ]
    clean["fill_dt"] = pd.to_datetime(clean["entry_fill_time"], unit="ms", utc=True)
    clean["day_block"] = clean["fill_dt"].dt.floor("D")

    dev = clean[clean["exit_time"] <= CUTOFF_T_EXIT_TIME_MS].copy().reset_index(drop=True)
    hold_full = clean[clean["entry_fill_time"] > CUTOFF_T_EXIT_TIME_MS].copy().reset_index(drop=True)
    hold_nw = hold_full[~hold_full["is_wick_fill"]].copy().reset_index(drop=True)
    straddle = clean[
        (clean["entry_fill_time"] <= CUTOFF_T_EXIT_TIME_MS) & (clean["exit_time"] > CUTOFF_T_EXIT_TIME_MS)
    ].copy().reset_index(drop=True)

    # =========================================================================
    # TASK 1: SENSITIVITAS JENDELA REPRODUCIBILITY (±2m, ±10m, ±30m) & BUCKET JARAK
    # =========================================================================
    print("=" * 100)
    print("TASK 1: SENSITIVITAS JENDELA REPRODUCIBILITY (±2m, ±10m, ±30m) & BUCKET JARAK (<1%, 1-3%, >3%)")
    print("=" * 100)

    periods = [
        ("1. DEV SET (exit_time <= T, N=185)", dev),
        ("2. HOLDOUT SET FULL (entry_fill_time > T, N=105)", hold_full),
        ("3. HOLDOUT SET NON-WICK (entry_fill_time > T, is_wick_fill=False, N=83)", hold_nw),
        ("4. STRADDLE SET (N=9)", straddle),
        ("5. ALL CLEAN RESOLVED (N=299)", clean),
    ]

    for w_min in (2, 10, 30):
        s_col = f"status_pm{w_min}"
        b_col = f"bucket_pm{w_min}"
        print(f"\n  >>> JENDELA REPRODUCIBILITY: ±{w_min} MENIT ([fill_min - {w_min}m, fill_min + {w_min}m]) <<<")
        for p_name, p_df in periods:
            n_tot = len(p_df)
            n_rep = int((p_df[s_col] == "reproducible").sum())
            n_not = int((p_df[s_col] == "not_reproducible").sum())
            n_unk = int((p_df[s_col] == "unknown").sum())
            n_known = n_rep + n_not
            n_b1 = int((p_df[b_col] == "<1%").sum())
            n_b2 = int((p_df[b_col] == "1-3%").sum())
            n_b3 = int((p_df[b_col] == ">3%").sum())

            pct_rep_known = (n_rep / n_known * 100.0) if n_known > 0 else 0.0
            pct_not_known = (n_not / n_known * 100.0) if n_known > 0 else 0.0
            print(
                f"\n    --- {p_name} [±{w_min}m] ---\n"
                f"      Proporsi: Reproducible={n_rep}/{n_tot} ({n_rep/n_tot*100:.2f}% total | {pct_rep_known:.2f}% known) | "
                f"Not-Repro={n_not}/{n_tot} ({n_not/n_tot*100:.2f}% total | {pct_not_known:.2f}% known; "
                f"<1%={n_b1}, 1-3%={n_b2}, >3%={n_b3}) | Unknown={n_unk}/{n_tot} ({n_unk/n_tot*100:.2f}%)"
            )
            compute_group_metrics(p_df[p_df[s_col] == "reproducible"], "Reproducible (<=0%)", indent="      ")
            compute_group_metrics(p_df[p_df[s_col] == "not_reproducible"], "Not-Repro (Total >0%)", indent="      ")
            compute_group_metrics(p_df[p_df[b_col] == "<1%"], "  Bucket <1% (0-1%)", indent="      ")
            compute_group_metrics(p_df[p_df[b_col] == "1-3%"], "  Bucket 1-3%", indent="      ")
            compute_group_metrics(p_df[p_df[b_col] == ">3%"], "  Bucket >3%", indent="      ")
            if n_unk > 0:
                compute_group_metrics(p_df[p_df[s_col] == "unknown"], "Unknown (No Mainnet)", indent="      ")

    # =========================================================================
    # TASK 2: PIPELINE BEKU PADA HOLDOUT REPRODUCIBLE-ONLY (78 BARIS) &
    #         PREDIKSI NOT-REPRODUCIBLE DI HOLDOUT (105 BARIS)
    # =========================================================================
    print("\n" + "=" * 100)
    print("TASK 2: PIPELINE BEKU PADA HOLDOUT REPRODUCIBLE-ONLY (78 BARIS) & AUC PREDIKSI NOT-REPRODUCIBLE")
    print("=" * 100)

    hold_repro_78 = hold_full[hold_full["status_pm2"] == "reproducible"].copy().reset_index(drop=True)
    dev_repro_106 = dev[dev["status_pm2"] == "reproducible"].copy().reset_index(drop=True)

    print(
        f"  Positives Count Summary:\n"
        f"    - Dev Full (N={len(dev)}): TP_HIT (win=1) = {int(dev['win'].sum())}, SL_HIT (win=0) = {int((dev['win']==0).sum())}\n"
        f"    - Dev Reproducible-Only (N={len(dev_repro_106)}): TP_HIT (win=1) = {int(dev_repro_106['win'].sum())}, SL_HIT (win=0) = {int((dev_repro_106['win']==0).sum())}\n"
        f"    - Holdout Full (N={len(hold_full)}): TP_HIT (win=1) = {int(hold_full['win'].sum())}, SL_HIT (win=0) = {int((hold_full['win']==0).sum())}\n"
        f"    - Holdout Reproducible-Only (N={len(hold_repro_78)}): TP_HIT (win=1) = {int(hold_repro_78['win'].sum())}, SL_HIT (win=0) = {int((hold_repro_78['win']==0).sum())}\n"
        f"    - Holdout Not-Reproducible Target (N={len(hold_full)}): not_reproducible=1 has {int((hold_full['status_pm2']=='not_reproducible').sum())} positives, reproducible=0 has {int((hold_full['status_pm2']=='reproducible').sum())} negatives"
    )

    # 2A. Train on Dev Full (185 rows) -> Evaluate on Holdout Reproducible-Only (78 rows)
    res_78_from_dev185 = evaluate_confirmation_subset(
        train_df=dev,
        pool_df=hold_repro_78,
        btc_map=btc_map,
        label="2A. HOLDOUT REPRODUCIBLE-ONLY (78 ROWS) | TRAINED ON DEV FULL (185 ROWS)",
    )

    # 2B. Train on Dev Reproducible-Only (106 rows) -> Evaluate on Holdout Reproducible-Only (78 rows)
    res_78_from_dev106 = evaluate_confirmation_subset(
        train_df=dev_repro_106,
        pool_df=hold_repro_78,
        btc_map=btc_map,
        label="2B. HOLDOUT REPRODUCIBLE-ONLY (78 ROWS) | TRAINED ON DEV REPRODUCIBLE-ONLY (106 ROWS)",
    )

    # 2C. Predicting not-reproducible in Holdout (105 rows: 27 positives vs 78 negatives)
    y_hold_not_repro = (hold_full["status_pm2"] == "not_reproducible").astype(int).to_numpy()
    btc_hold_raw = pd.to_numeric(hold_full["btc_4h_change_pct"], errors="coerce")
    n_btc_nan = int(btc_hold_raw.isna().sum())
    btc_hold_vals = btc_hold_raw.fillna(0.0).to_numpy()
    auc_univar_pos = float(roc_auc_score(y_hold_not_repro, btc_hold_vals))
    auc_univar_neg = float(roc_auc_score(y_hold_not_repro, -btc_hold_vals))
    valid_btc_mask = btc_hold_raw.notna().to_numpy()
    auc_univar_pos_nonan = float(roc_auc_score(y_hold_not_repro[valid_btc_mask], btc_hold_raw[valid_btc_mask].to_numpy()))

    mean_btc_not = float(btc_hold_raw[hold_full["status_pm2"] == "not_reproducible"].mean())
    med_btc_not = float(btc_hold_raw[hold_full["status_pm2"] == "not_reproducible"].median())
    mean_btc_rep = float(btc_hold_raw[hold_full["status_pm2"] == "reproducible"].mean())
    med_btc_rep = float(btc_hold_raw[hold_full["status_pm2"] == "reproducible"].median())

    # Frozen pipeline trained on Dev Known (N=174: 68 not_reproducible positives, 106 reproducible negatives)
    dev_known = dev[dev["status_pm2"].isin(["reproducible", "not_reproducible"])].copy().reset_index(drop=True)
    y_dev_not_repro = (dev_known["status_pm2"] == "not_reproducible").astype(int)

    X_tr_nr_base = build_X(dev_known, [])
    X_te_nr_base = align_train_test_X(X_tr_nr_base, build_X(hold_full, []))
    pipe_nr_base = make_pipe()

    X_tr_nr_btc = build_X(dev_known, ["btc_4h_change_pct"])
    X_te_nr_btc = align_train_test_X(X_tr_nr_btc, build_X(hold_full, ["btc_4h_change_pct"]))
    pipe_nr_btc = make_pipe()

    # Also train win-model on Dev Full (185) and check how its predicted probabilities score y_hold_not_repro
    X_tr_win_base = build_X(dev, [])
    X_te_win_base = align_train_test_X(X_tr_win_base, build_X(hold_full, []))
    pipe_win_base = make_pipe()

    X_tr_win_btc = build_X(dev, ["btc_4h_change_pct"])
    X_te_win_btc = align_train_test_X(X_tr_win_btc, build_X(hold_full, ["btc_4h_change_pct"]))
    pipe_win_btc = make_pipe()

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pipe_nr_base.fit(X_tr_nr_base, y_dev_not_repro)
        pipe_nr_btc.fit(X_tr_nr_btc, y_dev_not_repro)
        pipe_win_base.fit(X_tr_win_base, dev["win"])
        pipe_win_btc.fit(X_tr_win_btc, dev["win"])

    preds_nr_base = pipe_nr_base.predict_proba(X_te_nr_base)[:, 1]
    preds_nr_btc = pipe_nr_btc.predict_proba(X_te_nr_btc)[:, 1]
    auc_nr_base = float(roc_auc_score(y_hold_not_repro, preds_nr_base))
    auc_nr_btc = float(roc_auc_score(y_hold_not_repro, preds_nr_btc))
    delta_nr_btc = auc_nr_btc - auc_nr_base

    # Placebo circular shift for predicting not_reproducible in Holdout
    dev_nr_for_placebo = dev_known.copy()
    dev_nr_for_placebo["win"] = y_dev_not_repro.to_numpy()
    hold_nr_for_placebo = hold_full.copy()
    hold_nr_for_placebo["win"] = y_hold_not_repro
    placebo_nr = run_placebo_circular_shift_btc(
        dev_nr_for_placebo, hold_nr_for_placebo, btc_map, auc_nr_base, delta_nr_btc
    )

    preds_win_base = pipe_win_base.predict_proba(X_te_win_base)[:, 1]
    preds_win_btc = pipe_win_btc.predict_proba(X_te_win_btc)[:, 1]
    auc_winmodel_base_on_nr = float(roc_auc_score(y_hold_not_repro, preds_win_base))
    auc_winmodel_btc_on_nr = float(roc_auc_score(y_hold_not_repro, preds_win_btc))
    delta_winmodel_on_nr = auc_winmodel_btc_on_nr - auc_winmodel_base_on_nr

    print(
        f"\n  === 2C. PREDIKSI NOT-REPRODUCIBLE DI HOLDOUT (N=105: Positif=27 not_reproducible, Negatif=78 reproducible) ===\n"
        f"    1) Univariate Fitur `btc_4h_change_pct` terhadap Target `not_reproducible` (27/105 positif; NaN->0 sesuai build_X={n_btc_nan} baris):\n"
        f"       - AUC(+btc_4h_change_pct, fillna=0, N=105) = {auc_univar_pos:.4f} | AUC(-btc_4h_change_pct) = {auc_univar_neg:.4f} | AUC(non-NaN N={int(valid_btc_mask.sum())}) = {auc_univar_pos_nonan:.4f}\n"
        f"       - Distribusi `btc_4h_change_pct` di Holdout:\n"
        f"           * Not-Reproducible (N=27): Mean = {mean_btc_not:+.4f}%, Median = {med_btc_not:+.4f}%\n"
        f"           * Reproducible     (N=78): Mean = {mean_btc_rep:+.4f}%, Median = {med_btc_rep:+.4f}%\n"
        f"    2) Pipeline Beku Dilatih untuk Target `not_reproducible` (Train: Dev Known N=174 [68 pos, 106 neg] -> Test: Holdout N=105 [27 pos, 78 neg]):\n"
        f"       - baseline_v2 AUC                = {auc_nr_base:.4f}\n"
        f"       - baseline_v2 + btc_momentum AUC = {auc_nr_btc:.4f} (Delta = {delta_nr_btc:+.4f})\n"
        f"       - Placebo Circular Shift (1000x) = p={placebo_nr['p_value']:.4f} ({placebo_nr['count_ge']}/1000, Rank #{placebo_nr['rank']}/1001)\n"
        f"    3) Skor Model `win` (Dilatih pada Dev N=185 [76 TP_HIT] -> Diuji memisahkan `not_reproducible` [27 pos] di Holdout N=105):\n"
        f"       - baseline_v2 (win-model) AUC memprediksi not_reproducible                = {auc_winmodel_base_on_nr:.4f}\n"
        f"       - baseline_v2 + btc_momentum (win-model) AUC memprediksi not_reproducible = {auc_winmodel_btc_on_nr:.4f} (Delta = {delta_winmodel_on_nr:+.4f})"
    )

    # =========================================================================
    # TASK 3: REPLAY MAINNET 1M UNTUK 190 ENTRI REPRODUCIBLE (BATAS 30 HARI)
    # =========================================================================
    print("\n" + "=" * 100)
    print("TASK 3: REPLAY MAINNET 1M UNTUK 190 ENTRI REPRODUCIBLE (SL <= low, TP >= high, TIE -> SL, MAX 30 HARI)")
    print("=" * 100)

    repro_190 = clean[clean["status_pm2"] == "reproducible"].copy().reset_index(drop=True)
    replay_cache: dict[str, Any] = {}
    if MAINNET_REPLAY_CACHE_FILE.exists():
        try:
            replay_cache = json.loads(MAINNET_REPLAY_CACHE_FILE.read_text())
        except Exception:
            replay_cache = {}

    to_replay = [
        r.to_dict()
        for _, r in repro_190.iterrows()
        if str(int(r["id"])) not in replay_cache or not replay_cache[str(int(r["id"]))].get("replay_done")
    ]
    if to_replay:
        print(f"  Running 1m Mainnet Replay (up to 30 days) for {len(to_replay)} reproducible trades...")
        with ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(replay_single_reproducible_trade_1m, r, replay_cache) for r in to_replay]
            for f in as_completed(futs):
                k_str, rec = f.result()
                replay_cache[k_str] = rec
        MAINNET_REPLAY_CACHE_FILE.write_text(
            json.dumps(replay_cache, separators=(",", ":")), encoding="utf-8"
        )

    rep_records = [replay_cache[str(int(r["id"]))] for _, r in repro_190.iterrows()]
    rep_df = pd.DataFrame(rep_records)
    repro_merged = repro_190.merge(
        rep_df[
            [
                "id",
                "struct_rr",
                "replay_outcome",
                "replay_win",
                "replay_r_struct",
                "replay_r_matched",
                "both_hit_same_1m",
                "exit_min_open",
                "hold_minutes_replay",
                "mtm_r_30d",
            ]
        ],
        on="id",
        how="left",
    )
    # Also compute Testnet structural R for exact apple-to-apple comparison alongside Testnet realized R_usd
    repro_merged["testnet_r_struct"] = np.where(
        repro_merged["win"] == 1, repro_merged["struct_rr"], -1.0
    )

    n_cens = int((repro_merged["replay_outcome"] == "CENSORED_30D").sum())
    n_both = int(repro_merged["both_hit_same_1m"].sum())
    print(
        f"  Total Reproducible Trades Replayed: {len(repro_merged)} | "
        f"Resolved within 30d: {len(repro_merged) - n_cens} | Censored (>30d): {n_cens} | "
        f"Both SL & TP in same 1m candle (counted as SL): {n_both}"
    )

    # Print transition matrix
    ctab = pd.crosstab(
        repro_merged["exit_status"],
        repro_merged["replay_outcome"],
        margins=True,
    )
    print("\n  Matriks Transisi Outcome (Baris = Testnet DB `exit_status`, Kolom = Mainnet 1m `replay_outcome`):")
    for line in str(ctab).splitlines():
        print(f"    {line}")

    # List discordant or censored rows
    discordant = repro_merged[repro_merged["exit_status"] != repro_merged["replay_outcome"]].copy()
    print(f"\n  Daftar Baris Berbeda Outcome (Testnet vs Replay Mainnet 1m) atau Censored ({len(discordant)} baris):")
    for _, dr in discordant.iterrows():
        period_tag = (
            "DEV"
            if dr["exit_time"] <= CUTOFF_T_EXIT_TIME_MS
            else ("HOLDOUT" if dr["entry_fill_time"] > CUTOFF_T_EXIT_TIME_MS else "STRADDLE")
        )
        print(
            f"    - ID {int(dr['id']):3d} ({dr['symbol']:<12}, {period_tag:<8}): "
            f"Testnet={dr['exit_status']:<6} (R_usd={dr['R_usd']:+6.3f}R, R_struct={dr['testnet_r_struct']:+6.3f}R) -> "
            f"Replay={dr['replay_outcome']:<12} (R_struct={dr['replay_r_struct'] if pd.notna(dr['replay_r_struct']) else np.nan:+6.3f}R, "
            f"R_matched={dr['replay_r_matched'] if pd.notna(dr['replay_r_matched']) else np.nan:+6.3f}R, "
            f"hold_min={dr['hold_minutes_replay'] if pd.notna(dr['hold_minutes_replay']) else -1:.0f}m, "
            f"both_1m={bool(dr['both_hit_same_1m'])}, mtm_30d={dr['mtm_r_30d']:+6.3f}R)"
        )

    repro_dev = repro_merged[repro_merged["exit_time"] <= CUTOFF_T_EXIT_TIME_MS].copy().reset_index(drop=True)
    repro_hold = repro_merged[repro_merged["entry_fill_time"] > CUTOFF_T_EXIT_TIME_MS].copy().reset_index(drop=True)
    repro_strad = repro_merged[
        (repro_merged["entry_fill_time"] <= CUTOFF_T_EXIT_TIME_MS)
        & (repro_merged["exit_time"] > CUTOFF_T_EXIT_TIME_MS)
    ].copy().reset_index(drop=True)

    for rp_name, rp_df in [
        ("1. DEV REPRODUCIBLE (N=106)", repro_dev),
        ("2. HOLDOUT REPRODUCIBLE (N=78)", repro_hold),
        ("3. STRADDLE REPRODUCIBLE (N=6)", repro_strad),
        ("4. ALL REPRODUCIBLE (N=190)", repro_merged),
    ]:
        n_c = int((rp_df["replay_outcome"] == "CENSORED_30D").sum())
        rp_res = rp_df[rp_df["replay_outcome"].isin(["TP_HIT", "SL_HIT"])].copy().reset_index(drop=True)
        rp_res["replay_win_int"] = rp_res["replay_win"].astype(int)
        print(f"\n  === REPLAY VS TESTNET: {rp_name} (Resolved Replay={len(rp_res)}/{len(rp_df)}, Censored 30d={n_c}) ===")
        compute_group_metrics(rp_df, "Testnet (Realized R_usd)", win_col="win", r_col="R_usd", indent="    ")
        compute_group_metrics(rp_df, "Testnet (Structural R)", win_col="win", r_col="testnet_r_struct", indent="    ")
        compute_group_metrics(rp_res, "Replay 1m (Matched R)", win_col="replay_win_int", r_col="replay_r_matched", indent="    ")
        compute_group_metrics(rp_res, "Replay 1m (Structural R)", win_col="replay_win_int", r_col="replay_r_struct", indent="    ")
        if n_c > 0:
            # Also show if censored rows are imputed as MTM 30d or SL_HIT (-1R) or TP_HIT (+struct_rr)
            rp_mtm = rp_df.copy()
            rp_mtm["w_mtm"] = rp_mtm["replay_win"].fillna(0).astype(int)
            rp_mtm["r_mtm"] = rp_mtm["replay_r_struct"].fillna(rp_mtm["mtm_r_30d"])
            compute_group_metrics(rp_mtm, "Replay 1m (+Censored MTM)", win_col="w_mtm", r_col="r_mtm", indent="    ")


if __name__ == "__main__":
    main()
