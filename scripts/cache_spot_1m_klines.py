#!/usr/bin/env python3
"""
scripts/cache_spot_1m_klines.py
===============================
Backup 1m Testnet kline cacher for Spot fills post-2026-10-24T17:01:23Z (id > 371).

- Queries live `trades_spot` rows via `fetch_all_spot()` (read-only; never modifies DB).
- For each filled trade with `id > 371` and `created_at > '2026-10-24T17:01:23Z'`, fetches
  1m klines over `[fill_minute - 2m, fill_minute + 3m]` from Binance Spot Testnet
  (`core.paper_trade_executor.get_testnet_client()`) and saves to:
      `ml/cache/klines_1m_fills/trade_{id}_{symbol}_{fill_ms}.json`
- Supports `--dry-run` (read-only check without writing files) and `--force` (re-fetch existing).
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dotenv import load_dotenv
load_dotenv(ROOT / ".env")

import pandas as pd

from core.paper_trade_executor import get_testnet_client
from ml.confirm_spot_n195 import (
    BOUNDARY_CREATED_AT_UTC,
    BOUNDARY_ID,
    POST_N195_1M_CACHE_DIR,
    is_wick_fill_from_1m_klines,
)
from services.supabase_client import fetch_all_spot


def fmt_ts(ms: int | float | None) -> str:
    if ms is None or pd.isna(ms):
        return "None"
    return datetime.fromtimestamp(float(ms) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def run_cache_post_n195_fills(
    dry_run: bool = False,
    force: bool = False,
    cache_dir: Path = POST_N195_1M_CACHE_DIR,
) -> dict[str, Any]:
    rows = fetch_all_spot()
    df = pd.DataFrame(rows)
    if df.empty:
        print("  [CACHE 1M] No rows returned by fetch_all_spot().")
        return {"total_rows": 0, "post_fills": 0, "cached_existing": 0, "fetched_ok": 0, "failed": 0}

    df["id_num"] = pd.to_numeric(df["id"], errors="coerce").fillna(-1).astype(int)
    df["created_dt"] = pd.to_datetime(df["created_at"], utc=True, errors="coerce")

    post_b = df[(df["id_num"] > BOUNDARY_ID) & (df["created_dt"] > BOUNDARY_CREATED_AT_UTC)].copy()
    post_fills = post_b[
        (post_b["entry_status"] == "FILLED") | post_b["entry_fill_time"].notna()
    ].copy().sort_values("id_num")

    if not dry_run:
        cache_dir.mkdir(parents=True, exist_ok=True)

    spot_client = get_testnet_client()
    cached_existing = 0
    fetched_ok = 0
    failed = 0
    wick_counts = {"wick": 0, "non-wick": 0, "tidak diketahui": 0}

    print(
        f"  [CACHE 1M] Total DB rows={len(df)} | Post-boundary rows={len(post_b)} | "
        f"Post-boundary FILLED={len(post_fills)} | dry_run={dry_run} | cache_dir={cache_dir}"
    )

    for _, r in post_fills.iterrows():
        tid = int(r["id_num"])
        sym = str(r["symbol"])
        fill_ms = int(float(r["entry_fill_time"]))
        candle_open = (fill_ms // 60000) * 60000
        start_ts = candle_open - 2 * 60000
        end_ts = candle_open + 3 * 60000
        out_file = cache_dir / f"trade_{tid}_{sym}_{fill_ms}.json"

        if out_file.exists() and not force:
            try:
                existing_rec = json.loads(out_file.read_text())
                klines = existing_rec.get("klines") or []
                if klines:
                    w_eval = is_wick_fill_from_1m_klines(fill_ms, klines, source="testnet")
                    wick_counts[w_eval["wick"]] = wick_counts.get(w_eval["wick"], 0) + 1
                    cached_existing += 1
                    continue
            except Exception:
                pass

        klines = []
        err_str = None
        try:
            klines = spot_client.get_klines(
                symbol=sym, interval="1m", startTime=start_ts, endTime=end_ts, limit=10
            )
        except Exception as e:
            err_str = str(e)

        w_eval = is_wick_fill_from_1m_klines(fill_ms, klines, source="testnet")
        wick_lbl = w_eval["wick"]
        wick_counts[wick_lbl] = wick_counts.get(wick_lbl, 0) + 1

        if klines and w_eval["kline_found"]:
            fetched_ok += 1
            if not dry_run:
                payload = {
                    "id": tid,
                    "symbol": sym,
                    "fill_ms": fill_ms,
                    "candle_open": candle_open,
                    "source": "testnet",
                    "cached_at_utc": datetime.now(timezone.utc).isoformat(),
                    "wick_eval": w_eval,
                    "klines": klines,
                }
                out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        else:
            failed += 1

        print(
            f"    - ID {tid:3d} ({sym:<12}): fill_dt={fmt_ts(fill_ms)} | exit={str(r.get('exit_status')):<8} | "
            f"klines_len={len(klines)} | wick={wick_lbl:<15} "
            f"(drop={w_eval['drop_pct']:.2f}%, reb={w_eval['rebound_frac']:.1f}%)"
            + (f" | err={err_str}" if err_str else "")
        )

    summary = {
        "total_rows": len(df),
        "post_boundary_rows": len(post_b),
        "post_fills": len(post_fills),
        "cached_existing": cached_existing,
        "fetched_ok": fetched_ok,
        "failed": failed,
        "wick_breakdown": wick_counts,
        "dry_run": dry_run,
        "cache_dir": str(cache_dir),
    }
    print(f"  [CACHE 1M SUMMARY] {json.dumps(summary)}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Cache 1m Testnet klines for post-N=195 Spot fills.")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and verify without writing files.")
    parser.add_argument("--force", action="store_true", help="Re-fetch even if cache file exists.")
    args = parser.parse_args()
    run_cache_post_n195_fills(dry_run=args.dry_run, force=args.force)


if __name__ == "__main__":
    main()

