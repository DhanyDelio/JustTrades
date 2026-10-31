"""
tests/test_confirm_spot_golden.py
=================================
Golden reproduction & audit-log unit tests for ml/confirm_spot_n195.py:
1. Evaluates the frozen N=195 snapshot's Dev/Holdout split through
   ml/confirm_spot_n195.py's evaluation pathway (evaluate_confirmation_subset)
   and verifies exact reproduction of:
   - Full Holdout (105 rows):
       baseline_v2 AUC          = 0.5000
       +btc_momentum AUC        = 0.6152
       Delta AUC (+btc_momentum)= +0.1152
       Placebo p-value          = 0.0050 (5/1000, Rank #6/1001)
   - Holdout Without Wick-Fill (83 rows):
       baseline_v2 AUC          = 0.5686
       +btc_momentum AUC        = 0.6324
       Delta AUC (+btc_momentum)= +0.0637
       Placebo p-value          = 0.0490 (49/1000, Rank #47/1001)
2. Verifies append-only run log (append_confirm_run_log):
   - Pre-gate (< 75 clusters) -> DESCRIPTIVE_ONLY (is_formal_evaluation=False).
   - First evaluation at >= 75 clusters -> formal evaluation (is_formal_evaluation=True).
   - Subsequent runs at Stage 1 -> DESCRIPTIVE_ONLY (is_formal_evaluation=False).
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from ml.confirm_spot_n195 import (
    append_confirm_run_log,
    compute_btc_momentum,
    compute_own_symbol_1d_trend,
    evaluate_confirmation_subset,
    fetch_1m_klines_window,
    fetch_btc_4h_map,
    is_wick_fill_from_1m_klines,
    load_and_verify_frozen_training_set,
)

ROOT = Path(__file__).parent.parent
CUTOFF_T_EXIT_TIME_MS = 1791003617360.0


class TestConfirmSpotGolden(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.clean_df = load_and_verify_frozen_training_set()
        cls.btc_map = fetch_btc_4h_map()

        sym_cache_dir = ROOT / "ml" / "cache" / "symbols_4h"
        cls.sym_maps = {}
        for p in sym_cache_dir.glob("*.json"):
            with open(p) as f:
                cls.sym_maps[p.stem] = {int(k): v for k, v in json.load(f).items()}

        cls.clean_df["btc_4h_change_pct"] = [
            compute_btc_momentum(r["entry_fill_time"], cls.btc_map)[0]
            for _, r in cls.clean_df.iterrows()
        ]
        cls.clean_df["own_symbol_1d_return"] = [
            compute_own_symbol_1d_trend(
                r["entry_fill_time"], cls.sym_maps.get(r["symbol"], {}), lookback=6
            )[0]
            for _, r in cls.clean_df.iterrows()
        ]
        cls.clean_df["fill_dt"] = pd.to_datetime(cls.clean_df["entry_fill_time"], unit="ms", utc=True)
        cls.clean_df["day_block"] = cls.clean_df["fill_dt"].dt.floor("D")

        # Tag wick-fill using locked definition in ml/confirm_spot_n195.py
        wick_flags = []
        for _, r in cls.clean_df.iterrows():
            klines_1m = fetch_1m_klines_window(
                symbol=str(r["symbol"]),
                fill_ms=int(r["entry_fill_time"]),
                trade_id=int(r["id"]),
            )
            w_res = is_wick_fill_from_1m_klines(int(r["entry_fill_time"]), klines_1m)
            wick_flags.append(w_res["is_wick_fill"])
        cls.clean_df["is_wick_fill"] = wick_flags

        cls.dev_df = (
            cls.clean_df[cls.clean_df["exit_time"] <= CUTOFF_T_EXIT_TIME_MS]
            .copy()
            .reset_index(drop=True)
        )
        cls.holdout_df = (
            cls.clean_df[cls.clean_df["entry_fill_time"] > CUTOFF_T_EXIT_TIME_MS]
            .copy()
            .reset_index(drop=True)
        )

    def test_golden_holdout_105_rows_and_83_rows_no_wick(self) -> None:
        """Verify exact golden reproduction for 105-row full holdout and 83-row non-wick holdout."""
        self.assertEqual(len(self.dev_df), 185)
        self.assertEqual(len(self.holdout_df), 105)

        # 1. Full 105-row Holdout
        res_105 = evaluate_confirmation_subset(
            train_df=self.dev_df,
            pool_df=self.holdout_df,
            btc_map=self.btc_map,
            label="GOLDEN TEST: FULL HOLDOUT (105 ROWS)",
        )
        self.assertEqual(res_105["n_rows"], 105)
        self.assertAlmostEqual(res_105["aucs"]["baseline_v2"], 0.5000, places=4)
        self.assertAlmostEqual(res_105["aucs"]["baseline_v2 + btc_momentum"], 0.6152, places=4)
        self.assertAlmostEqual(res_105["delta_btc_momentum"], 0.1152, places=4)
        self.assertAlmostEqual(res_105["placebo"]["p_value"], 0.0050, places=4)
        self.assertEqual(res_105["placebo"]["count_ge"], 5)
        self.assertEqual(res_105["placebo"]["rank"], 6)

        # 2. Without Wick-Fill (83-row Holdout)
        dev_nw = self.dev_df[~self.dev_df["is_wick_fill"]].copy().reset_index(drop=True)
        hold_nw = self.holdout_df[~self.holdout_df["is_wick_fill"]].copy().reset_index(drop=True)
        self.assertEqual(len(dev_nw), 185)
        self.assertEqual(len(hold_nw), 83)

        res_83 = evaluate_confirmation_subset(
            train_df=dev_nw,
            pool_df=hold_nw,
            btc_map=self.btc_map,
            label="GOLDEN TEST: HOLDOUT WITHOUT WICK-FILL (83 ROWS)",
        )
        self.assertEqual(res_83["n_rows"], 83)
        self.assertAlmostEqual(res_83["aucs"]["baseline_v2"], 0.5686, places=4)
        self.assertAlmostEqual(res_83["aucs"]["baseline_v2 + btc_momentum"], 0.6324, places=4)
        self.assertAlmostEqual(res_83["delta_btc_momentum"], 0.0637, places=4)
        self.assertAlmostEqual(res_83["placebo"]["p_value"], 0.0490, places=4)
        self.assertEqual(res_83["placebo"]["count_ge"], 49)
        self.assertEqual(res_83["placebo"]["rank"], 47)

    def test_append_only_run_log_first_formal_only_rule(self) -> None:
        """Verify append-only JSONL log marks only the first >=75 cluster evaluation as formal."""
        with tempfile.TemporaryDirectory() as tmpdir:
            log_file = Path(tmpdir) / "confirm_runs.jsonl"

            # 1. Pre-gate run (30 clusters < 75) -> descriptive
            r1 = append_confirm_run_log(
                {
                    "n_rows": 45,
                    "n_clusters": 30,
                    "delta_btc_momentum": 0.08,
                    "placebo": {"p_value": 0.02},
                    "gate": {"stage": "PRE_GATE_DESCRIPTIVE", "verdict": "DESCRIPTIVE_ONLY"},
                },
                log_path=log_file,
                timestamp_utc="2026-11-10T00:00:00Z",
            )
            self.assertFalse(r1["is_formal_evaluation"])
            self.assertEqual(r1["verdict"], "DESCRIPTIVE_ONLY")

            # 2. First Stage 1 run at >= 75 clusters (76 clusters) -> formal evaluation
            r2 = append_confirm_run_log(
                {
                    "n_rows": 110,
                    "n_clusters": 76,
                    "delta_btc_momentum": 0.09,
                    "placebo": {"p_value": 0.015},
                    "gate": {"stage": "STAGE_1_75_CLUSTERS", "verdict": "SUPPORTED"},
                },
                log_path=log_file,
                timestamp_utc="2026-11-25T00:00:00Z",
            )
            self.assertTrue(r2["is_formal_evaluation"])
            self.assertEqual(r2["verdict"], "SUPPORTED")
            self.assertTrue(len(r2["spec_hash"]) == 64)

            # 3. Subsequent run at Stage 1 (85 clusters) -> strictly descriptive
            r3 = append_confirm_run_log(
                {
                    "n_rows": 125,
                    "n_clusters": 85,
                    "delta_btc_momentum": 0.07,
                    "placebo": {"p_value": 0.03},
                    "gate": {"stage": "STAGE_1_75_CLUSTERS", "verdict": "SUPPORTED"},
                },
                log_path=log_file,
                timestamp_utc="2026-11-28T00:00:00Z",
            )
            self.assertFalse(r3["is_formal_evaluation"])
            self.assertEqual(r3["verdict"], "DESCRIPTIVE_ONLY")

            lines = log_file.read_text().strip().splitlines()
            self.assertEqual(len(lines), 3)
            parsed = [json.loads(line) for line in lines]
            self.assertEqual([p["n_cluster"] for p in parsed], [30, 76, 85])
            self.assertEqual([p["is_formal_evaluation"] for p in parsed], [False, True, False])


if __name__ == "__main__":
    unittest.main()
