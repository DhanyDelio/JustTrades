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
    RULE_FILE,
    SNAPSHOT_1M_CACHE_FILE,
    append_confirm_run_log,
    classify_mainnet_reproducibility,
    compute_btc_momentum,
    compute_own_symbol_1d_trend,
    determine_gate_verdict,
    evaluate_censoring_sensitivity,
    evaluate_confirmation_subset,
    fetch_1m_klines_window,
    fetch_btc_4h_map,
    fetch_mainnet_1m_klines_window,
    is_wick_fill_from_1m_klines,
    load_and_verify_frozen_training_set,
    select_fixed_cluster_cohort,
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

        # Tag wick-fill and Mainnet reproducibility using locked definitions in ml/confirm_spot_n195.py
        wick_flags = []
        wick_statuses = []
        repro_statuses = []
        for _, r in cls.clean_df.iterrows():
            klines_1m = fetch_1m_klines_window(
                symbol=str(r["symbol"]),
                fill_ms=int(r["entry_fill_time"]),
                trade_id=int(r["id"]),
            )
            w_res = is_wick_fill_from_1m_klines(int(r["entry_fill_time"]), klines_1m)
            wick_flags.append(w_res["is_wick_fill"])
            wick_statuses.append(w_res["wick"])

            mn_klines = fetch_mainnet_1m_klines_window(
                symbol=str(r["symbol"]),
                fill_ms=int(r["entry_fill_time"]),
                trade_id=int(r["id"]),
                window_minutes=2,
                allow_network=False,
            )
            r_res = classify_mainnet_reproducibility(
                int(r["entry_fill_time"]),
                float(r["entry_price"]),
                mn_klines,
                window_minutes=2,
            )
            repro_statuses.append(r_res["repro_status"])
        cls.clean_df["is_wick_fill"] = wick_flags
        cls.clean_df["wick_status"] = wick_statuses
        cls.clean_df["mainnet_repro_status"] = repro_statuses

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
        self.assertEqual(res_105["n_wick_unknown"], 5)
        self.assertAlmostEqual(res_105["aucs"]["baseline_v2"], 0.5000, places=4)
        self.assertAlmostEqual(res_105["aucs"]["baseline_v2 + btc_momentum"], 0.6152, places=4)
        self.assertAlmostEqual(res_105["delta_btc_momentum"], 0.1152, places=4)
        self.assertAlmostEqual(res_105["placebo"]["p_value"], 0.0050, places=4)
        self.assertEqual(res_105["placebo"]["count_ge"], 5)
        self.assertEqual(res_105["placebo"]["rank"], 6)

        # 2. Without Wick-Fill (83-row Holdout: 78 confirmed non-wick + 5 unknown fail-open)
        dev_nw = self.dev_df[~self.dev_df["is_wick_fill"]].copy().reset_index(drop=True)
        hold_nw = self.holdout_df[~self.holdout_df["is_wick_fill"]].copy().reset_index(drop=True)
        self.assertEqual(len(dev_nw), 185)
        self.assertEqual(len(hold_nw), 83)
        hold_nw_unk_ids = sorted(
            hold_nw.loc[hold_nw["wick_status"] == "tidak diketahui", "id"].astype(int).tolist()
        )
        self.assertEqual(hold_nw_unk_ids, [208, 235, 238, 240, 241])
        self.assertEqual(int((hold_nw["wick_status"] == "non-wick").sum()), 78)

        res_83 = evaluate_confirmation_subset(
            train_df=dev_nw,
            pool_df=hold_nw,
            btc_map=self.btc_map,
            label="GOLDEN TEST: HOLDOUT WITHOUT WICK-FILL (83 ROWS)",
        )
        self.assertEqual(res_83["n_rows"], 83)
        self.assertEqual(res_83["n_wick_unknown"], 5)
        self.assertAlmostEqual(res_83["aucs"]["baseline_v2"], 0.5686, places=4)
        self.assertAlmostEqual(res_83["aucs"]["baseline_v2 + btc_momentum"], 0.6324, places=4)
        self.assertAlmostEqual(res_83["delta_btc_momentum"], 0.0637, places=4)
        self.assertAlmostEqual(res_83["placebo"]["p_value"], 0.0490, places=4)
        self.assertEqual(res_83["placebo"]["count_ge"], 49)
        self.assertEqual(res_83["placebo"]["rank"], 47)

        # 3. Mainnet Reproducible-Only (78-row Holdout, 13 positives)
        hold_repro = (
            self.holdout_df[self.holdout_df["mainnet_repro_status"] == "reproducible"]
            .copy()
            .reset_index(drop=True)
        )
        self.assertEqual(len(hold_repro), 78)
        self.assertEqual(int(hold_repro["win"].sum()), 13)
        res_78 = evaluate_confirmation_subset(
            train_df=self.dev_df,
            pool_df=hold_repro,
            btc_map=self.btc_map,
            label="GOLDEN TEST: HOLDOUT MAINNET REPRODUCIBLE ONLY (78 ROWS)",
        )
        self.assertEqual(res_78["n_rows"], 78)
        self.assertEqual(res_78["n_wick_unknown"], 3)
        self.assertAlmostEqual(res_78["aucs"]["baseline_v2"], 0.5822, places=4)
        self.assertAlmostEqual(res_78["aucs"]["baseline_v2 + btc_momentum"], 0.5870, places=4)
        self.assertAlmostEqual(res_78["delta_btc_momentum"], 0.0047, places=4)
        self.assertAlmostEqual(res_78["placebo"]["p_value"], 0.3930, places=4)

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
                    "n_wick_unknown": 3,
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
            self.assertEqual(r2["n_wick_unknown"], 3)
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

    def test_v140_fixed_cluster_cohort_and_90pct_resolution_and_censoring_sensitivity(self) -> None:
        """
        Verify Rule v1.4.0:
          1. Stage 1 = exact first 75 clusters by entry order; Stage 2 = exact first 150 clusters.
          2. Formal evaluation blocked (< 90% resolved -> PENDING_RESOLUTION, is_formal=False)
             and does not consume the formal Stage 1 slot.
          3. Formal evaluation allowed when >= 90% resolved, reporting censored OPEN
             win/loss sensitivity bounds (all_win vs all_loss).
        """
        rule_spec = json.loads(RULE_FILE.read_text())
        self.assertEqual(rule_spec["rule_version"], "1.4.1")
        self.assertEqual(rule_spec["decision_gate"]["minimum_cohort_resolution_rate"], 0.90)
        self.assertIn("mainnet_reproducible_only", rule_spec["secondary_sensitivity"])

        # Build synthetic post-boundary pool of 160 singleton clusters in shuffled order
        base_ms = 1793000000000
        rows = []
        for idx in range(160):
            # Intentionally reverse ID order vs fill_ms order for two rows to verify sorting by entry_fill_time
            fill_ms = base_ms + idx * 3600_000
            rows.append({
                "id": 400 + idx,
                "symbol": "BTCUSDT" if idx % 2 == 0 else "ETHUSDT",
                "created_at": "2026-10-25T00:00:00Z",
                "correlation_cluster_id": f"cluster_{idx:03d}",
                "entry_status": "FILLED",
                "entry_fill_time": fill_ms,
                "entry_fill_price": 100.0,
                "sl": 98.0,
                "tp1": 106.0,
                "planned_rr": 3.0,
                "risk_pct": 2.0,
                "max_loss_usd": 0.24,
                "realized_pnl_usd": 0.72 if idx % 3 == 0 else -0.24,
                "zone_touches": 3,
                "atr_pct_at_entry": 2.1,
                "zone_type": "T1",
                "oco_placed": True,
                "oco_reconciliation_status": "FULLY_PROTECTED",
                "exit_reason": "TP_HIT" if idx % 3 == 0 else "SL_HIT",
                # In first 75 clusters (idx 0..74): make 8 OPEN (67/75 = 89.33% < 90%)
                "exit_status": "OPEN" if (67 <= idx < 75) else ("TP_HIT" if idx % 3 == 0 else "SL_HIT"),
            })
        pool_df = pd.DataFrame(rows).sample(frac=1.0, random_state=42).reset_index(drop=True)

        # 1. Stage 1 cohort selection: exact first 75 clusters by entry_fill_time (< 90% resolved)
        c75_pending = select_fixed_cluster_cohort(pool_df, target_clusters=75, min_resolution_rate=0.90)
        self.assertEqual(c75_pending["n_clusters"], 75)
        self.assertEqual(c75_pending["selected_clusters"], [f"cluster_{i:03d}" for i in range(75)])
        self.assertEqual(c75_pending["n_filled_total"], 75)
        self.assertEqual(c75_pending["n_resolved"], 67)
        self.assertEqual(c75_pending["n_censored_open"], 8)
        self.assertAlmostEqual(c75_pending["resolution_rate"], 67 / 75, places=6)
        self.assertFalse(c75_pending["resolution_ok"])
        self.assertEqual(c75_pending["status"], "PENDING_RESOLUTION")

        gate_pending = determine_gate_verdict(
            n_clusters=75,
            n_daily_blocks=16,
            delta_auc=0.08,
            placebo_p=0.01,
            ci95_lower=0.02,
            ci975_lower=0.01,
            resolution_rate=c75_pending["resolution_rate"],
            min_resolution_rate=0.90,
            n_censored_open=c75_pending["n_censored_open"],
        )
        self.assertEqual(gate_pending["verdict"], "PENDING_RESOLUTION")

        # 2. Now resolve 3 of the 8 OPEN trades -> 70/75 = 93.33% resolved (>= 90%), 5 censored OPEN
        pool_df_ready = pool_df.copy()
        pool_df_ready.loc[pool_df_ready["correlation_cluster_id"].isin(["cluster_067", "cluster_068", "cluster_069"]), "exit_status"] = "SL_HIT"
        c75_ready = select_fixed_cluster_cohort(pool_df_ready, target_clusters=75, min_resolution_rate=0.90)
        self.assertTrue(c75_ready["resolution_ok"])
        self.assertEqual(c75_ready["status"], "READY_FOR_FORMAL_EVAL")
        self.assertEqual(c75_ready["n_resolved"], 70)
        self.assertEqual(c75_ready["n_censored_open"], 5)

        # Prepare features on resolved_df and censored_open_df for censoring sensitivity check
        res_df = c75_ready["resolved_df"].copy()
        open_df = c75_ready["censored_open_df"].copy()
        res_df["btc_4h_change_pct"] = 0.25
        open_df["btc_4h_change_pct"] = -0.15
        sens = evaluate_censoring_sensitivity(self.dev_df, res_df, open_df)
        self.assertEqual(sens["n_resolved"], 70)
        self.assertEqual(sens["n_censored_open"], 5)
        self.assertEqual(sens["n_total"], 75)
        self.assertIsNotNone(sens["all_win"])
        self.assertIsNotNone(sens["all_loss"])
        self.assertGreater(
            sens["all_win"]["mean_r_structural_payoff"],
            sens["all_loss"]["mean_r_structural_payoff"],
        )

        # 3. Verify Stage 2 selects exact first 150 clusters by entry order
        c150 = select_fixed_cluster_cohort(pool_df_ready, target_clusters=150, min_resolution_rate=0.90)
        self.assertEqual(c150["n_clusters"], 150)
        self.assertEqual(c150["selected_clusters"], [f"cluster_{i:03d}" for i in range(150)])
        self.assertEqual(c150["n_resolved"], 145)
        self.assertEqual(c150["n_censored_open"], 5)
        self.assertTrue(c150["resolution_ok"])

        # 4. Verify run log does NOT consume formal slot on PENDING_RESOLUTION, then locks on >= 90%
        with tempfile.TemporaryDirectory() as tmpdir:
            log_file = Path(tmpdir) / "confirm_runs.jsonl"
            r_pend = append_confirm_run_log(
                {
                    "n_rows": 67,
                    "n_censored_open": 8,
                    "resolution_rate": 67 / 75,
                    "n_clusters": 75,
                    "delta_btc_momentum": 0.08,
                    "placebo": {"p_value": 0.01},
                    "gate": gate_pending,
                },
                log_path=log_file,
                timestamp_utc="2026-11-20T00:00:00Z",
            )
            self.assertFalse(r_pend["is_formal_evaluation"])
            self.assertEqual(r_pend["verdict"], "PENDING_RESOLUTION")

            r_formal = append_confirm_run_log(
                {
                    "n_rows": 70,
                    "n_censored_open": 5,
                    "resolution_rate": 70 / 75,
                    "n_clusters": 75,
                    "delta_btc_momentum": 0.08,
                    "placebo": {"p_value": 0.01},
                    "gate": {"stage": "STAGE_1_75_CLUSTERS", "verdict": "SUPPORTED"},
                },
                log_path=log_file,
                timestamp_utc="2026-11-22T00:00:00Z",
            )
            self.assertTrue(r_formal["is_formal_evaluation"])
            self.assertEqual(r_formal["verdict"], "SUPPORTED")

    def test_1m_cache_source_field_and_no_mainnet_fallback_fail_open(self) -> None:
        """
        Verify Task 1:
          1. Every record in ml/cache/spot_1m_fill_klines_n195.json has a 'source' field
             ('testnet': 116, 'mainnet': 191, 'none': 11).
          2. Mainnet fallback is removed: fetch_1m_klines_window returns [] for mainnet/none records,
             and is_wick_fill_from_1m_klines fails open with wick='tidak diketahui' and is_wick_fill=False.
        """
        cache_data = json.loads(SNAPSHOT_1M_CACHE_FILE.read_text())
        self.assertEqual(len(cache_data), 318)
        sources = [rec.get("source") for rec in cache_data.values()]
        self.assertTrue(all(s in ("testnet", "mainnet", "none") for s in sources))
        self.assertEqual(sources.count("testnet"), 116)
        self.assertEqual(sources.count("mainnet"), 191)
        self.assertEqual(sources.count("none"), 11)

        # Mainnet record (ID 1) must NOT be used for wick detection -> fail-open 'tidak diketahui'
        rec_1 = cache_data["1"]
        self.assertEqual(rec_1["source"], "mainnet")
        kl_1 = fetch_1m_klines_window(rec_1["symbol"], int(rec_1["fill_ms"]), trade_id=1)
        self.assertEqual(kl_1, [])
        w_1 = is_wick_fill_from_1m_klines(int(rec_1["fill_ms"]), kl_1)
        self.assertEqual(w_1["wick"], "tidak diketahui")
        self.assertFalse(w_1["is_wick_fill"])

        # Explicit source='mainnet' even with non-empty klines must fail open ('tidak diketahui')
        w_explicit_mn = is_wick_fill_from_1m_klines(
            int(rec_1["fill_ms"]), rec_1["klines"], source="mainnet"
        )
        self.assertEqual(w_explicit_mn["wick"], "tidak diketahui")
        self.assertFalse(w_explicit_mn["is_wick_fill"])

        # Testnet wick record (ID 315 ARBUSDT) -> source='testnet', wick='wick', is_wick_fill=True
        rec_315 = cache_data["315"]
        self.assertEqual(rec_315["source"], "testnet")
        kl_315 = fetch_1m_klines_window(rec_315["symbol"], int(rec_315["fill_ms"]), trade_id=315)
        self.assertEqual(len(kl_315), 6)
        w_315 = is_wick_fill_from_1m_klines(int(rec_315["fill_ms"]), kl_315, source="testnet")
        self.assertEqual(w_315["wick"], "wick")
        self.assertTrue(w_315["is_wick_fill"])


if __name__ == "__main__":
    unittest.main()

