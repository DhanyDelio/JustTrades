"""
JustTrades — Stage 1.1 Minimal Deployment Hardening Regression Suite.

Verifies all seven non-negotiable deployment safety invariants (strictly local,
zero external network/DB/VM/Docker calls):
  1. Missing environment variables never activate any executor (`live_bot` + all 3 executors).
  2. Empty, whitespace, boolean-like ("true"/"yes"/"on"), or invalid values never activate any executor.
  3. All three executors (`tokocrypto_executor.py`, `paper_trade_executor.py`,
     `futures_trade_executor.py`) refuse execution when disabled, AND `ENABLE_TOKO=1`
     remains blocked by the Stage 1.1 Section 4 Toko Production Activation Gate while
     `TOKO_PRODUCTION_ACTIVATION_UNLOCKED != '1'`; disabled `live_bot.run_cycle()` spawns
     zero executor subprocesses and does NOT call `send_heartbeat()` (`public.trades_spot` untouched).
  4. `docker-compose.yml` and `docker-compose.override.yml` lock `ENABLE_SPOT=0`,
     `ENABLE_FUTURES=0`, `ENABLE_TOKO=0`, and `TOKO_PRODUCTION_ACTIVATION_UNLOCKED=0`,
     mount `.env` read-only (`:ro`), and keep override tool services gated behind `profiles: ["tools"]`.
  5. `.github/workflows/deploy.yml` never injects `ENABLE_TOKO=1` or `TOKO_TRADING_PHASE=PHASE_3`,
     locks all execution flags to `0`, and blocks deploying stale pre-V7 `14f3257...`.
  6. Rollback in `.github/workflows/deploy.yml` uses deterministic `git reset --hard`
     (without destructive untracked-file wiping), re-locks all executor flags to `0`,
     and verifies tracked Git cleanliness, `.env`, and container health post-rollback.
  7. Runtime imports, `.dockerignore` build-context filtering, `Dockerfile`, and
     `requirements-bot.txt` remain compatible and exclude dashboard bloat & local venv/cache/logs.
"""

from __future__ import annotations

import fnmatch
import importlib
import os
from pathlib import Path
import re
import subprocess
import sys
import unittest
from unittest.mock import patch

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("TESTING", "1")
os.environ.setdefault("MPLCONFIGDIR", "/tmp/mplconfig_jt")

REPO_ROOT = Path(__file__).resolve().parents[1]


def _evaluate_dockerignore_included_paths(root: Path, dockerignore_text: str) -> list[Path]:
    patterns: list[tuple[bool, str]] = []
    for raw in dockerignore_text.splitlines():
        s = raw.strip()
        if not s or s.startswith("#"):
            continue
        neg = s.startswith("!")
        if neg:
            s = s[1:].strip()
        s = s.strip("/")
        patterns.append((neg, s))

    def _is_ignored(rel_posix: str) -> bool:
        parts = rel_posix.split("/")
        ignored = False
        for neg, pat in patterns:
            matched = False
            if "/" in pat:
                if (
                    rel_posix == pat
                    or rel_posix.startswith(pat + "/")
                    or fnmatch.fnmatch(rel_posix, pat)
                ):
                    matched = True
            else:
                if (
                    parts[0] == pat
                    or fnmatch.fnmatch(parts[0], pat)
                    or fnmatch.fnmatch(parts[-1], pat)
                ):
                    matched = True
            if matched:
                ignored = not neg
        return ignored

    kept: list[Path] = []
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        rel = p.relative_to(root).as_posix()
        if not _is_ignored(rel):
            kept.append(p)
    return kept


class TestStage11MinimalDeploymentHardening(unittest.TestCase):
    # ------------------------------------------------------------------
    # 1 & 2. Missing, empty, and invalid env vars stay fail-closed + heartbeat isolation
    # ------------------------------------------------------------------
    def test_01_missing_empty_and_invalid_env_vars_fail_closed_and_heartbeat_isolated(self) -> None:
        import live_bot

        clean_env = {
            k: v
            for k, v in os.environ.items()
            if k
            not in (
                "ENABLE_SPOT",
                "ENABLE_FUTURES",
                "ENABLE_TOKO",
                "TOKO_PRODUCTION_ACTIVATION_UNLOCKED",
            )
        }
        # Invariant 1: Missing env vars -> all disabled, zero subprocesses, zero trades_spot mutation
        with patch.dict(os.environ, clean_env, clear=True):
            self.assertFalse(live_bot.is_pipeline_enabled("ENABLE_SPOT"))
            self.assertFalse(live_bot.is_pipeline_enabled("ENABLE_FUTURES"))
            self.assertFalse(live_bot.is_pipeline_enabled("ENABLE_TOKO"))
            self.assertFalse(live_bot.is_toko_production_activation_unlocked())

            with patch.object(live_bot.subprocess, "run") as m_subproc, patch(
                "services.supabase_client.upsert_heartbeat"
            ) as m_upsert_hb, patch(
                "services.supabase_client.send_heartbeat"
            ) as m_send_spot_hb:
                live_bot.run_cycle()

            m_subproc.assert_not_called()
            m_upsert_hb.assert_called_once()
            m_send_spot_hb.assert_not_called()

        # Invariant 2: Empty, whitespace, and invalid/ambiguous truthy strings -> strictly False
        invalid_values = ["", " ", "\t\n", "0", "00", "false", "False", "true", "TRUE", "yes", "on", "2", "enable"]
        for bad in invalid_values:
            with patch.dict(
                os.environ,
                {
                    **clean_env,
                    "ENABLE_SPOT": bad,
                    "ENABLE_FUTURES": bad,
                    "ENABLE_TOKO": bad,
                    "TOKO_PRODUCTION_ACTIVATION_UNLOCKED": bad,
                },
                clear=True,
            ):
                self.assertFalse(live_bot.is_pipeline_enabled("ENABLE_SPOT"), f"Accepted bad={bad!r}")
                self.assertFalse(live_bot.is_pipeline_enabled("ENABLE_FUTURES"), f"Accepted bad={bad!r}")
                self.assertFalse(live_bot.is_pipeline_enabled("ENABLE_TOKO"), f"Accepted bad={bad!r}")
                self.assertFalse(
                    live_bot.is_toko_production_activation_unlocked(), f"Unlocked Toko on bad={bad!r}"
                )

        # Section 4 Hard Gate in live_bot: ENABLE_TOKO="1" WITHOUT unlock token MUST still block subprocess!
        with patch.dict(
            os.environ,
            {**clean_env, "ENABLE_TOKO": "1"},
            clear=True,
        ), patch.object(live_bot.subprocess, "run") as m_subproc_gate, patch(
            "services.supabase_client.upsert_heartbeat"
        ), patch("services.supabase_client.send_heartbeat") as m_spot_hb_gate:
            self.assertTrue(live_bot.is_pipeline_enabled("ENABLE_TOKO"))
            self.assertFalse(live_bot.is_toko_production_activation_unlocked())
            live_bot.run_cycle()
            m_subproc_gate.assert_not_called()
            m_spot_hb_gate.assert_not_called()

    # ------------------------------------------------------------------
    # 3. All three child executors refuse operations when disabled (+ Toko hard activation gate)
    # ------------------------------------------------------------------
    def test_02_all_three_child_executors_refuse_execution_when_disabled_or_toko_gate_locked(
        self,
    ) -> None:
        import core.futures_trade_executor as core_fte
        import core.paper_trade_executor as core_pte
        import futures_trade_executor as root_fte
        import paper_trade_executor as root_pte
        import tokocrypto_executor as te

        base_env = {
            "PATH": os.environ.get("PATH", ""),
            "APP_ENV": "test",
            "TESTING": "1",
            "MPLCONFIGDIR": "/tmp/mplconfig_jt",
        }

        # Direct in-process entrypoint checks (missing / "0" / invalid)
        for bad_val in (None, "", "0", "true", "yes"):
            env_patch = dict(base_env)
            if bad_val is not None:
                env_patch["ENABLE_SPOT"] = bad_val
                env_patch["ENABLE_FUTURES"] = bad_val
                env_patch["ENABLE_TOKO"] = bad_val
            with patch.dict(os.environ, env_patch, clear=True):
                with self.assertRaises(SystemExit) as e_sp1, patch.object(
                    sys, "argv", ["paper_trade_executor.py", "--check-positions"]
                ):
                    root_pte.main()
                self.assertEqual(e_sp1.exception.code, 1)

                with self.assertRaises(SystemExit) as e_sp2, patch.object(
                    sys, "argv", ["paper_trade_executor.py", "--propose-all", "--dry-run"]
                ):
                    core_pte.main()
                self.assertEqual(e_sp2.exception.code, 1)

                with self.assertRaises(SystemExit) as e_ft1, patch.object(
                    sys, "argv", ["futures_trade_executor.py", "--check-positions"]
                ):
                    root_fte.main()
                self.assertEqual(e_ft1.exception.code, 1)

                with self.assertRaises(SystemExit) as e_ft2, patch.object(
                    sys, "argv", ["futures_trade_executor.py", "--propose"]
                ):
                    core_fte.main()
                self.assertEqual(e_ft2.exception.code, 1)

                with self.assertRaises(SystemExit) as e_tk1, patch.object(
                    sys, "argv", ["tokocrypto_executor.py", "--check-positions"]
                ):
                    te.main()
                self.assertEqual(e_tk1.exception.code, 1)

        # Stage 1.1 Section 4 Hard Gate: ENABLE_TOKO="1" MUST STILL fail closed when unlock gate is absent/"0"
        for unlock_val in (None, "", "0", "true"):
            env_toko = {**base_env, "ENABLE_TOKO": "1"}
            if unlock_val is not None:
                env_toko["TOKO_PRODUCTION_ACTIVATION_UNLOCKED"] = unlock_val
            with patch.dict(os.environ, env_toko, clear=True):
                ok, reason = te.is_toko_executor_enabled()
                self.assertFalse(ok)
                self.assertIn("TOKO_PRODUCTION_ACTIVATION_GATE", reason)
                with self.assertRaises(SystemExit) as e_gate, patch.object(
                    sys, "argv", ["tokocrypto_executor.py", "--propose"]
                ):
                    te.main()
                self.assertEqual(e_gate.exception.code, 1)
                with self.assertRaises(SystemExit):
                    te.cmd_propose()
                with self.assertRaises(SystemExit):
                    te.cmd_check_positions()

        # Subprocess CLI verification: invoking each wrapper script with missing flags exits rc=1 immediately
        for script_and_arg in (
            ("paper_trade_executor.py", "--check-positions"),
            ("futures_trade_executor.py", "--check-positions"),
            ("tokocrypto_executor.py", "--check-positions"),
        ):
            proc = subprocess.run(
                [sys.executable, str(REPO_ROOT / script_and_arg[0]), script_and_arg[1]],
                env=base_env,
                capture_output=True,
                text=True,
                timeout=15.0,
            )
            self.assertEqual(proc.returncode, 1, f"{script_and_arg} did not exit 1: {proc.stdout} {proc.stderr}")
            self.assertIn("[GUARD]", proc.stdout)

    # ------------------------------------------------------------------
    # 4. Docker Compose & override keep all three flags locked to 0
    # ------------------------------------------------------------------
    def test_03_docker_compose_and_override_lock_all_executors_to_zero(self) -> None:
        compose_txt = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        override_txt = (REPO_ROOT / "docker-compose.override.yml").read_text(encoding="utf-8")

        for required_line in (
            "- ENABLE_SPOT=0",
            "- ENABLE_FUTURES=0",
            "- ENABLE_TOKO=0",
            "- TOKO_PRODUCTION_ACTIVATION_UNLOCKED=0",
            "- ./.env:/app/.env:ro",
            'max-size: "10m"',
            'max-file: "5"',
        ):
            self.assertIn(required_line, compose_txt)

        for forbidden_pat in (
            r"ENABLE_SPOT\s*=\s*1",
            r"ENABLE_FUTURES\s*=\s*1",
            r"ENABLE_TOKO\s*=\s*1",
            r"TOKO_PRODUCTION_ACTIVATION_UNLOCKED\s*=\s*1",
        ):
            self.assertIsNone(re.search(forbidden_pat, compose_txt))
            self.assertIsNone(re.search(forbidden_pat, override_txt))

        # Every service in docker-compose.override.yml (`train_v2`, `walk_forward`, `audit_model`)
        # must stay behind `profiles: ["tools"]`, `restart: "no"`, and lock all 3 flags to 0.
        self.assertEqual(override_txt.count('profiles: ["tools"]'), 3)
        self.assertEqual(override_txt.count('restart: "no"'), 3)
        self.assertEqual(override_txt.count("- ENABLE_SPOT=0"), 3)
        self.assertEqual(override_txt.count("- ENABLE_FUTURES=0"), 3)
        self.assertEqual(override_txt.count("- ENABLE_TOKO=0"), 3)
        self.assertNotIn("swing_trade:", override_txt)

    # ------------------------------------------------------------------
    # 5 & 6. GitHub Actions deploy.yml safety & deterministic trading-disabled rollback
    # ------------------------------------------------------------------
    def test_04_deploy_workflow_never_enables_toko_and_rollback_preserves_trading_disabled(
        self,
    ) -> None:
        wf = (REPO_ROOT / ".github/workflows/deploy.yml").read_text(encoding="utf-8")

        # Invariant 5: Must NOT inject ENABLE_TOKO=1 or TOKO_TRADING_PHASE=PHASE_3
        self.assertIsNone(re.search(r"^\s*ENABLE_TOKO\s*=\s*1\b", wf, flags=re.MULTILINE))
        self.assertIsNone(re.search(r"^\s*ENABLE_SPOT\s*=\s*1\b", wf, flags=re.MULTILINE))
        self.assertIsNone(re.search(r"^\s*ENABLE_FUTURES\s*=\s*1\b", wf, flags=re.MULTILINE))
        self.assertNotIn("TOKO_TRADING_PHASE=PHASE_3", wf)

        # Must inject all four fail-closed 0 flags and block stale pre-V7 baseline commit
        for expected in (
            "ENABLE_SPOT=0",
            "ENABLE_FUTURES=0",
            "ENABLE_TOKO=0",
            "TOKO_PRODUCTION_ACTIVATION_UNLOCKED=0",
            "14f3257ecda8c25bb5a44f435dfc8161d6c29a98",
        ):
            self.assertIn(expected, wf)

        # Invariant 6: Rollback must NOT use dirty `git checkout "${PREV_HASH}" -- .` or blind `git clean`,
        # must reset tracked files cleanly, re-lock flags to 0, and verify tracked Git state + env + container health
        self.assertNotIn('git checkout "${PREV_HASH}" -- .', wf)
        self.assertIsNone(re.search(r"^\s*git\s+clean\b", wf, flags=re.MULTILINE))
        rollback_idx = wf.index("id: rollback")
        rollback_section = wf[rollback_idx:]
        for required_rb in (
            'git reset --hard "${PREV_FULL_HASH}"',
            '"ENABLE_SPOT=0"',
            '"ENABLE_FUTURES=0"',
            '"ENABLE_TOKO=0"',
            '"TOKO_PRODUCTION_ACTIVATION_UNLOCKED=0"',
            "git status --porcelain --untracked-files=no",
            "docker compose ps",
            "docker exec swing_trade_bot",
        ):
            self.assertIn(required_rb, rollback_section)

    # ------------------------------------------------------------------
    # 7. Runtime imports, Dockerfile, requirements-bot.txt & .dockerignore build context
    # ------------------------------------------------------------------
    def test_05_runtime_imports_and_docker_build_context_cleanup(self) -> None:
        # 7a. All runtime modules import cleanly
        for mod_name in (
            "live_bot",
            "tokocrypto_executor",
            "paper_trade_executor",
            "futures_trade_executor",
            "core.paper_trade_executor",
            "core.futures_trade_executor",
            "core.clients.tokocrypto_client",
            "core.clients.tokocrypto_order_executor",
            "core.executors.tokocrypto_position_monitor",
            "services.supabase_client",
            "services.chart_analyzer",
            "ml.ml_scorer",
        ):
            mod = importlib.import_module(mod_name)
            self.assertIsNotNone(mod)

        # 7b. Dockerfile & requirements-bot.txt remove build-essential and dashboard bloat
        dockerfile_txt = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
        req_bot_txt = (REPO_ROOT / "requirements-bot.txt").read_text(encoding="utf-8")
        req_dev_txt = (REPO_ROOT / "requirements.txt").read_text(encoding="utf-8")

        self.assertNotIn("build-essential", dockerfile_txt)
        self.assertIn("requirements-bot.txt", dockerfile_txt)
        self.assertIn("-r requirements-bot.txt", req_dev_txt)

        for dash_only in ("streamlit", "plotly", "streamlit-autorefresh", "pyarrow"):
            self.assertNotIn(dash_only, req_bot_txt.lower())

        for needed_runtime in (
            "pandas",
            "numpy",
            "scikit-learn",
            "python-binance",
            "python-dotenv",
            "requests",
            "mplfinance",
            "matplotlib",
            "supabase",
            "websocket-client",
            "joblib",
            "pytz",
        ):
            self.assertIn(needed_runtime, req_bot_txt.lower())

        # 7c. .dockerignore excludes heavy local directories while retaining runtime source & ML v3 model
        dockerignore_txt = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
        included = _evaluate_dockerignore_included_paths(REPO_ROOT, dockerignore_txt)
        included_rels = {p.relative_to(REPO_ROOT).as_posix() for p in included}
        total_bytes = sum(p.stat().st_size for p in included)

        for excluded_prefix in (
            "venv/",
            ".venv/",
            "logs/",
            "ml/cache/",
            "ml/snapshots/",
            "ml/reports/",
            "reports/",
            "tests/",
            "docs/",
        ):
            leaked = [r for r in included_rels if r.startswith(excluded_prefix)]
            self.assertEqual(leaked, [], f".dockerignore leaked {excluded_prefix}: {leaked[:5]}")
        self.assertNotIn(".env", included_rels)

        for must_keep in (
            "live_bot.py",
            "tokocrypto_executor.py",
            "paper_trade_executor.py",
            "futures_trade_executor.py",
            "requirements-bot.txt",
            "services/supabase_client.py",
            "services/chart_analyzer.py",
            "core/clients/tokocrypto_order_executor.py",
            "core/executors/tokocrypto_position_monitor.py",
            "ml/ml_scorer.py",
            "ml/models/v3/v3_e2_btc_regime.joblib",
        ):
            self.assertIn(must_keep, included_rels, f".dockerignore accidentally excluded {must_keep}")

        # Build context must stay compact (< 10 MiB; down from 603.66 MiB pre-fix!)
        self.assertLess(total_bytes, 10 * 1024 * 1024, f"Build context still bloated: {total_bytes} bytes")


if __name__ == "__main__":
    unittest.main()
