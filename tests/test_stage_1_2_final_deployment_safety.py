"""
JustTrades — Stage 1.2 Final Deployment Safety Review Regression Suite.

Covers the critical Stage 1.2 invariants (strictly local, zero external calls):
  1. Rollback & Deploy Data Safety (real temporary Git repository simulation):
     - `git reset --hard "${PREV_FULL_HASH}"` removes newly added tracked files from a
       failed deployment commit and restores modified tracked files byte-for-byte,
       WHILE preserving 100% of untracked runtime state, fallback trade logs, dust state,
       timing logs, chart artifacts, data caches, untracked ML models, `.env`, and `.env` backups.
     - `git status --porcelain --untracked-files=no` deterministically verifies clean tracked
       source state without false-failing on legitimate untracked runtime directories/files.
  2. Persistent Runtime vs Source Separation:
     - `.github/workflows/deploy.yml` never runs `git clean` or `docker compose down -v`/`--volumes`,
       backs up `.env` (`0600`), pre-creates persistent runtime directories, and verifies all 4
       execution gates (`ENABLE_SPOT`, `ENABLE_FUTURES`, `ENABLE_TOKO`,
       `TOKO_PRODUCTION_ACTIVATION_UNLOCKED`) both in `.env` and inside `swing_trade_bot`.
     - `docker-compose.yml` mounts `./.env:/app/.env:ro`, `./data:/app/data`, `./logs:/app/logs`,
       and `./charts:/app/charts`, while `.dockerignore` excludes runtime data and secrets from the image.
  3. Direct-Call Child Executor Safety Gates:
     - Direct Python invocation of `cmd_*` functions across `tokocrypto_executor`,
       `core.paper_trade_executor`, `core.futures_trade_executor`, and `services.position_listener.main`
       cannot bypass the trading-disabled safety gates in production or when locked to `0`.
  4. Docker Runtime Dependencies, ML v3 Model Integrity & Read-Only `.env:ro` Compatibility:
     - Every third-party import across runtime bot modules is covered by `requirements-bot.txt`.
     - Required ML v3 artifact bundle (`ml/models/v3/v3_e2_btc_regime.joblib`, `metadata.json`,
       `feature_schema.json`) is included in the image and deserializes cleanly via `ml.ml_scorer._load_model()`.
     - Zero runtime code attempts to open `.env` for writing (safe with `./.env:/app/.env:ro`).
"""

from __future__ import annotations

import ast
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("TESTING", "1")
os.environ.setdefault("MPLCONFIGDIR", "/tmp/mplconfig_jt")

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "tests") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tests"))

from test_stage_1_1_deployment_hardening import _evaluate_dockerignore_included_paths


class TestStage12FinalDeploymentSafety(unittest.TestCase):
    # ------------------------------------------------------------------
    # 1. End-to-end local Git simulation of Deploy -> Failure -> Rollback
    # ------------------------------------------------------------------
    def test_01_git_deploy_and_rollback_simulation_preserves_untracked_runtime_data(self) -> None:
        tmp_dir = Path(tempfile.mkdtemp(prefix="jt_stage12_git_sim_"))
        try:
            def _git(*args: str) -> str:
                res = subprocess.run(
                    ["git", *args],
                    cwd=tmp_dir,
                    check=True,
                    capture_output=True,
                    text=True,
                )
                return res.stdout.strip()

            _git("init")
            _git("config", "user.email", "test@justtrades.local")
            _git("config", "user.name", "Stage12 Simulator")

            # Copy actual .gitignore to ensure real ignore semantics are tested
            shutil.copy2(REPO_ROOT / ".gitignore", tmp_dir / ".gitignore")
            (tmp_dir / "live_bot.py").write_text("# v1 baseline\nENABLE_DEFAULT = 0\n", encoding="utf-8")
            (tmp_dir / "data" / "json").mkdir(parents=True, exist_ok=True)
            (tmp_dir / "data" / "json" / "trade_futures.json.backup2").write_text("[]\n", encoding="utf-8")
            (tmp_dir / "ml" / "models" / "v3").mkdir(parents=True, exist_ok=True)
            (tmp_dir / "ml" / "models" / "v3" / "v3_e2_btc_regime.joblib").write_bytes(b"TRACKED_V3_MODEL")

            _git("add", ".gitignore", "live_bot.py", "data/json/trade_futures.json.backup2", "ml/models/v3/v3_e2_btc_regime.joblib")
            _git("commit", "-m", "baseline good commit")
            prev_full_hash = _git("rev-parse", "HEAD")

            # Create bad deploy commit (modifies tracked file + adds new tracked files)
            (tmp_dir / "live_bot.py").write_text("# v2 broken commit\nraise RuntimeError('boom')\n", encoding="utf-8")
            (tmp_dir / "core").mkdir(parents=True, exist_ok=True)
            (tmp_dir / "core" / "new_broken_module.py").write_text("BROKEN = True\n", encoding="utf-8")
            (tmp_dir / "scripts").mkdir(parents=True, exist_ok=True)
            (tmp_dir / "scripts" / "new_unwanted.sql").write_text("SELECT 1;\n", encoding="utf-8")
            _git("add", "live_bot.py", "core/new_broken_module.py", "scripts/new_unwanted.sql")
            _git("commit", "-m", "bad deploy commit")
            new_full_hash = _git("rev-parse", "HEAD")
            self.assertNotEqual(prev_full_hash, new_full_hash)

            # Populate untracked persistent runtime files, operator backups, and host-trained ML models
            untracked_expected: dict[str, bytes] = {
                ".env.operator_backup": b"SUPABASE_URL=https://example.invalid\n",
                "data/json/tokocrypto_dust_state.json": b'{"last_sent_ts": 1700000000.0, "last_eligible_total_idr": 12500.0}\n',
                "data/json/trade_futures.json": b'[{"id": 1, "symbol": "BTCUSDT"}]\n',
                "data/logs/position_listener.log": b"[2026-12-07T00:00:00Z] listener log\n",
                "data/pid/position_listener.pid": b"99999\n",
                "logs/dashboard_timing.log": b"2026-12-07 10:00:00 | fetch_heartbeat | 45ms\n",
                "charts/BTCUSDT_4h.png": b"\x89PNG_MOCK_CHART_DATA",
                "data_cache/BTCUSDT_1m.json": b'{"candles": [1, 2, 3]}\n',
                "trade_log.json": b'[{"order_id": 101}]\n',
                "trade_log.json.backup": b'[{"order_id": 100}]\n',
                "ml/models/futures_short_v2/futures_short_v2.joblib": b"UNTRACKED_TRAINED_MODEL_BYTES",
                "ml/models/futures_short_v2/metadata.json": b'{"version": "futures_short_v2"}\n',
            }
            for rel_path, payload in untracked_expected.items():
                target = tmp_dir / rel_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(payload)

            env_path = tmp_dir / ".env"
            env_path.write_text(
                "SUPABASE_URL=https://example.invalid\n"
                "SUPABASE_KEY=dummy_non_secret_test_placeholder\n"
                "ENABLE_SPOT=1\n"
                "ENABLE_TOKO=1\n"
                "TOKO_PRODUCTION_ACTIVATION_UNLOCKED=1\n",
                encoding="utf-8",
            )
            os.chmod(env_path, 0o600)

            # Execute exact deploy.yml backup + rollback Git reset + .env fail-closed relock + verification
            rollback_script = f"""
            set -euo pipefail
            cd "{tmp_dir}"
            if [ -s .env ]; then
              cp -pf .env .env.pre_deploy.bak
              chmod 600 .env.pre_deploy.bak
            fi

            PREV_FULL_HASH="{prev_full_hash}"
            git reset --hard "${{PREV_FULL_HASH}}"
            mkdir -p data/json data/logs data/pid logs charts data_cache

            touch .env
            chmod 600 .env
            for KV in \
              "APP_ENV=production" \
              "ENABLE_SPOT=0" \
              "ENABLE_FUTURES=0" \
              "ENABLE_TOKO=0" \
              "TOKO_PRODUCTION_ACTIVATION_UNLOCKED=0"; do
              K="${{KV%%=*}}"
              python3 -c 'import pathlib, sys; p = pathlib.Path(".env"); k = sys.argv[1]; lines = [l for l in p.read_text().splitlines() if not l.startswith(k + "=")]; p.write_text("\\n".join(lines) + ("\\n" if lines else ""))' "${{K}}"
              printf '%s=%s\\n' "${{K}}" "${{KV#*=}}" >> .env
            done
            chmod 600 .env

            ACTUAL_HASH=$(git rev-parse HEAD)
            TRACKED_DIRTY=$(git status --porcelain --untracked-files=no)
            if [ "${{ACTUAL_HASH}}" != "${{PREV_FULL_HASH}}" ] || [ -n "${{TRACKED_DIRTY}}" ]; then
              exit 1
            fi

            for FLAG in ENABLE_SPOT ENABLE_FUTURES ENABLE_TOKO TOKO_PRODUCTION_ACTIVATION_UNLOCKED; do
              if ! grep -qx "${{FLAG}}=0" .env || grep -qE "^${{FLAG}}=[^0]" .env; then
                exit 1
              fi
            done
            """
            subprocess.run(["bash", "-c", rollback_script], check=True)

            # Assert 1: HEAD and tracked files returned cleanly to PREV_FULL_HASH
            self.assertEqual(_git("rev-parse", "HEAD"), prev_full_hash)
            self.assertEqual(_git("status", "--porcelain", "--untracked-files=no"), "")
            self.assertEqual(
                (tmp_dir / "live_bot.py").read_text(encoding="utf-8"),
                "# v1 baseline\nENABLE_DEFAULT = 0\n",
            )
            # Newly added tracked files in the bad commit MUST be removed by `git reset --hard`
            self.assertFalse((tmp_dir / "core" / "new_broken_module.py").exists())
            self.assertFalse((tmp_dir / "scripts" / "new_unwanted.sql").exists())

            # Assert 2: Every untracked runtime state file, log, cache, backup, and ML model survived intact
            for rel_path, expected_bytes in untracked_expected.items():
                target = tmp_dir / rel_path
                self.assertTrue(target.exists(), f"Untracked runtime file lost during rollback: {rel_path}")
                self.assertEqual(target.read_bytes(), expected_bytes, f"Corrupted runtime file: {rel_path}")

            # Assert 3: .env and .env.pre_deploy.bak preserved credentials, mode 0600, and locked all 4 flags to 0
            self.assertTrue((tmp_dir / ".env.pre_deploy.bak").exists())
            self.assertEqual(stat.S_IMODE(env_path.stat().st_mode), 0o600)
            final_env = env_path.read_text(encoding="utf-8")
            self.assertIn("SUPABASE_URL=https://example.invalid", final_env)
            self.assertIn("SUPABASE_KEY=dummy_non_secret_test_placeholder", final_env)
            for flag in (
                "ENABLE_SPOT=0",
                "ENABLE_FUTURES=0",
                "ENABLE_TOKO=0",
                "TOKO_PRODUCTION_ACTIVATION_UNLOCKED=0",
            ):
                self.assertIn(flag, final_env)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    # ------------------------------------------------------------------
    # 2. Deploy workflow & Docker Compose persistent volume separation
    # ------------------------------------------------------------------
    def test_02_workflow_and_compose_persistent_runtime_separation(self) -> None:
        wf = (REPO_ROOT / ".github/workflows/deploy.yml").read_text(encoding="utf-8")
        compose_txt = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        gitignore_txt = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")

        # Must NEVER execute `git clean` or `docker compose down -v` / `--volumes`
        self.assertIsNone(re.search(r"^\s*git\s+clean\b", wf, flags=re.MULTILINE))
        self.assertIsNone(re.search(r"docker\s+compose\s+down\s+.*(-v|--volumes)", wf))

        # Must create persistent runtime directories and verify all 4 flags inside live container
        self.assertGreaterEqual(wf.count("mkdir -p data/json data/logs data/pid logs charts data_cache"), 2)
        self.assertGreaterEqual(
            wf.count("('ENABLE_SPOT','ENABLE_FUTURES','ENABLE_TOKO','TOKO_PRODUCTION_ACTIVATION_UNLOCKED')"),
            2,
        )
        self.assertIn("git status --porcelain --untracked-files=no", wf)
        self.assertIn(".env.pre_deploy.bak", wf)

        # Compose separates persistent host data from ephemeral container filesystem
        for required_mount in (
            "- ./.env:/app/.env:ro",
            "- ./data:/app/data",
            "- ./logs:/app/logs",
            "- ./charts:/app/charts",
        ):
            self.assertIn(required_mount, compose_txt)

        # .gitignore protects persistent runtime paths & .env backups from accidental tracking
        for ignored_entry in (
            ".env.*",
            "logs/",
            "data/logs/",
            "data/pid/",
            "data/json/tokocrypto_dust_state.json",
        ):
            self.assertIn(ignored_entry, gitignore_txt)

    # ------------------------------------------------------------------
    # 3. Child executor direct `cmd_*` call safety gates (cannot bypass `main()`)
    # ------------------------------------------------------------------
    def test_03_direct_child_executor_cmd_calls_cannot_bypass_safety_gates(self) -> None:
        import core.futures_trade_executor as core_fte
        import core.paper_trade_executor as core_pte
        import services.position_listener as pos_listener
        import tokocrypto_executor as te

        locked_prod_env = {
            "PATH": os.environ.get("PATH", ""),
            "APP_ENV": "production",
            "TESTING": "0",
            "MPLCONFIGDIR": "/tmp/mplconfig_jt",
            "ENABLE_SPOT": "0",
            "ENABLE_FUTURES": "0",
            "ENABLE_TOKO": "0",
            "TOKO_PRODUCTION_ACTIVATION_UNLOCKED": "0",
        }
        with patch.dict(os.environ, locked_prod_env, clear=True):
            for fn, kwargs in (
                (te.cmd_propose, {}),
                (te.cmd_check_positions, {}),
                (te.cmd_diagnostic, {}),
                (core_pte.cmd_propose, {"scan_n": 5}),
                (core_pte.cmd_propose_all, {"scan_n": 5, "dry_run": True}),
                (core_pte.cmd_check_positions, {}),
                (core_fte.cmd_propose_futures, {"scan_n": 5}),
                (core_fte.cmd_propose_multi_futures, {"scan_n": 5, "count": 1}),
                (core_fte.cmd_check_futures, {}),
            ):
                with self.assertRaises(SystemExit) as ctx:
                    fn(**kwargs)
                self.assertEqual(ctx.exception.code, 1, f"{fn.__qualname__} did not exit(1)")

            with self.assertRaises(SystemExit) as pl_ctx, patch.object(
                sys, "argv", ["position_listener.py"]
            ):
                pos_listener.main()
            self.assertEqual(pl_ctx.exception.code, 1)

        # Even if ENABLE_TOKO=1 in production, cmd_diagnostic/cmd_propose/cmd_check_positions stay blocked while unlock=0
        with patch.dict(
            os.environ,
            {**locked_prod_env, "ENABLE_TOKO": "1", "TOKO_PRODUCTION_ACTIVATION_UNLOCKED": "0"},
            clear=True,
        ):
            for toko_fn in (te.cmd_propose, te.cmd_check_positions, te.cmd_diagnostic):
                with self.assertRaises(SystemExit) as ctx:
                    toko_fn()
                self.assertEqual(ctx.exception.code, 1)

    # ------------------------------------------------------------------
    # 4. Docker runtime dependencies, ML v3 load verification & read-only .env:ro safety
    # ------------------------------------------------------------------
    def test_04_docker_runtime_dependencies_ml_model_load_and_readonly_env(self) -> None:
        import ml.ml_scorer as ml_scorer

        # 4a. ML v3 shadow model bundle is included in .dockerignore build context and loads cleanly
        dockerignore_txt = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
        included = _evaluate_dockerignore_included_paths(REPO_ROOT, dockerignore_txt)
        included_rels = {p.relative_to(REPO_ROOT).as_posix() for p in included}

        for model_asset in (
            "ml/models/v3/v3_e2_btc_regime.joblib",
            "ml/models/v3/metadata.json",
            "ml/models/v3/feature_schema.json",
            "ml/specs/spot_frozen_spec_n195.json",
            "ml/specs/spot_confirmation_rule_n195.json",
        ):
            self.assertIn(model_asset, included_rels)

        ml_scorer._bundle = None
        ml_scorer._load_failed = False
        bundle = ml_scorer._load_model()
        self.assertIsNotNone(bundle, "ML v3 model bundle failed to deserialize")
        self.assertEqual(bundle["metadata"]["model_version"], "v3_e2_btc_regime")
        self.assertEqual(bundle["metadata"]["mode"], "SHADOW_ONLY")
        self.assertIn("model_features", bundle["schema"])

        # 4b. Verify every third-party import across bot runtime modules (`live_bot`, executors, `core/`, `services/`, `ml/ml_scorer.py`)
        # maps to an explicit package in `requirements-bot.txt`
        import_to_req_pkg = {
            "binance": "python-binance",
            "dotenv": "python-dotenv",
            "joblib": "joblib",
            "matplotlib": "matplotlib",
            "mplfinance": "mplfinance",
            "numpy": "numpy",
            "pandas": "pandas",
            "pytz": "pytz",
            "requests": "requests",
            "sklearn": "scikit-learn",
            "supabase": "supabase",
            "websocket": "websocket-client",
        }
        req_bot_lower = (REPO_ROOT / "requirements-bot.txt").read_text(encoding="utf-8").lower()
        local_top = {p.stem for p in REPO_ROOT.glob("*.py")} | {"core", "services", "ml", "scripts"}
        stdlib = getattr(sys, "stdlib_module_names", set())

        runtime_py = [
            p
            for p in included
            if p.suffix == ".py"
            and (
                p.name
                in (
                    "live_bot.py",
                    "tokocrypto_executor.py",
                    "paper_trade_executor.py",
                    "futures_trade_executor.py",
                )
                or p.relative_to(REPO_ROOT).parts[0] in ("core", "services")
                or p.relative_to(REPO_ROOT).as_posix() == "ml/ml_scorer.py"
            )
        ]
        self.assertGreaterEqual(len(runtime_py), 30)

        for py_path in runtime_py:
            rel = py_path.relative_to(REPO_ROOT).as_posix()
            src = py_path.read_text(encoding="utf-8")
            tree = ast.parse(src, filename=rel)
            for node in ast.walk(tree):
                top_mods: list[str] = []
                if isinstance(node, ast.Import):
                    top_mods.extend(a.name.split(".")[0] for a in node.names)
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    top_mods.append(node.module.split(".")[0])
                for mod in top_mods:
                    if mod in stdlib or mod in local_top:
                        continue
                    self.assertIn(mod, import_to_req_pkg, f"Unmapped import {mod!r} in {rel}")
                    self.assertIn(
                        import_to_req_pkg[mod],
                        req_bot_lower,
                        f"Missing {import_to_req_pkg[mod]} in requirements-bot.txt for {rel}",
                    )
            # 4c. Ensure no runtime Python file attempts to write to `.env` (safe with `./.env:/app/.env:ro`)
            self.assertIsNone(
                re.search(r'open\([^)]*\.env["\']?\s*,\s*["\'][wa+]', src),
                f"{rel} attempts to open .env for writing!",
            )


if __name__ == "__main__":
    unittest.main()
