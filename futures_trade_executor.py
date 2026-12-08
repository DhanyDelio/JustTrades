#!/usr/bin/env python3
"""
Thin wrapper for backwards-compatible CLI access.
Routes to core.futures_trade_executor.
"""

import os
import sys
from pathlib import Path

# Ensure the root directory is in sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent))


def is_futures_executor_enabled() -> bool:
    raw = os.environ.get("ENABLE_FUTURES")
    return raw is not None and raw.strip() == "1"


def require_futures_executor_enabled(caller: str = "futures_trade_executor") -> None:
    if not is_futures_executor_enabled():
        print(
            f"  [GUARD] Futures executor refused ({caller}): ENABLE_FUTURES != '1' (fail-closed default '0').",
            flush=True,
        )
        raise SystemExit(1)


def main() -> None:
    require_futures_executor_enabled("futures_trade_executor.main")
    from core.futures_trade_executor import main as _core_main

    _core_main()


if __name__ == "__main__":
    main()
