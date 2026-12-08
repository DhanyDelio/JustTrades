#!/usr/bin/env python3
"""
Thin wrapper for backwards-compatible CLI access.
Routes to core.paper_trade_executor.
"""

import os
import sys
from pathlib import Path

# Ensure the root directory is in sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent))


def is_spot_executor_enabled() -> bool:
    raw = os.environ.get("ENABLE_SPOT")
    return raw is not None and raw.strip() == "1"


def require_spot_executor_enabled(caller: str = "paper_trade_executor") -> None:
    if not is_spot_executor_enabled():
        print(
            f"  [GUARD] Spot executor refused ({caller}): ENABLE_SPOT != '1' (fail-closed default '0').",
            flush=True,
        )
        raise SystemExit(1)


def main() -> None:
    require_spot_executor_enabled("paper_trade_executor.main")
    from core.paper_trade_executor import main as _core_main

    _core_main()


if __name__ == "__main__":
    main()
