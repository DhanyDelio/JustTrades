"""Safe read-only diagnostics for the Tokocrypto connector foundation."""

from __future__ import annotations

import argparse
from dataclasses import dataclass

from core.clients.tokocrypto_client import TokocryptoClient


@dataclass(frozen=True)
class DiagnosticResult:
    name: str
    status: str
    detail: str = ""

    def format(self) -> str:
        suffix = f" ({self.detail})" if self.detail else ""
        return f"{self.name}={self.status}{suffix}"


class TokocryptoDiagnostics:
    """Run public and authenticated read-only checks through TokocryptoClient."""

    def __init__(self, client: TokocryptoClient):
        self.client = client

    @staticmethod
    def _failure(name: str, exc: Exception) -> DiagnosticResult:
        # Never echo exception messages: signed request failures may contain URLs.
        return DiagnosticResult(name, "FAIL", type(exc).__name__)

    def run(self, symbol: str = "BTC_USDT", asset: str = "USDT") -> list[DiagnosticResult]:
        results: list[DiagnosticResult] = []

        try:
            connected = self.client.ping()
            results.append(DiagnosticResult(
                "TOKOCRYPTO_CONNECTION", "PASS" if connected else "FAIL"
            ))
        except Exception as exc:
            results.append(self._failure("TOKOCRYPTO_CONNECTION", exc))

        try:
            self.client.get_server_time()
            metadata = self.client.get_symbol(symbol)
            self.client.get_ticker(metadata.symbol)
            self.client.get_depth(metadata.symbol, limit=5)
            results.append(DiagnosticResult("PUBLIC_MARKET_DATA", "PASS"))
        except Exception as exc:
            results.append(self._failure("PUBLIC_MARKET_DATA", exc))

        if not self.client.authenticated:
            results.append(DiagnosticResult("AUTH_READ", "SKIPPED", "credentials missing"))
        else:
            try:
                self.client.get_account()
                self.client.get_balance(asset)
                results.append(DiagnosticResult("AUTH_READ", "PASS"))
            except Exception as exc:
                results.append(self._failure("AUTH_READ", exc))

        return results


def main() -> int:
    from services.supabase_client import is_test_environment

    if not is_test_environment():
        try:
            from dotenv import load_dotenv
            load_dotenv()
        except ImportError:
            pass

    parser = argparse.ArgumentParser(description="Read-only Tokocrypto diagnostics")
    parser.add_argument("--symbol", default="BTC_USDT")
    parser.add_argument("--asset", default="USDT")
    args = parser.parse_args()

    results = TokocryptoDiagnostics(TokocryptoClient.build()).run(
        symbol=args.symbol,
        asset=args.asset,
    )
    for result in results:
        print(result.format())
    return 1 if any(result.status == "FAIL" for result in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
