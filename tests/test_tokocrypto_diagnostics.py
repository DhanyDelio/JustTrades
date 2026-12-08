"""Unit tests for the safe Tokocrypto read-only diagnostic interface."""

from __future__ import annotations

import unittest
from unittest.mock import MagicMock

from core.clients.tokocrypto_client import ExchangeSymbol, TokocryptoClient
from scripts.tokocrypto_diagnostics import TokocryptoDiagnostics


def _symbol() -> ExchangeSymbol:
    return ExchangeSymbol(
        symbol="BTC_USDT",
        base_asset="BTC",
        quote_asset="USDT",
        status="TRADING",
        tick_size=0.01,
        step_size=0.00001,
        min_qty=0.00001,
        min_notional=10.0,
        spot_enabled=True,
        oco_enabled=True,
    )


class TestTokocryptoDiagnostics(unittest.TestCase):
    def _public_client(self, authenticated: bool) -> MagicMock:
        client = MagicMock(spec=TokocryptoClient)
        client.authenticated = authenticated
        client.ping.return_value = True
        client.get_server_time.return_value = 1700000000000
        client.get_symbol.return_value = _symbol()
        client.get_ticker.return_value = 60000.0
        client.get_depth.return_value = {"bids": [], "asks": []}
        return client

    def test_missing_credentials_skips_auth_reads(self):
        client = self._public_client(authenticated=False)

        results = TokocryptoDiagnostics(client).run()
        statuses = {result.name: result.status for result in results}

        self.assertEqual(statuses["TOKOCRYPTO_CONNECTION"], "PASS")
        self.assertEqual(statuses["PUBLIC_MARKET_DATA"], "PASS")
        self.assertEqual(statuses["AUTH_READ"], "SKIPPED")
        client.get_account.assert_not_called()
        client.get_balance.assert_not_called()

    def test_authenticated_checks_use_client_read_methods(self):
        client = self._public_client(authenticated=True)

        results = TokocryptoDiagnostics(client).run(asset="USDT")
        statuses = {result.name: result.status for result in results}

        self.assertEqual(statuses["AUTH_READ"], "PASS")
        client.get_account.assert_called_once_with()
        client.get_balance.assert_called_once_with("USDT")

    def test_failure_output_does_not_include_exception_message(self):
        client = self._public_client(authenticated=False)
        client.ping.side_effect = RuntimeError("secret=do-not-print")

        result = TokocryptoDiagnostics(client).run()[0]

        self.assertEqual(result.status, "FAIL")
        self.assertNotIn("do-not-print", result.format())


if __name__ == "__main__":
    unittest.main()
