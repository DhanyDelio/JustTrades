#!/usr/bin/env python3
"""
tests/test_supabase_resilience.py
=================================
Unit tests for transient DNS/network retry in services/supabase_client.py
and graceful cache fallback in dashboard.py.
"""
import os
import socket
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

with patch.dict(os.environ, {"SUPABASE_URL": "", "SUPABASE_SERVICE_KEY": ""}):
    import dashboard

from services import supabase_client


class TestSupabaseTransientRetry(unittest.TestCase):
    def test_fetch_all_spot_retries_on_dns_gaierror_and_succeeds(self):
        dns_err = socket.gaierror(8, "nodename nor servname provided, or not known")
        mock_client = MagicMock()
        mock_client.table.return_value.select.return_value.order.return_value.execute.side_effect = [
            dns_err,
            SimpleNamespace(data=[{"id": 1, "symbol": "BTCUSDT"}]),
        ]

        with patch.object(supabase_client, "get_client", return_value=mock_client) as mock_get, \
             patch.object(supabase_client.time, "sleep") as mock_sleep:
            rows = supabase_client.fetch_all_spot()

        self.assertEqual(rows, [{"id": 1, "symbol": "BTCUSDT"}])
        self.assertEqual(mock_get.call_count, 2)
        mock_sleep.assert_called_once()

    def test_fetch_all_futures_raises_after_exhausting_retries(self):
        dns_err = OSError(8, "nodename nor servname provided, or not known")
        mock_client = MagicMock()
        mock_client.table.return_value.select.return_value.order.return_value.execute.side_effect = dns_err

        with patch.object(supabase_client, "get_client", return_value=mock_client) as mock_get, \
             patch.object(supabase_client.time, "sleep"):
            with self.assertRaises(OSError):
                supabase_client.fetch_all_futures()

        self.assertEqual(mock_get.call_count, 3)

    def test_non_transient_error_is_not_retried(self):
        mock_client = MagicMock()
        mock_client.table.return_value.select.return_value.order.return_value.execute.side_effect = ValueError(
            "bad query"
        )

        with patch.object(supabase_client, "get_client", return_value=mock_client) as mock_get, \
             patch.object(supabase_client.time, "sleep") as mock_sleep:
            with self.assertRaises(ValueError):
                supabase_client.fetch_all_spot()

        self.assertEqual(mock_get.call_count, 1)
        mock_sleep.assert_not_called()


class TestDashboardSnapshotFallback(unittest.TestCase):
    def setUp(self):
        with dashboard.global_state.lock:
            self._orig_spot = dashboard.global_state.spot_rows
            self._orig_fut = dashboard.global_state.futures_rows

    def tearDown(self):
        with dashboard.global_state.lock:
            dashboard.global_state.spot_rows = self._orig_spot
            dashboard.global_state.futures_rows = self._orig_fut

    def test_falls_back_to_cached_rows_on_connect_error(self):
        with dashboard.global_state.lock:
            dashboard.global_state.spot_rows = [{"id": 42, "symbol": "ETHUSDT"}]

        err = OSError(8, "nodename nor servname provided, or not known")
        with patch.object(dashboard, "get_fresh_snapshot", side_effect=err), \
             patch.object(dashboard.st, "warning") as mock_warn, \
             patch.object(dashboard.st, "error") as mock_err:
            rows = dashboard._fetch_snapshot_rows(
                key="spot_rows",
                state_attr="spot_rows",
                timing_label="test",
                error_title="Failed to load spot trades from Supabase.",
            )

        self.assertEqual(rows, [{"id": 42, "symbol": "ETHUSDT"}])
        mock_warn.assert_called_once()
        mock_err.assert_not_called()

    def test_shows_error_and_dns_tip_when_no_cache_available(self):
        with dashboard.global_state.lock:
            dashboard.global_state.spot_rows = None

        err = OSError(8, "nodename nor servname provided, or not known")
        with patch.object(dashboard, "get_fresh_snapshot", side_effect=err), \
             patch.object(dashboard.st, "error") as mock_err, \
             patch.object(dashboard.st, "info") as mock_info, \
             patch.object(dashboard.st, "exception") as mock_exc:
            rows = dashboard._fetch_snapshot_rows(
                key="spot_rows",
                state_attr="spot_rows",
                timing_label="test",
                error_title="Failed to load spot trades from Supabase.",
            )

        self.assertIsNone(rows)
        mock_err.assert_called_once()
        mock_info.assert_called_once()
        mock_exc.assert_called_once_with(err)


if __name__ == "__main__":
    unittest.main()

