"""
supabase_client.py — Shared Supabase client for all modules.
=============================================================
Used by paper_trade_executor.py, futures_trade_executor.py, and dashboard.py.

Required .env keys:
    SUPABASE_URL         = https://<project-id>.supabase.co
    SUPABASE_SERVICE_KEY = <service_role_key>   # NOT anon key

The client is initialised once at import time and cached in _CLIENT.
Call get_client() everywhere — it returns the cached instance.
"""

from __future__ import annotations

import math
import os
import re
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from typing import Any

from services.timing_logger import log_timing

def is_test_environment() -> bool:
    """
    Check if the current process is running in a test or evaluation environment.
    Uses defense-in-depth:
    1. APP_ENV == 'test'
    2. TESTING env var set to 'true' or '1'
    3. pytest in sys.modules
    4. sys.argv contains test runner names or test file patterns.
    """
    app_env = os.getenv("APP_ENV", "").strip().lower()
    if app_env == "test":
        return True
    if os.getenv("TESTING", "").strip().lower() in ("true", "1"):
        return True
    if os.getenv("PYTEST_CURRENT_TEST"):
        return True
    if "pytest" in sys.modules:
        return True
    for arg in sys.argv:
        base = os.path.basename(arg).lower()
        if "unittest" in arg or "pytest" in arg or "test" in base:
            return True
    return False


if not is_test_environment():
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass


def is_production_environment() -> bool:
    """
    Check if the current process is explicitly configured for production.
    Fail-closed:
    - If in test environment: NEVER production (returns False).
    - If APP_ENV is anything other than 'production': returns False.
    """
    if is_test_environment():
        return False
    app_env = os.getenv("APP_ENV", "").strip().lower()
    return app_env == "production"


def _assert_safe_write_environment(caller_name: str) -> None:
    """
    Enforce strict fail-closed database mutation safety.
    Rejects:
    1. Any test environment (unittest, pytest, custom runner, test subprocess).
       ALLOW_PRODUCTION_DB_WRITE is strictly ignored and cannot override this.
    2. Any non-production environment (unset APP_ENV, development, test).
       Production writes are only permitted when APP_ENV == 'production'.
    """
    if is_test_environment():
        raise RuntimeError(
            f"🚨 CRITICAL PRODUCTION DATABASE WRITE BLOCKED: {caller_name}() was called "
            f"in a test environment! All database mutations in tests must be mocked. "
            f"(ALLOW_PRODUCTION_DB_WRITE cannot override test environment protection)"
        )

    if not is_production_environment():
        app_env = os.getenv("APP_ENV", "").strip() or "<unset>"
        raise RuntimeError(
            f"🚨 CRITICAL PRODUCTION DATABASE WRITE BLOCKED: {caller_name}() was called "
            f"in non-production environment (APP_ENV={app_env}). "
            f"Writes to production Supabase are strictly fail-closed unless APP_ENV=production."
        )


class _GuardedDeleteBuilder:
    """
    Wrapper around PostgREST delete query builder to prevent accidental mass deletion.
    Enforces:
    1. Unfiltered delete() is strictly blocked.
    2. Empty or None filter values are blocked.
    3. At least one filter must target an identifier column ('id', 'entry_order_id', 'order_id').
    4. Broad deletes (e.g. only on non-identifier columns like 'symbol') are blocked.
    """

    def __init__(self, builder, table_name: str = "<unknown>"):
        self._builder = builder
        self._table_name = table_name
        self._filters_applied: list[tuple[str, str, Any]] = []

    def eq(self, column: str, value: Any):
        if value is None or (isinstance(value, str) and not value.strip()):
            raise ValueError(
                f"🚨 DANGEROUS DELETE BLOCKED on table '{self._table_name}': "
                f".eq('{column}', {value!r}) has empty or null value."
            )
        self._filters_applied.append((column, "eq", value))
        self._builder = self._builder.eq(column, value)
        return self

    def in_(self, column: str, values: Any):
        if not values or not all(v is not None and (not isinstance(v, str) or v.strip()) for v in values):
            raise ValueError(
                f"🚨 DANGEROUS DELETE BLOCKED on table '{self._table_name}': "
                f".in_('{column}', ...) must contain valid, non-empty values."
            )
        self._filters_applied.append((column, "in", values))
        self._builder = self._builder.in_(column, values)
        return self

    def execute(self, *args, **kwargs):
        if not self._filters_applied:
            raise RuntimeError(
                f"🚨 MASS DELETE BLOCKED on table '{self._table_name}': "
                f"Attempted to execute delete() without any filter! "
                f"Unfiltered deletion of table data is strictly forbidden."
            )
        target_cols = {col for col, op, val in self._filters_applied}
        allowed_id_cols = {"id", "entry_order_id", "order_id"}
        if not (target_cols & allowed_id_cols):
            raise RuntimeError(
                f"🚨 BROAD/MASS DELETE BLOCKED on table '{self._table_name}': "
                f"DELETE must target specific identifier columns ({', '.join(allowed_id_cols)}). "
                f"Filters applied: {self._filters_applied}"
            )
        return self._builder.execute(*args, **kwargs)

    def __getattr__(self, name):
        attr = getattr(self._builder, name)
        if callable(attr):
            def wrapper(*args, **kwargs):
                res = attr(*args, **kwargs)
                if res is self._builder:
                    return self
                return res
            return wrapper
        return attr


class _GuardedTable:
    """Wrapper around a Supabase table/builder ensuring all write operations invoke safety guards."""

    def __init__(self, table, table_name: str = "<unknown>"):
        self._table = table
        self._table_name = table_name

    def insert(self, *args, **kwargs):
        _assert_safe_write_environment(f"client.table('{self._table_name}').insert")
        return self._table.insert(*args, **kwargs)

    def upsert(self, *args, **kwargs):
        _assert_safe_write_environment(f"client.table('{self._table_name}').upsert")
        return self._table.upsert(*args, **kwargs)

    def update(self, *args, **kwargs):
        _assert_safe_write_environment(f"client.table('{self._table_name}').update")
        return self._table.update(*args, **kwargs)

    def delete(self, *args, **kwargs):
        _assert_safe_write_environment(f"client.table('{self._table_name}').delete")
        raw_delete = self._table.delete(*args, **kwargs)
        return _GuardedDeleteBuilder(raw_delete, self._table_name)

    def __getattr__(self, name):
        return getattr(self._table, name)


class _GuardedClient:
    """Wrapper around a Supabase Client ensuring table and RPC operations are safely proxied."""

    def __init__(self, client):
        self.__raw_client = client

    def table(self, table_name: str):
        raw_table = self.__raw_client.table(table_name)
        return _GuardedTable(raw_table, table_name)

    def from_(self, table_name: str):
        raw_table = getattr(self.__raw_client, "from_")(table_name)
        return _GuardedTable(raw_table, table_name)

    def schema(self, schema_name: str):
        raw_schema = self.__raw_client.schema(schema_name)
        return _GuardedClient(raw_schema)

    def rpc(self, fn: str, params: dict | None = None):
        """
        Remote procedure calls may execute mutating SQL functions.
        Fail-closed policy: require safe write environment before invoking RPC,
        and forbid role-impersonation or GUC-spoofing RPC names.
        """
        _assert_safe_write_environment(f"client.rpc({fn})")
        fn_norm = str(fn or "").strip().lower()
        if fn_norm in ("set_config", "pg_catalog.set_config", "set_role") or (
            "tokocrypto_phase_a_writer" in fn_norm
        ):
            raise RuntimeError(
                f"🚨 OWNERSHIP_PROTOCOL_VIOLATION: Forbidden role/GUC impersonation RPC '{fn}'."
            )
        return self.__raw_client.rpc(fn, params or {})

    def __getattr__(self, name):
        if name in ("_client", "raw_client", "_raw_client"):
            raise AttributeError(f"Direct access to internal raw client '{name}' is restricted for safety.")
        return getattr(self.__raw_client, name)


DEFAULT_POSTGREST_TIMEOUT_SEC: float = 15.0


def _get_postgrest_timeout_sec() -> float:
    """
    Return the configured PostgREST HTTP timeout in seconds.
    Reads SUPABASE_POSTGREST_TIMEOUT_SEC (defaults to DEFAULT_POSTGREST_TIMEOUT_SEC = 15.0).
    Fails closed on non-numeric, NaN, infinite, or non-positive values.
    """
    raw = os.getenv("SUPABASE_POSTGREST_TIMEOUT_SEC", "").strip()
    if not raw:
        return DEFAULT_POSTGREST_TIMEOUT_SEC
    try:
        val = float(raw)
    except ValueError as exc:
        raise ValueError(
            "SUPABASE_POSTGREST_TIMEOUT_SEC must be a positive finite number."
        ) from exc
    if not math.isfinite(val) or val <= 0:
        raise ValueError(
            "SUPABASE_POSTGREST_TIMEOUT_SEC must be a positive finite number."
        )
    return val


_TEST_CREDENTIAL_ENV_VARS: tuple[str, ...] = (
    "TEST_SUPABASE_URL",
    "TEST_SUPABASE_KEY",
    "TEST_SUPABASE_SERVICE_KEY",
)


def _find_present_test_env_vars() -> list[str]:
    """Return sorted names of any non-empty TEST_SUPABASE_* environment variables (never values)."""
    names = {
        k
        for k in (*_TEST_CREDENTIAL_ENV_VARS, *os.environ.keys())
        if k.startswith("TEST_SUPABASE_") and os.getenv(k, "").strip()
    }
    return sorted(names)


def _resolve_supabase_credentials() -> tuple[str, str, str]:
    """
    Resolve Supabase (url, key, mode) with strict environment-to-credential binding.

    Rules (fail-closed, zero split-brain, never logs credential values):
      1. Test environment (`is_test_environment()` is True):
         - MUST use `TEST_SUPABASE_URL` + `TEST_SUPABASE_KEY` as a complete pair.
         - Any extra/conflicting `TEST_SUPABASE_*` var (e.g. `TEST_SUPABASE_SERVICE_KEY`)
           fails closed.
         - Missing or incomplete TEST credentials fail closed; NEVER falls back
           to production credentials.
      2. Production environment (`is_production_environment()` is True, i.e. `APP_ENV=production`):
         - MUST use `SUPABASE_URL` + `SUPABASE_SERVICE_KEY`.
         - MUST NOT have any `TEST_SUPABASE_*` variable set (`TEST_SUPABASE_URL`,
           `TEST_SUPABASE_KEY`, `TEST_SUPABASE_SERVICE_KEY`, etc.) — fails closed
           even if unused, preventing production/test split-brain.
         - Missing or placeholder production credentials fail closed.
      3. Unspecified / unknown environment:
         - Any non-empty `APP_ENV` other than `production` / `test` fails closed.
         - Unset `APP_ENV` with any `TEST_SUPABASE_*` variable present fails closed.
         - Unset `APP_ENV` with no `TEST_SUPABASE_*` variables preserves read-only
           `dashboard.py` access via `SUPABASE_URL` + `SUPABASE_SERVICE_KEY` (all writes
           and RPCs remain strictly blocked by `_assert_safe_write_environment()`).
    """
    test_url = os.getenv("TEST_SUPABASE_URL", "").strip()
    test_key = os.getenv("TEST_SUPABASE_KEY", "").strip()
    present_test = _find_present_test_env_vars()
    prod_url = os.getenv("SUPABASE_URL", "").strip()
    prod_key = os.getenv("SUPABASE_SERVICE_KEY", "").strip()

    if is_test_environment():
        extra_test = [
            k for k in present_test if k not in ("TEST_SUPABASE_URL", "TEST_SUPABASE_KEY")
        ]
        if extra_test:
            raise RuntimeError(
                f"🚨 INVALID TEST SUPABASE CONFIGURATION: unsupported/conflicting "
                f"{', '.join(extra_test)} set in test environment. Configure only "
                "TEST_SUPABASE_URL and TEST_SUPABASE_KEY as a complete pair."
            )
        if not test_url and not test_key:
            raise RuntimeError(
                "🚨 CRITICAL: Cannot instantiate production Supabase client during test execution "
                "without mocking. Mock get_client() or configure both TEST_SUPABASE_URL and TEST_SUPABASE_KEY."
            )
        if not test_url or not test_key:
            present = "TEST_SUPABASE_URL" if test_url else "TEST_SUPABASE_KEY"
            missing = "TEST_SUPABASE_KEY" if test_url else "TEST_SUPABASE_URL"
            raise RuntimeError(
                f"🚨 INVALID TEST SUPABASE CONFIGURATION: {present} is set without {missing}. "
                "Configure both TEST_SUPABASE_URL and TEST_SUPABASE_KEY as a complete pair."
            )
        url, key, mode = test_url, test_key, "test"
    elif is_production_environment():
        if present_test:
            raise RuntimeError(
                f"🚨 INVALID PRODUCTION SUPABASE CONFIGURATION: {', '.join(present_test)} "
                "must NOT be set when APP_ENV=production. Refusing credential resolution "
                "to prevent production/test split-brain."
            )
        if not prod_url or not prod_key:
            missing_prod = [
                name
                for name, val in (
                    ("SUPABASE_URL", prod_url),
                    ("SUPABASE_SERVICE_KEY", prod_key),
                )
                if not val
            ]
            raise RuntimeError(
                f"SUPABASE_URL and SUPABASE_SERVICE_KEY must be set in .env "
                f"(missing: {', '.join(missing_prod)})."
            )
        url, key, mode = prod_url, prod_key, "production"
    else:
        app_env = os.getenv("APP_ENV", "").strip()
        if app_env:
            raise RuntimeError(
                f"🚨 INVALID SUPABASE ENVIRONMENT CONFIGURATION: unsupported APP_ENV={app_env!r}. "
                "Explicitly set APP_ENV=production (with production credentials only) "
                "or APP_ENV=test (with TEST_SUPABASE_URL and TEST_SUPABASE_KEY)."
            )
        if present_test:
            raise RuntimeError(
                f"🚨 INVALID SUPABASE ENVIRONMENT CONFIGURATION: {', '.join(present_test)} "
                "set while APP_ENV is unset. Refusing to silently choose a credential pair; "
                "set APP_ENV=test for test credentials or unset TEST_SUPABASE_*."
            )
        if not prod_url or not prod_key:
            raise RuntimeError("SUPABASE_URL and SUPABASE_SERVICE_KEY must be set in .env")
        url, key, mode = prod_url, prod_key, "read_only"

    placeholders = ("your_", "paste_", "replace_", "changeme", "<project")
    for p in placeholders:
        if p in url.lower() or p in key.lower():
            raise RuntimeError(
                f".env still contains placeholder values for {mode} Supabase credentials — "
                "fill in real Supabase credentials."
            )

    return url, key, mode


def verify_tokocrypto_write_readiness(caller_name: str = "tokocrypto_write") -> tuple[bool, str]:
    """
    Fail-closed preflight verification before any automatic exchange order mutation
    (such as stale-entry auto-cancel).

    Confirms:
      1. Production write guard passes (`_assert_safe_write_environment`, APP_ENV=production).
      2. Credential resolution resolves strictly to `mode="production"` with zero TEST_* vars.
      3. Supabase client initializes cleanly with explicit timeout configuration.

    Never raises; returns `(True, "OK")` or `(False, reason)` without exposing secrets.
    """
    try:
        _assert_safe_write_environment(caller_name)
        _url, _key, mode = _resolve_supabase_credentials()
        if mode != "production":
            return False, f"NON_PRODUCTION_CREDENTIAL_MODE:{mode}"
        client = get_client()
        if client is None:
            return False, "SUPABASE_CLIENT_UNAVAILABLE"
        return True, "OK"
    except Exception as exc:
        return False, str(exc)


@lru_cache(maxsize=1)
def get_client():
    """
    Return a cached Supabase client with explicit PostgREST HTTP timeout.
    Raises RuntimeError on missing / mixed / placeholder credentials or unmocked test access.
    Raises ImportError if supabase-py is not installed.
    """
    url, key, _mode = _resolve_supabase_credentials()
    timeout_sec = _get_postgrest_timeout_sec()

    try:
        from supabase import ClientOptions, create_client
    except ImportError as exc:
        raise ImportError(
            "supabase-py not installed.\n"
            "    pip3 install supabase --break-system-packages"
        ) from exc

    options = ClientOptions(postgrest_client_timeout=timeout_sec)
    raw_client = create_client(url, key, options=options)
    return _GuardedClient(raw_client)


# ---------------------------------------------------------------------------
# Table constants — single source of truth
# ---------------------------------------------------------------------------
TABLE_SPOT = "trades_spot"
TABLE_FUTURES = "trades_futures"
TABLE_HEARTBEAT = "system_heartbeat"  # bot liveness + next cycle promise
TABLE_TOKOCRYPTO = "Toko_Crypto_Spot"


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------

_TRANSIENT_HTTP_ERROR_NAMES = frozenset({
    "ConnectError",
    "ConnectTimeout",
    "ReadTimeout",
    "WriteTimeout",
    "PoolTimeout",
    "RemoteProtocolError",
    "NetworkError",
})


def _is_transient_network_error(exc: Exception) -> bool:
    """Return True if exc looks like a temporary DNS, socket, or HTTP transport failure."""
    if isinstance(exc, OSError):
        return True
    mod = getattr(type(exc), "__module__", "")
    name = type(exc).__name__
    if mod.startswith(("httpx", "httpcore")) and name in _TRANSIENT_HTTP_ERROR_NAMES:
        return True
    msg = str(exc).lower()
    return (
        "nodename nor servname" in msg
        or "temporary failure in name resolution" in msg
        or "timed out" in msg
    )


def _run_with_transient_retry(fn, max_attempts: int = 3, base_delay: float = 0.35):
    """Retry idempotent read calls on transient DNS/transport failures, refreshing cached client."""
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if not _is_transient_network_error(exc) or attempt >= max_attempts:
                raise
            if hasattr(get_client, "cache_clear"):
                get_client.cache_clear()
            time.sleep(base_delay * attempt)
    assert last_exc is not None
    raise last_exc


def _fetch_ordered_table(table_name: str, timing_label: str) -> list[dict]:
    """Fetch all rows from `table_name` ordered by id with transient network retry."""
    _t0 = time.perf_counter()

    def _query():
        client = get_client()
        return client.table(table_name).select("*").order("id").execute()

    result = _run_with_transient_retry(_query)
    _elapsed_ms = (time.perf_counter() - _t0) * 1000
    log_timing(f"[TIMING] {timing_label}: {_elapsed_ms:.0f}ms")
    return result.data or []


def fetch_all_spot() -> list[dict]:
    """
    Return all rows from trades_spot as list[dict].
    Columns match the JSON schema used by paper_trade_executor.py
    (field names are identical to trade_log.json keys).
    """
    return _fetch_ordered_table(TABLE_SPOT, "query_fetch_all_spot")


def fetch_all_futures() -> list[dict]:
    """
    Return all rows from trades_futures as list[dict].
    Field names match trade_futures.json keys.
    """
    return _fetch_ordered_table(TABLE_FUTURES, "query_fetch_all_futures")


def upsert_spot(record: dict) -> None:
    """Insert or update a single spot trade row (keyed on entry_order_id)."""
    _assert_safe_write_environment("upsert_spot")
    get_client().table(TABLE_SPOT).upsert(
        record, on_conflict="entry_order_id"
    ).execute()


def upsert_futures(record: dict) -> None:
    """Insert or update a single futures trade row (keyed on entry_order_id)."""
    _assert_safe_write_environment("upsert_futures")
    get_client().table(TABLE_FUTURES).upsert(
        record, on_conflict="entry_order_id"
    ).execute()


def update_spot_by_order_id(entry_order_id: int, fields: dict) -> None:
    """Patch specific fields on an existing spot row."""
    _assert_safe_write_environment("update_spot_by_order_id")
    (
        get_client()
        .table(TABLE_SPOT)
        .update(fields)
        .eq("entry_order_id", entry_order_id)
        .execute()
    )


def update_futures_by_order_id(entry_order_id: int, fields: dict) -> None:
    """Patch specific fields on an existing futures row."""
    _assert_safe_write_environment("update_futures_by_order_id")
    (
        get_client()
        .table(TABLE_FUTURES)
        .update(fields)
        .eq("entry_order_id", entry_order_id)
        .execute()
    )


def send_heartbeat():
    try:
        from datetime import datetime, timezone

        rows = fetch_all_spot()
        if rows:
            last_id = rows[-1]["entry_order_id"]  # Use the most recent record
            now_iso = datetime.now(timezone.utc).isoformat()
            update_spot_by_order_id(last_id, {"updated_at": now_iso})
            print(f"💓 [HEARTBEAT] Pushed for Spot Order ID: {last_id}")
    except RuntimeError:
        raise
    except Exception as e:
        print(f"⚠️ [HEARTBEAT] Skipped: {e}")


def upsert_heartbeat(last_seen_at: str, next_expected_at: str) -> None:
    """
    Upsert a single row into system_heartbeat (id=1, always the same row).
    Fields:
        last_seen_at     — ISO timestamp (UTC) when the cycle completed
        next_expected_at — ISO timestamp (UTC) of the next promised cycle

    Table DDL (run once in Supabase SQL Editor):
        CREATE TABLE IF NOT EXISTS system_heartbeat (
            id               int PRIMARY KEY DEFAULT 1,
            last_seen_at     timestamptz NOT NULL,
            next_expected_at timestamptz NOT NULL,
            updated_at       timestamptz DEFAULT now()
        );
        CREATE UNIQUE INDEX IF NOT EXISTS system_heartbeat_singleton
            ON system_heartbeat (id);
        ALTER TABLE system_heartbeat ENABLE ROW LEVEL SECURITY;
        GRANT SELECT, INSERT, UPDATE ON TABLE system_heartbeat TO service_role;
    """
    _assert_safe_write_environment("upsert_heartbeat")
    try:
        get_client().table(TABLE_HEARTBEAT).upsert(
            {
                "id": 1,
                "last_seen_at": last_seen_at,
                "next_expected_at": next_expected_at,
                "updated_at": last_seen_at,
            },
            on_conflict="id",
        ).execute()
    except RuntimeError:
        raise
    except Exception as e:
        print(f"⚠️ [HEARTBEAT] upsert_heartbeat failed: {e}")


def fetch_heartbeat() -> dict | None:
    """
    Fetch the single system_heartbeat row.
    Returns dict with last_seen_at / next_expected_at, or None if table not yet created.
    """
    _t0 = time.perf_counter()
    try:
        result = get_client().table(TABLE_HEARTBEAT).select("*").eq("id", 1).execute()
        return result.data[0] if result.data else None
    except Exception:
        return None
    finally:
        _elapsed_ms = (time.perf_counter() - _t0) * 1000
        log_timing(f"[TIMING] query_fetch_heartbeat: {_elapsed_ms:.0f}ms")


def _fetch_all_tokocrypto_paginated(client) -> list[dict]:
    """
    Fetch all rows from `Toko_Crypto_Spot` ordered by `id`, continuing via keyset
    pagination (`.gt("id", last_id)`) whenever a page reaches PostgREST's default
    1,000-row cap so `is_full_snapshot=True` callers never receive a truncated view.
    """
    page_cap = 1000
    result = client.table(TABLE_TOKOCRYPTO).select("*").order("id").execute()
    batch = list(result.data or [])
    all_rows = list(batch)
    while len(batch) >= page_cap:
        last_id = batch[-1].get("id") if isinstance(batch[-1], dict) else None
        if last_id is None:
            break
        next_res = (
            client.table(TABLE_TOKOCRYPTO)
            .select("*")
            .gt("id", last_id)
            .order("id")
            .execute()
        )
        batch = list(next_res.data or [])
        if not batch:
            break
        next_last_id = batch[-1].get("id") if isinstance(batch[-1], dict) else None
        if next_last_id == last_id:
            break
        all_rows.extend(batch)
    return all_rows


def fetch_all_tokocrypto() -> list[dict]:
    """Return all rows from Toko_Crypto_Spot. Returns [] if table does not exist."""
    try:
        _t0 = time.perf_counter()
        client = get_client()
        rows = _fetch_all_tokocrypto_paginated(client)
        _elapsed_ms = (time.perf_counter() - _t0) * 1000
        log_timing(f"[TIMING] query_fetch_all_tokocrypto: {_elapsed_ms:.0f}ms")
        return rows
    except Exception:
        return []  # graceful: table may not exist yet


def fetch_all_tokocrypto_strict() -> list[dict]:
    """Fetch Tokocrypto rows without masking storage errors for safety-critical decisions."""
    _t0 = time.perf_counter()
    client = get_client()
    rows = _fetch_all_tokocrypto_paginated(client)
    _elapsed_ms = (time.perf_counter() - _t0) * 1000
    log_timing(f"[TIMING] query_fetch_all_tokocrypto_strict: {_elapsed_ms:.0f}ms")
    return rows


_DIRECT_WRITE_FORBIDDEN_LEASE_KEYS = frozenset(
    {
        "entry_cancel_token",
        "entry_cancel_owner",
        "entry_cancel_claimed_at",
        "entry_cancel_ttl_sec",
        "entry_cancel_expires_at",
        "entry_cancel_reclaim_count",
        "oco_claim_token",
        "oco_claimed_at",
        "oco_claim_owner",
    }
)
_PLACEHOLDER_ORDER_PREFIXES = ("SUBMITTING_", "PLACEHOLDER", "DRY_")


def _is_placeholder_or_invalid_confirmed_oid(oid: str) -> bool:
    if not oid:
        return True
    upper = oid.upper()
    return (
        upper in ("NONE", "NULL", "0")
        or upper.startswith(_PLACEHOLDER_ORDER_PREFIXES)
        or oid in ("926294631", "884072419")
    )


def upsert_tokocrypto(record: dict) -> None:
    _assert_safe_write_environment("upsert_tokocrypto")
    if not isinstance(record, dict):
        raise ValueError("upsert_tokocrypto requires a dict record.")

    raw_oid = record.get("entry_order_id")
    oid = str(raw_oid).strip() if raw_oid is not None and not isinstance(raw_oid, bool) else ""
    sym_upper = str(record.get("symbol") or "").strip().upper()
    raw_id = record.get("id")
    is_trade_35_id = False
    if raw_id is not None and not isinstance(raw_id, bool) and sym_upper == "VIRTUAL_IDR":
        try:
            is_trade_35_id = int(raw_id) == 35
        except (TypeError, ValueError):
            is_trade_35_id = False

    if oid in ("926294631", "884072419") or is_trade_35_id:
        raise ValueError(
            "OWNERSHIP_PROTOCOL_VIOLATION: Excluded Trade #35 cannot be mutated via upsert_tokocrypto."
        )

    for lease_key in _DIRECT_WRITE_FORBIDDEN_LEASE_KEYS:
        if record.get(lease_key) is not None:
            raise ValueError(
                f"OWNERSHIP_PROTOCOL_VIOLATION: Direct upsert of lease/claim field '{lease_key}' is forbidden."
            )

    entry_st = str(record.get("entry_status") or "").strip().upper()
    oco_st = str(record.get("oco_state") or "").strip().upper()
    if entry_st == "ENTRY_CANCEL_PENDING" or oco_st == "OCO_SUBMISSION_PENDING":
        raise ValueError(
            "OWNERSHIP_PROTOCOL_VIOLATION: Lease/claim pending states cannot be written via upsert_tokocrypto."
        )

    qcv = record.get("quantity_contract_version")
    if qcv is not None:
        if isinstance(qcv, bool) or qcv != 1:
            raise ValueError(
                f"OWNERSHIP_PROTOCOL_VIOLATION: Unsupported quantity_contract_version={qcv!r}."
            )
        if _is_placeholder_or_invalid_confirmed_oid(oid) or entry_st in (
            "ENTRY_SUBMISSION_PENDING",
            "ENTRY_SUBMISSION_UNKNOWN",
        ) or oco_st in ("ENTRY_SUBMISSION_PENDING", "ENTRY_SUBMISSION_UNKNOWN"):
            raise ValueError(
                "OWNERSHIP_PROTOCOL_VIOLATION: Unconfirmed placeholder or pending submission cannot enroll in contract-v1 on upsert."
            )

    try:
        get_client().table(TABLE_TOKOCRYPTO).upsert(
            record, on_conflict="entry_order_id"
        ).execute()
    except Exception as e:
        print(f"⚠️ upsert_tokocrypto failed: {e}")
        raise


def update_tokocrypto_by_order_id(entry_order_id: str, fields: dict) -> None:
    _assert_safe_write_environment("update_tokocrypto_by_order_id")
    oid = (
        str(entry_order_id).strip()
        if isinstance(entry_order_id, str)
        else ""
    )
    if not oid:
        raise ValueError("update_tokocrypto_by_order_id requires a non-empty entry_order_id.")
    if not isinstance(fields, dict) or not fields:
        raise ValueError("update_tokocrypto_by_order_id requires a non-empty fields dict.")

    if oid in ("926294631", "884072419"):
        raise ValueError(
            f"OWNERSHIP_PROTOCOL_VIOLATION: Excluded Trade #35 ({oid}) cannot be mutated."
        )

    bad_lease_keys = _DIRECT_WRITE_FORBIDDEN_LEASE_KEYS.intersection(fields.keys())
    if bad_lease_keys:
        raise ValueError(
            f"OWNERSHIP_PROTOCOL_VIOLATION: Direct update of lease/claim metadata {sorted(bad_lease_keys)} is forbidden; use RPCs."
        )

    target_entry_st = str(fields.get("entry_status") or "").strip().upper()
    target_oco_st = str(fields.get("oco_state") or "").strip().upper()
    if target_entry_st == "ENTRY_CANCEL_PENDING" or target_oco_st == "OCO_SUBMISSION_PENDING":
        raise ValueError(
            "OWNERSHIP_PROTOCOL_VIOLATION: Pending cancel/OCO lease states require dedicated RPCs."
        )

    is_placeholder_source = oid.upper().startswith("SUBMITTING_")
    if "entry_order_id" in fields:
        raw_new_oid = fields.get("entry_order_id")
        new_oid = (
            str(raw_new_oid).strip()
            if raw_new_oid is not None and not isinstance(raw_new_oid, bool)
            else ""
        )
        if not new_oid:
            raise ValueError(
                "OWNERSHIP_PROTOCOL_VIOLATION: entry_order_id cannot be cleared to empty/None."
            )
        if new_oid != oid:
            if not is_placeholder_source or _is_placeholder_or_invalid_confirmed_oid(new_oid):
                raise ValueError(
                    f"OWNERSHIP_PROTOCOL_VIOLATION: Illegal entry_order_id rebinding ({oid!r} -> {new_oid!r})."
                )

    is_contract_v1_enrollment = False
    if "quantity_contract_version" in fields and fields["quantity_contract_version"] is not None:
        qcv = fields["quantity_contract_version"]
        raw_new_oid = fields.get("entry_order_id")
        new_oid = (
            str(raw_new_oid).strip()
            if raw_new_oid is not None and not isinstance(raw_new_oid, bool)
            else ""
        )
        target_exit_st = str(fields.get("exit_status") or "OPEN").strip().upper()
        mutated_sizing = {"id", "symbol", "entry_qty", "entry_price", "entry_notional_idr", "slot_size_idr"}.intersection(
            fields.keys()
        )
        exec_qty_init = fields.get("entry_executed_qty", "0")
        exec_quote_init = fields.get("entry_executed_quote_idr", "0")
        zero_exec_ok = (
            not isinstance(exec_qty_init, bool)
            and not isinstance(exec_quote_init, bool)
            and str(exec_qty_init).strip() in ("0", "0.0")
            and str(exec_quote_init).strip() in ("0", "0.0")
        )
        if (
            isinstance(qcv, bool)
            or qcv != 1
            or not is_placeholder_source
            or new_oid == oid
            or _is_placeholder_or_invalid_confirmed_oid(new_oid)
            or target_entry_st != "NEW"
            or target_exit_st != "OPEN"
            or target_oco_st != ""
            or mutated_sizing
            or not zero_exec_ok
        ):
            raise ValueError(
                "OWNERSHIP_PROTOCOL_VIOLATION: Contract-v1 enrollment is only permitted when binding a SUBMITTING_% placeholder to a confirmed NEW/OPEN order without mutating sizing parameters."
            )
        is_contract_v1_enrollment = True
    elif "quantity_contract_version" in fields and fields["quantity_contract_version"] is None and not is_placeholder_source:
        raise ValueError(
            "OWNERSHIP_PROTOCOL_VIOLATION: quantity_contract_version cannot be cleared via direct update."
        )

    if not is_contract_v1_enrollment and {"entry_executed_qty", "entry_executed_quote_idr"}.intersection(fields.keys()):
        raise ValueError(
            "OWNERSHIP_PROTOCOL_VIOLATION: Direct update of Phase A execution evidence is forbidden; use Phase A RPCs."
        )

    try:
        query = (
            get_client()
            .table(TABLE_TOKOCRYPTO)
            .update(fields)
            .eq("entry_order_id", oid)
        )
        if is_contract_v1_enrollment:
            query = query.eq("entry_status", "ENTRY_SUBMISSION_PENDING").is_(
                "quantity_contract_version", "null"
            )
        elif (
            is_placeholder_source
            and target_entry_st == "RECONCILIATION_REQUIRED"
            and target_oco_st == "RECONCILIATION_REQUIRED"
        ):
            query = query.neq("oco_state", "RECONCILIATION_REQUIRED")
        res = query.execute()
        data = getattr(res, "data", None)
        count = getattr(res, "count", None)

        # 1. PostgREST standard response with returned representation (list)
        if data is not None and isinstance(data, list):
            if len(data) == 0:
                raise RuntimeError(
                    f"update_tokocrypto_by_order_id: 0 rows updated for entry_order_id='{oid}'. "
                    "Record not found or update matched no rows."
                )
            return

        # 2. PostgREST count response without representation
        if count is not None and isinstance(count, int):
            if count == 0:
                raise RuntimeError(
                    f"update_tokocrypto_by_order_id: 0 rows updated for entry_order_id='{oid}'."
                )
            return

        # 3. Unverified response — cannot confirm row was updated
        raise RuntimeError(
            f"update_tokocrypto_by_order_id: update verification failed for entry_order_id='{oid}'. "
            f"Response cannot be verified (data={data!r}, count={count!r})."
        )
    except Exception as e:
        print(f"⚠️ update_tokocrypto_by_order_id failed: {e}")
        raise


def claim_tokocrypto_recovery(entry_order_id: str, fields: dict) -> bool:
    """
    Atomically claim stuck-SL recovery for a specific order in Toko_Crypto_Spot.
    Guarantees mutual exclusion across concurrent processes by executing a conditional update:
    UPDATE Toko_Crypto_Spot
    SET ... fields ...
    WHERE entry_order_id = <entry_order_id>
      AND oco_state != 'SL_RECOVERY_IN_PROGRESS'
      AND oco_state != 'RECONCILIATION_REQUIRED';

    Returns True if this process successfully claimed the recovery (1 row updated),
    False if another process already claimed it or state transitioned (0 rows updated).
    """
    _assert_safe_write_environment("claim_tokocrypto_recovery")
    oid = str(entry_order_id or "").strip() if isinstance(entry_order_id, str) else ""
    if oid in ("926294631", "884072419"):
        raise ValueError(
            f"OWNERSHIP_PROTOCOL_VIOLATION: Excluded Trade #35 ({oid}) cannot be mutated."
        )
    if isinstance(fields, dict):
        bad_keys = _FORBIDDEN_CLAIM_METADATA_FIELDS.intersection(fields.keys())
        if bad_keys:
            raise ValueError(
                f"OWNERSHIP_PROTOCOL_VIOLATION: Forbidden fields {sorted(bad_keys)} in claim_tokocrypto_recovery."
            )
        if str(fields.get("oco_state") or "").strip().upper() == "OCO_SUBMISSION_PENDING":
            raise ValueError(
                "OWNERSHIP_PROTOCOL_VIOLATION: OCO_SUBMISSION_PENDING requires claim_tokocrypto_oco_submission RPC."
            )
    try:
        res = (
            get_client()
            .table(TABLE_TOKOCRYPTO)
            .update(fields)
            .eq("entry_order_id", entry_order_id)
            .neq("oco_state", "SL_RECOVERY_IN_PROGRESS")
            .neq("oco_state", "RECONCILIATION_REQUIRED")
            .execute()
        )
        data = getattr(res, "data", None)
        if data is not None and isinstance(data, list):
            return len(data) > 0
        return False
    except Exception as e:
        print(f"⚠️ claim_tokocrypto_recovery failed: {e}")
        return False


def transition_tokocrypto_state(
    entry_order_id: str,
    from_state: str,
    to_state: str,
    fields: dict | None = None,
) -> bool:
    """
    Atomically transition a trade's oco_state in Toko_Crypto_Spot from from_state to to_state.
    Guarantees mutual exclusion: only succeeds if current oco_state == from_state.
    Returns True if 1 row was updated, False if 0 rows (another process won the race or state transitioned).
    """
    _assert_safe_write_environment("transition_tokocrypto_state")
    oid = str(entry_order_id or "").strip() if isinstance(entry_order_id, str) else ""
    if oid in ("926294631", "884072419"):
        raise ValueError(
            f"OWNERSHIP_PROTOCOL_VIOLATION: Excluded Trade #35 ({oid}) cannot be mutated."
        )
    if str(to_state or "").strip().upper() == "OCO_SUBMISSION_PENDING":
        raise ValueError(
            "OWNERSHIP_PROTOCOL_VIOLATION: OCO_SUBMISSION_PENDING requires claim_tokocrypto_oco_submission RPC."
        )
    if isinstance(fields, dict):
        bad_keys = _FORBIDDEN_CLAIM_METADATA_FIELDS.intersection(fields.keys())
        if bad_keys:
            raise ValueError(
                f"OWNERSHIP_PROTOCOL_VIOLATION: Forbidden fields {sorted(bad_keys)} in transition_tokocrypto_state."
            )
    try:
        update_payload = dict(fields or {})
        update_payload["oco_state"] = to_state
        res = (
            get_client()
            .table(TABLE_TOKOCRYPTO)
            .update(update_payload)
            .eq("entry_order_id", entry_order_id)
            .eq("oco_state", from_state)
            .execute()
        )
        data = getattr(res, "data", None)
        if data is not None and isinstance(data, list):
            return len(data) > 0
        return False
    except Exception as e:
        print(f"⚠️ transition_tokocrypto_state failed: {e}")
        return False


_VALID_OCO_CLAIM_STATUSES = frozenset({"CLAIMED", "ALREADY_CLAIMED", "INVALID_STATE", "NOT_FOUND"})
_VALID_OCO_FINALIZE_STATUSES = frozenset({"FINALIZED", "STALE_OWNER", "INVALID_STATE", "NOT_FOUND"})
_VALID_OCO_VERIFY_STATUSES = frozenset({"CONFIRMED", "CLAIM_EXPIRED", "STALE_OR_UNCONFIRMED", "INVALID_STATE", "NOT_FOUND"})
_VALID_OCO_BACKFILL_STATUSES = frozenset({"BACKFILLED", "ALREADY_BACKFILLED", "STALE_OWNER", "INVALID_STATE", "NOT_FOUND"})


def _extract_rpc_dict(data: Any) -> dict[str, Any] | None:
    """Normalize a Supabase RPC JSONB response (dict or single-element list)."""
    if isinstance(data, dict):
        return dict(data)
    if isinstance(data, list) and len(data) == 1 and isinstance(data[0], dict):
        return dict(data[0])
    return None


def claim_tokocrypto_oco_submission(
    entry_order_id: str,
    claim_token: str,
    *,
    owner: str | None = None,
    max_attempts: int = 3,
    allowed_states: tuple[str, ...] | list[str] = (
        "OCO_NOT_ATTEMPTED",
        "OCO_PLACEMENT_FAILED",
    ),
) -> dict[str, Any]:
    """
    Atomically claim Phase B OCO submission ownership in PostgreSQL via RPC.

    Returns a normalized result dict with explicit `status`:
      - CLAIMED
      - ALREADY_CLAIMED
      - INVALID_STATE
      - NOT_FOUND
      - ERROR
      - UNKNOWN
    Never falls back to an unconditional UPDATE and fails closed on ambiguity.
    """
    _assert_safe_write_environment("claim_tokocrypto_oco_submission")

    oid = str(entry_order_id or "").strip()
    token = str(claim_token or "").strip()
    if not oid or not token:
        return {"status": "ERROR", "reason": "INVALID_ARGUMENTS", "entry_order_id": oid}

    if oid == "926294631":
        return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}

    params = {
        "p_entry_order_id": oid,
        "p_claim_token": token,
        "p_owner": str(owner).strip() if owner else None,
        "p_max_attempts": int(max_attempts),
        "p_allowed_states": [str(s).strip().upper() for s in allowed_states if str(s).strip()],
    }

    try:
        res = get_client().rpc("claim_tokocrypto_oco_submission", params).execute()
    except Exception as exc:
        status = "UNKNOWN" if _is_transient_network_error(exc) else "ERROR"
        print(f"⚠️ claim_tokocrypto_oco_submission({oid}) {status}: {exc}")
        return {"status": status, "reason": str(exc), "entry_order_id": oid}

    payload = _extract_rpc_dict(getattr(res, "data", None))
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_RPC_RESPONSE:{getattr(res, 'data', None)!r}",
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_OCO_CLAIM_STATUSES:
        return {
            **payload,
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_CLAIM_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status == "CLAIMED":
        ret_oid = str(payload.get("entry_order_id") or "").strip()
        ret_token = str(payload.get("claim_token") or "").strip()
        if ret_oid != oid or ret_token != token:
            return {
                "status": "UNKNOWN",
                "reason": "CLAIM_RESPONSE_TOKEN_OR_ORDER_MISMATCH",
                "entry_order_id": oid,
            }

    payload["status"] = status
    return payload


def finalize_tokocrypto_oco_claim(
    entry_order_id: str,
    claim_token: str,
    next_oco_state: str,
    *,
    b_order_list_id: str | None = None,
    tp_order_id: str | None = None,
    sl_order_id: str | None = None,
    oco_placement_attempts: int | None = None,
    raw_entry_order: dict | None = None,
    clear_claim: bool = True,
) -> dict[str, Any]:
    """
    Fenced finalization of an atomic OCO submission claim via PostgreSQL RPC.

    Only succeeds if the database row is still in `OCO_SUBMISSION_PENDING` and its
    `oco_claim_token` matches `claim_token`. Stale owners receive `STALE_OWNER`
    with zero database mutation.
    """
    _assert_safe_write_environment("finalize_tokocrypto_oco_claim")

    oid = str(entry_order_id or "").strip()
    token = str(claim_token or "").strip()
    target_state = str(next_oco_state or "").strip().upper()
    if not oid or not token or target_state not in (
        "EXECUTING",
        "OCO_PLACEMENT_FAILED",
        "RECONCILIATION_REQUIRED",
    ):
        return {
            "status": "INVALID_STATE",
            "reason": "INVALID_FINALIZE_ARGUMENTS",
            "entry_order_id": oid,
        }

    if oid == "926294631":
        return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}

    params = {
        "p_entry_order_id": oid,
        "p_claim_token": token,
        "p_next_oco_state": target_state,
        "p_b_order_list_id": b_order_list_id,
        "p_tp_order_id": tp_order_id,
        "p_sl_order_id": sl_order_id,
        "p_oco_placement_attempts": oco_placement_attempts,
        "p_raw_entry_order": raw_entry_order,
        "p_clear_claim": bool(clear_claim),
    }

    try:
        res = get_client().rpc("finalize_tokocrypto_oco_claim", params).execute()
    except Exception as exc:
        status = "UNKNOWN" if _is_transient_network_error(exc) else "ERROR"
        print(f"⚠️ finalize_tokocrypto_oco_claim({oid}) {status}: {exc}")
        return {"status": status, "reason": str(exc), "entry_order_id": oid}

    payload = _extract_rpc_dict(getattr(res, "data", None))
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_RPC_RESPONSE:{getattr(res, 'data', None)!r}",
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_OCO_FINALIZE_STATUSES:
        return {
            **payload,
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_FINALIZE_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    payload["status"] = status
    return payload


def verify_tokocrypto_oco_claim(
    entry_order_id: str,
    claim_token: str,
) -> dict[str, Any]:
    """
    Verify against PostgreSQL via RPC that `entry_order_id` is currently in
    `OCO_SUBMISSION_PENDING` owned by `claim_token` with no existing OCO legs.
    """
    _assert_safe_write_environment("verify_tokocrypto_oco_claim")

    oid = str(entry_order_id or "").strip()
    token = str(claim_token or "").strip()
    if not oid or not token:
        return {
            "status": "INVALID_STATE",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    if oid == "926294631":
        return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}

    params = {
        "p_entry_order_id": oid,
        "p_claim_token": token,
    }

    try:
        res = get_client().rpc("verify_tokocrypto_oco_claim", params).execute()
    except Exception as exc:
        status = "UNKNOWN" if _is_transient_network_error(exc) else "ERROR"
        print(f"⚠️ verify_tokocrypto_oco_claim({oid}) {status}: {exc}")
        return {"status": status, "reason": str(exc), "entry_order_id": oid}

    payload = _extract_rpc_dict(getattr(res, "data", None))
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_RPC_RESPONSE:{getattr(res, 'data', None)!r}",
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_OCO_VERIFY_STATUSES:
        return {
            **payload,
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_VERIFY_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status == "CONFIRMED":
        ret_oid = str(payload.get("entry_order_id") or "").strip()
        ret_token = str(payload.get("claim_token") or "").strip()
        ret_state = str(payload.get("oco_state") or "").strip().upper()
        if ret_oid != oid or ret_token != token or ret_state != "OCO_SUBMISSION_PENDING":
            return {
                "status": "UNKNOWN",
                "reason": "VERIFY_RESPONSE_MISMATCH",
                "entry_order_id": oid,
            }

    payload["status"] = status
    return payload


def backfill_tokocrypto_discovered_oco(
    entry_order_id: str,
    tp_order_id: str,
    sl_order_id: str,
    *,
    b_order_list_id: str | None = None,
    expected_oco_state: str | None = None,
    expected_claim_token: str | None = None,
) -> dict[str, Any]:
    """
    Atomically backfill discovered active exchange OCO leg pointers via PostgreSQL RPC.

    Fenced against concurrent/newer claim owners (`STALE_OWNER`), conflicting leg IDs,
    closed/terminal positions, and Trade #35. Never falls back to an unconditional UPDATE.
    """
    _assert_safe_write_environment("backfill_tokocrypto_discovered_oco")

    oid = str(entry_order_id or "").strip()
    tp_oid = str(tp_order_id or "").strip()
    sl_oid = str(sl_order_id or "").strip()
    if not oid or not tp_oid or not sl_oid or tp_oid == sl_oid:
        return {
            "status": "INVALID_STATE",
            "reason": "INVALID_BACKFILL_ARGUMENTS",
            "entry_order_id": oid,
        }

    if oid == "926294631":
        return {"status": "INVALID_STATE", "reason": "EXCLUDED_TRADE", "entry_order_id": oid}

    params = {
        "p_entry_order_id": oid,
        "p_tp_order_id": tp_oid,
        "p_sl_order_id": sl_oid,
        "p_b_order_list_id": str(b_order_list_id).strip() if b_order_list_id else None,
        "p_expected_oco_state": str(expected_oco_state).strip().upper() if expected_oco_state else None,
        "p_expected_claim_token": str(expected_claim_token).strip() if expected_claim_token else None,
    }

    try:
        res = get_client().rpc("backfill_tokocrypto_discovered_oco", params).execute()
    except Exception as exc:
        status = "UNKNOWN" if _is_transient_network_error(exc) else "ERROR"
        print(f"⚠️ backfill_tokocrypto_discovered_oco({oid}) {status}: {exc}")
        return {"status": status, "reason": str(exc), "entry_order_id": oid}

    payload = _extract_rpc_dict(getattr(res, "data", None))
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_RPC_RESPONSE:{getattr(res, 'data', None)!r}",
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_OCO_BACKFILL_STATUSES:
        return {
            **payload,
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_BACKFILL_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status in ("BACKFILLED", "ALREADY_BACKFILLED"):
        ret_oid = str(payload.get("entry_order_id") or "").strip()
        ret_tp = str(payload.get("tp_order_id") or "").strip()
        ret_sl = str(payload.get("sl_order_id") or "").strip()
        if ret_oid != oid or ret_tp != tp_oid or ret_sl != sl_oid:
            return {
                "status": "UNKNOWN",
                "reason": "BACKFILL_RESPONSE_MISMATCH",
                "entry_order_id": oid,
            }

    payload["status"] = status
    return payload


_FORBIDDEN_CLAIM_METADATA_FIELDS = frozenset(
    {
        "oco_claim_token",
        "oco_claimed_at",
        "oco_claim_owner",
        "entry_cancel_token",
        "entry_cancel_owner",
        "entry_cancel_claimed_at",
        "entry_cancel_ttl_sec",
        "entry_cancel_expires_at",
        "entry_cancel_reclaim_count",
        "id",
        "symbol",
        "entry_order_id",
        "quantity_contract_version",
        "entry_qty",
        "entry_price",
        "entry_notional_idr",
        "slot_size_idr",
        "entry_executed_qty",
        "entry_executed_quote_idr",
        "entry_fill_price",
        "entry_fill_time",
        "entry_status",
    }
)


def transition_tokocrypto_to_reconciliation_required(
    entry_order_id: str,
    *,
    expected_oco_state: str | None,
    extra_fields: dict[str, Any] | None = None,
    allow_tokenless_pending: bool = False,
) -> dict[str, Any]:
    """
    Atomically transition a Tokocrypto position to `RECONCILIATION_REQUIRED` using a
    PostgreSQL-enforced conditional compare-and-set UPDATE via PostgREST.

    Guarantees:
      - Requires `oco_claim_token IS NULL` so an active claim owner (`OCO_SUBMISSION_PENDING`
        with token) is NEVER overwritten by an unowned/stale caller.
      - Requires `oco_state` to match `expected_oco_state` (or `IS NULL / ''` when empty)
        so stale snapshots cannot clobber newer states (e.g. `OCO_SUBMISSION_PENDING`, `EXECUTING`).
      - Never mutates or clears Stage 2 OCO claim metadata, Phase A cancel-lease metadata,
        or Phase A immutable/execution columns.
      - Excludes Trade #35 (`926294631`).
      - Returns explicit normalized status: `UPDATED` | `STALE_STATE` | `UNKNOWN` | `ERROR`.
      - Never retries blindly on timeout/error.
    """
    _assert_safe_write_environment("transition_tokocrypto_to_reconciliation_required")

    oid = str(entry_order_id or "").strip()
    if not oid:
        return {
            "status": "ERROR",
            "reason": "INVALID_ENTRY_ORDER_ID",
            "entry_order_id": oid,
        }

    if oid == "926294631":
        return {
            "status": "ERROR",
            "reason": "EXCLUDED_TRADE",
            "entry_order_id": oid,
        }

    exp_raw = None if expected_oco_state is None else str(expected_oco_state).strip()
    exp_upper = (exp_raw or "").upper()
    if exp_upper == "OCO_SUBMISSION_PENDING" and not allow_tokenless_pending:
        return {
            "status": "STALE_STATE",
            "reason": "ACTIVE_CLAIM_PENDING_NOT_OWNED",
            "entry_order_id": oid,
        }

    update_payload: dict[str, Any] = {}
    if isinstance(extra_fields, dict):
        for k, v in extra_fields.items():
            if k in _FORBIDDEN_CLAIM_METADATA_FIELDS:
                continue
            update_payload[k] = v
    update_payload["oco_state"] = "RECONCILIATION_REQUIRED"
    update_payload.setdefault("updated_at", datetime.now(timezone.utc).isoformat())

    try:
        query = (
            get_client()
            .table(TABLE_TOKOCRYPTO)
            .update(update_payload)
            .eq("entry_order_id", oid)
            .is_("oco_claim_token", "null")
        )
        if not exp_raw:
            query = query.or_("oco_state.is.null,oco_state.eq.")
        else:
            query = query.eq("oco_state", exp_raw)
        res = query.execute()
    except Exception as exc:
        status = "UNKNOWN" if _is_transient_network_error(exc) else "ERROR"
        print(
            f"⚠️ transition_tokocrypto_to_reconciliation_required({oid}) {status}: {exc}"
        )
        return {"status": status, "reason": str(exc), "entry_order_id": oid}

    data = getattr(res, "data", None)
    count = getattr(res, "count", None)

    if isinstance(data, list):
        if len(data) == 0:
            return {
                "status": "STALE_STATE",
                "reason": "CONDITIONAL_CAS_ZERO_ROWS",
                "entry_order_id": oid,
            }
        first = data[0] if isinstance(data[0], dict) else {}
        ret_oid = str(first.get("entry_order_id") or "").strip()
        ret_state = str(first.get("oco_state") or "").strip().upper()
        if (ret_oid and ret_oid != oid) or (
            ret_state and ret_state != "RECONCILIATION_REQUIRED"
        ):
            return {
                "status": "UNKNOWN",
                "reason": "UPDATE_RESPONSE_MISMATCH",
                "entry_order_id": oid,
            }
        return {
            "status": "UPDATED",
            "entry_order_id": oid,
            "oco_state": "RECONCILIATION_REQUIRED",
            "rows_updated": len(data),
        }

    if isinstance(count, int):
        if count == 0:
            return {
                "status": "STALE_STATE",
                "reason": "CONDITIONAL_CAS_ZERO_ROWS",
                "entry_order_id": oid,
            }
        return {
            "status": "UPDATED",
            "entry_order_id": oid,
            "oco_state": "RECONCILIATION_REQUIRED",
            "rows_updated": count,
        }

    return {
        "status": "UNKNOWN",
        "reason": f"UNVERIFIED_UPDATE_RESPONSE:data={data!r},count={count!r}",
        "entry_order_id": oid,
    }


# Intentional Phase A defense-in-depth exclusion set:
#   - '926294631': Cross-layer Trade #35 (VIRTUAL_IDR) exclusion in SQL RPCs, Stage 2, and executor.
#   - '884072419': Explicitly guarded in the Phase A SQL BEFORE UPDATE trigger
#     (`scripts/add_tokocrypto_phase_a_ownership.sql` L579-L580), though not pre-checked at the
#     top of the 5 SQL RPC bodies. Pre-blocking it in Phase A Python wrappers returns a clean
#     deterministic `INVALID_STATE` (`EXCLUDED_TRADE`) instead of raising an unhandled trigger
#     exception on mutating calls. Stage 2 wrappers remain scoped to '926294631'.
_PHASE_A_EXCLUDED_ORDER_IDS = frozenset({"926294631", "884072419"})

_VALID_PHASE_A_TRANSITION_STATUSES = frozenset(
    {
        "UPDATED",
        "ALREADY_APPLIED",
        "RECONCILIATION_EVIDENCE_UPDATED",
        "STATE_MISMATCH",
        "STALE_EXEC_QTY",
        "STALE_QUOTE_QTY",
        "INVALID_STATE",
        "NOT_FOUND",
        "ERROR",
    }
)
_VALID_PHASE_A_CANCEL_CLAIM_STATUSES = frozenset(
    {"CLAIMED", "ALREADY_CLAIMED", "INVALID_STATE", "NOT_FOUND", "ERROR"}
)
_VALID_PHASE_A_CANCEL_VERIFY_STATUSES = frozenset(
    {
        "VALID",
        "STALE_OWNER",
        "LEASE_EXPIRED",
        "LEASE_EXPIRING",
        "INVALID_STATE",
        "NOT_FOUND",
        "ERROR",
    }
)
_VALID_PHASE_A_CANCEL_RECLAIM_STATUSES = frozenset(
    {"RECLAIMED", "LEASE_ACTIVE", "INVALID_STATE", "NOT_FOUND", "ERROR"}
)
_VALID_PHASE_A_CANCEL_FINALIZE_STATUSES = frozenset(
    {
        "FINALIZED",
        "STALE_OWNER",
        "STALE_EXEC_QTY",
        "STALE_QUOTE_QTY",
        "INVALID_STATE",
        "NOT_FOUND",
        "ERROR",
    }
)

_PG_BIGINT_MIN = -9223372036854775808
_PG_BIGINT_MAX = 9223372036854775807
_PG_NUMERIC_MAX_INTEGER_DIGITS = 131072
_PG_NUMERIC_MAX_FRACTIONAL_DIGITS = 16383
_PG_NUMERIC_MAX_INPUT_STR_LEN = (
    _PG_NUMERIC_MAX_INTEGER_DIGITS + _PG_NUMERIC_MAX_FRACTIONAL_DIGITS + 32
)
_PG_NUMERIC_MAX_INT_BITS = 435500  # > log2(10^131072) ~= 435412
_MAX_FILL_PRICE_EXCLUSIVE = Decimal("100000000000000000000")

_AMBIGUOUS_GATEWAY_CODES = frozenset(
    {"502", "503", "504", "520", "522", "524", "PGRST000", "PGRST001", "PGRST002"}
)
_AMBIGUOUS_GATEWAY_PHRASES = (
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway time-out",
    "gateway timeout",
    "gateway time-out",
    "upstream request timeout",
    "an invalid response was received from the upstream server",
    "connection reset",
    "server disconnected",
)
_SQLSTATE_RE = re.compile(r"^[0-9A-Z]{5}$")
_TOKEN_KV_REDACT_RE = re.compile(
    r'("?(?:p_|entry_)?cancel_token"?\s*[:=]\s*[\'"]?)([^\s,\'"}\]]+)([\'"]?)',
    flags=re.IGNORECASE,
)


def _normalize_phase_a_decimal(
    value: Decimal | int | str | None,
    *,
    allow_zero: bool,
    max_scale: int | None = None,
    max_exclusive: Decimal | None = None,
) -> tuple[Decimal | None, str | None, bool]:
    """
    Validate and serialize a numeric input as an exact base-10 Decimal string
    for PostgreSQL NUMERIC RPC parameters with zero arithmetic rounding.

    - Rejects `bool` and binary `float` explicitly (accepts `Decimal | int | str | None`).
    - Evaluates PostgreSQL NUMERIC representable bounds (131,072 integer digits,
      16,383 fractional digits), `max_exclusive`, and `max_scale` on the exact
      unrounded Decimal representation before any string formatting.
    - Strips insignificant trailing fractional zeroes via exact digit-tuple slicing
      without invoking context-precision `Decimal.normalize()`.
    """
    if value is None:
        return None, None, True
    if isinstance(value, (bool, float)):
        return None, None, False

    try:
        if isinstance(value, Decimal):
            dec = value
        elif isinstance(value, int):
            if value < 0 or value.bit_length() > _PG_NUMERIC_MAX_INT_BITS:
                return None, None, False
            dec = Decimal(value)
        elif isinstance(value, str):
            raw = value.strip()
            if not raw or len(raw) > _PG_NUMERIC_MAX_INPUT_STR_LEN:
                return None, None, False
            dec = Decimal(raw)
        else:
            return None, None, False
    except (InvalidOperation, ValueError):
        return None, None, False

    if not dec.is_finite():
        return None, None, False

    sign, digits, exp = dec.as_tuple()
    if not isinstance(exp, int):
        return None, None, False

    is_zero = all(d == 0 for d in digits)
    if sign == 1 and not is_zero:
        return None, None, False

    raw_frac_digits = -exp if exp < 0 else 0
    raw_int_digits = 0 if is_zero else max(0, len(digits) + exp)
    if (
        raw_int_digits > _PG_NUMERIC_MAX_INTEGER_DIGITS
        or raw_frac_digits > _PG_NUMERIC_MAX_FRACTIONAL_DIGITS
        or (is_zero and exp > _PG_NUMERIC_MAX_INTEGER_DIGITS)
    ):
        return None, None, False

    if is_zero:
        if not allow_zero:
            return None, None, False
        return Decimal(0), "0", True

    if max_exclusive is not None and dec >= max_exclusive:
        return None, None, False

    d_list = list(digits)
    while len(d_list) > 1 and d_list[0] == 0:
        d_list.pop(0)

    e = exp
    while e < 0 and len(d_list) > 1 and d_list[-1] == 0:
        d_list.pop()
        e += 1

    effective_scale = -e if e < 0 else 0
    effective_int_digits = max(0, len(d_list) + e)
    if (
        effective_int_digits > _PG_NUMERIC_MAX_INTEGER_DIGITS
        or effective_scale > _PG_NUMERIC_MAX_FRACTIONAL_DIGITS
    ):
        return None, None, False

    if max_scale is not None and effective_scale > max_scale:
        return None, None, False

    digits_str = "".join(str(d) for d in d_list)
    if e >= 0:
        canonical_str = digits_str + ("0" * e)
    else:
        split_idx = len(digits_str) + e
        if split_idx > 0:
            canonical_str = digits_str[:split_idx] + "." + digits_str[split_idx:]
        else:
            canonical_str = "0." + ("0" * (-split_idx)) + digits_str

    return dec, canonical_str, True


def _is_ambiguous_rpc_error(exc: Exception) -> bool:
    """
    Return True when a PostgREST / transport exception leaves the PostgreSQL RPC
    commit outcome ambiguous (`UNKNOWN`), vs False for deterministic server/client
    rejections (`ERROR`).

    Preserves PostgreSQL `57014` (`statement_timeout` / `query_canceled`) and
    deterministic SQLSTATE / PostgREST 4xx errors as `ERROR`.
    """
    code = getattr(exc, "code", None)
    message = getattr(exc, "message", None)
    code_str = str(code).strip().upper() if code is not None else ""

    if code_str:
        if code_str == "57014":
            return False
        if code_str in _AMBIGUOUS_GATEWAY_CODES:
            return True
        if (
            code_str in ("200", "201", "204")
            and isinstance(message, str)
            and "json could not be generated" in message.lower()
        ):
            return True
        if len(code_str) == 5 and _SQLSTATE_RE.fullmatch(code_str):
            if code_str.startswith("08") or code_str in ("57P01", "57P02", "57P03"):
                return True
            return False
        if code_str.startswith("PGRST"):
            return False
        if code_str.isdigit():
            return False

    if _is_transient_network_error(exc):
        return True

    combined = " ".join(
        str(part)
        for part in (
            exc,
            message,
            getattr(exc, "details", None),
            getattr(exc, "hint", None),
        )
        if part
    ).lower()
    return any(phrase in combined for phrase in _AMBIGUOUS_GATEWAY_PHRASES)


def _is_valid_cancel_token(value: Any) -> bool:
    """Verify a cancel-lease token is a non-empty, whitespace-free string of sufficient length."""
    if not isinstance(value, str):
        return False
    tok = value.strip()
    if len(tok) < 8:
        return False
    return not any(ch.isspace() for ch in tok)


def _is_valid_iso_timestamp(value: Any) -> bool:
    """Verify an RPC TIMESTAMPTZ field is a non-empty, timezone-aware ISO-8601 datetime string."""
    if not isinstance(value, str):
        return False
    raw = value.strip()
    if len(raw) < 19 or ("T" not in raw and "t" not in raw and " " not in raw):
        return False
    normalized = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        dt = datetime.fromisoformat(normalized)
        return dt.tzinfo is not None
    except ValueError:
        return False


def _parse_verify_remaining_sec(value: Any) -> Decimal | None:
    """Parse `remaining_sec` from a JSONB RPC response as a finite positive Decimal."""
    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, Decimal):
            dec = value
        elif isinstance(value, int):
            dec = Decimal(value)
        elif isinstance(value, float):
            if not math.isfinite(value):
                return None
            dec = Decimal(str(value))
        elif isinstance(value, str):
            raw = value.strip()
            if not raw or len(raw) > 128:
                return None
            dec = Decimal(raw)
        else:
            return None
    except (InvalidOperation, ValueError):
        return None

    if not dec.is_finite() or dec <= 0:
        return None
    return dec


def _describe_malformed_rpc_data(data: Any) -> str:
    """
    Return safe structural metadata for an unrecognized RPC response payload
    without serializing raw response contents or potential lease tokens.
    """
    if data is None:
        return "UNRECOGNIZED_RPC_RESPONSE:type=NoneType,shape=null"
    if isinstance(data, list):
        elem_types = (
            ",".join(sorted({type(item).__name__ for item in data[:5]})) or "empty"
        )
        return (
            f"UNRECOGNIZED_RPC_RESPONSE:type=list,len={len(data)},"
            f"elem_types={elem_types}"
        )
    if isinstance(data, dict):
        return f"UNRECOGNIZED_RPC_RESPONSE:type=dict,len={len(data)},shape=empty_or_invalid"
    return f"UNRECOGNIZED_RPC_RESPONSE:type={type(data).__name__},shape=primitive"


def _redact_cancel_token_text(
    text: str, secret_tokens: tuple[str, ...] = ()
) -> str:
    """Redact supplied cancel tokens and recognized token key-value patterns from text."""
    if not text:
        return ""
    sanitized = str(text)
    for secret in secret_tokens:
        if isinstance(secret, str):
            for candidate in (secret, secret.strip()):
                if candidate:
                    sanitized = sanitized.replace(candidate, "[REDACTED]")
    sanitized = _TOKEN_KV_REDACT_RE.sub(r"\1[REDACTED]\3", sanitized)
    return sanitized


def _sanitize_nested_value(
    value: Any, secret_tokens: tuple[str, ...] = ()
) -> Any:
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for k, v in value.items():
            if str(k).strip().lower() in (
                "cancel_token",
                "entry_cancel_token",
                "p_cancel_token",
            ):
                continue
            cleaned[k] = _sanitize_nested_value(v, secret_tokens)
        return cleaned
    if isinstance(value, list):
        return [_sanitize_nested_value(item, secret_tokens) for item in value]
    if isinstance(value, str):
        return _redact_cancel_token_text(value, secret_tokens)
    return value


def _strip_cancel_tokens(
    payload: dict[str, Any], secret_tokens: tuple[str, ...] = ()
) -> dict[str, Any]:
    """Ensure non-claiming / stale / error responses never expose cancel tokens at any depth."""
    for key in list(payload.keys()):
        if str(key).strip().lower() in (
            "cancel_token",
            "entry_cancel_token",
            "p_cancel_token",
        ):
            payload.pop(key, None)
        else:
            payload[key] = _sanitize_nested_value(payload[key], secret_tokens)
    return payload


def _matches_expected_state_triple(
    payload: dict[str, Any], validated: dict[str, Any]
) -> bool:
    """Verify SQL-emitted entry, exit, and normalized OCO states match the requested target."""
    raw_entry = payload.get("current_entry_status")
    raw_exit = payload.get("current_exit_status")
    if not isinstance(raw_entry, str) or not isinstance(raw_exit, str):
        return False
    if "current_oco_state" not in payload:
        return False
    raw_oco = payload.get("current_oco_state")
    if raw_oco is not None and not isinstance(raw_oco, str):
        return False

    ret_entry = raw_entry.strip().upper()
    ret_exit = raw_exit.strip().upper()
    ret_oco = (raw_oco or "").strip().upper()
    exp_oco = (validated["target_oco"] or "").strip().upper()

    return (
        ret_entry == validated["target_entry"]
        and ret_exit == validated["target_exit"]
        and ret_oco == exp_oco
    )


def _validate_phase_a_mutation_inputs(
    oid: str,
    *,
    target_entry_status: str,
    target_exit_status: str,
    target_oco_state: str | None,
    executed_qty: Decimal | int | str | None,
    executed_quote_idr: Decimal | int | str | None,
    entry_fill_price: Decimal | int | str | None,
    entry_fill_time: int | None,
    step_size: Decimal | int | str | None,
    fee_verified: bool,
    exchange_verified_zero_fill: bool,
    exit_reason: str | None,
    raw_entry_order: dict[str, Any] | None,
    raw_exit_detail: dict[str, Any] | None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """
    Validate common Phase A transition/finalize arguments before calling PostgREST RPC.
    Returns `(normalized_fields, error_response)`; exactly one element is non-None.
    """
    if not isinstance(fee_verified, bool) or not isinstance(
        exchange_verified_zero_fill, bool
    ):
        return None, {
            "status": "ERROR",
            "reason": "INVALID_BOOLEAN_ATTESTATION",
            "entry_order_id": oid,
        }

    if fee_verified and exchange_verified_zero_fill:
        return None, {
            "status": "INVALID_STATE",
            "reason": "CONTRADICTORY_ATTESTATIONS",
            "entry_order_id": oid,
        }

    if raw_entry_order is not None and not isinstance(raw_entry_order, dict):
        return None, {
            "status": "ERROR",
            "reason": "INVALID_RAW_ENTRY_ORDER",
            "entry_order_id": oid,
        }
    if raw_exit_detail is not None and not isinstance(raw_exit_detail, dict):
        return None, {
            "status": "ERROR",
            "reason": "INVALID_RAW_EXIT_DETAIL",
            "entry_order_id": oid,
        }
    if exit_reason is not None and not isinstance(exit_reason, str):
        return None, {
            "status": "ERROR",
            "reason": "INVALID_EXIT_REASON",
            "entry_order_id": oid,
        }

    if not isinstance(target_entry_status, str) or not isinstance(
        target_exit_status, str
    ):
        return None, {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }
    if target_oco_state is not None and not isinstance(target_oco_state, str):
        return None, {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    target_entry = target_entry_status.strip().upper()
    target_exit = target_exit_status.strip().upper()
    target_oco = (target_oco_state or "").strip().upper()

    allowed_triple = (
        (
            target_entry == "PARTIALLY_FILLED"
            and target_exit == "OPEN"
            and target_oco == ""
        )
        or (
            target_entry == "FILLED"
            and target_exit == "OPEN"
            and target_oco in ("OCO_NOT_ATTEMPTED", "RECONCILIATION_REQUIRED")
        )
        or (
            target_entry in ("CANCELED", "REJECTED", "EXPIRED")
            and target_exit == target_entry
            and target_oco == ""
        )
        or (
            target_entry == "RECONCILIATION_REQUIRED"
            and target_exit == "OPEN"
            and target_oco == "RECONCILIATION_REQUIRED"
        )
    )
    if not allowed_triple:
        return None, {
            "status": "INVALID_STATE",
            "reason": "DISALLOWED_STATE_COMBINATION",
            "entry_order_id": oid,
            "target_entry_status": target_entry,
            "target_exit_status": target_exit,
            "target_oco_state": target_oco,
        }

    if (
        target_entry in ("PARTIALLY_FILLED", "FILLED")
        and exchange_verified_zero_fill
    ) or (
        target_entry in ("CANCELED", "REJECTED", "EXPIRED") and fee_verified
    ):
        return None, {
            "status": "INVALID_STATE",
            "reason": "CONTRADICTORY_ATTESTATIONS",
            "entry_order_id": oid,
        }

    step_dec, step_str, step_ok = _normalize_phase_a_decimal(
        step_size, allow_zero=False
    )
    if not step_ok or (
        target_entry in ("FILLED", "PARTIALLY_FILLED") and step_dec is None
    ):
        return None, {
            "status": "ERROR",
            "reason": "INVALID_STEP_SIZE",
            "entry_order_id": oid,
        }

    qty_dec, qty_str, qty_ok = _normalize_phase_a_decimal(
        executed_qty, allow_zero=True
    )
    if not qty_ok:
        return None, {
            "status": "ERROR",
            "reason": "INVALID_EXEC_QTY",
            "entry_order_id": oid,
        }

    quote_dec, quote_str, quote_ok = _normalize_phase_a_decimal(
        executed_quote_idr, allow_zero=True
    )
    if not quote_ok:
        return None, {
            "status": "ERROR",
            "reason": "INVALID_EXEC_QUOTE",
            "entry_order_id": oid,
        }

    price_dec, price_str, price_ok = _normalize_phase_a_decimal(
        entry_fill_price,
        allow_zero=False,
        max_scale=10,
        max_exclusive=_MAX_FILL_PRICE_EXCLUSIVE,
    )
    if not price_ok:
        return None, {
            "status": "ERROR",
            "reason": "INVALID_FILL_PRICE",
            "entry_order_id": oid,
        }

    if entry_fill_time is not None:
        if (
            isinstance(entry_fill_time, bool)
            or not isinstance(entry_fill_time, int)
            or entry_fill_time < _PG_BIGINT_MIN
            or entry_fill_time > _PG_BIGINT_MAX
        ):
            return None, {
                "status": "ERROR",
                "reason": "INVALID_FILL_TIME",
                "entry_order_id": oid,
            }
        # SQL contract requires no fill timestamp on zero-fill terminal transitions
        if target_entry in ("CANCELED", "REJECTED", "EXPIRED"):
            return None, {
                "status": "INVALID_STATE",
                "reason": "TERMINAL_ZERO_FILL_BLOCKED",
                "entry_order_id": oid,
            }
        # Reject non-positive timestamps everywhere except the explicit SQL-supported
        # `0 -> NULL` normalization on `FILLED + RECONCILIATION_REQUIRED` (SQL L1439, L2381)
        # and `FILLED + OCO_NOT_ATTEMPTED` (which returns OCO_HANDOFF_UNVERIFIED per SQL L1081).
        if entry_fill_time < 0 or (
            entry_fill_time == 0
            and not (
                target_entry == "FILLED"
                and target_oco in ("OCO_NOT_ATTEMPTED", "RECONCILIATION_REQUIRED")
            )
        ):
            return None, {
                "status": "ERROR",
                "reason": "INVALID_FILL_TIME",
                "entry_order_id": oid,
            }

    if qty_dec is None and quote_dec is not None:
        return None, {
            "status": "INVALID_STATE",
            "reason": "UNPAIRED_QUOTE_WITHOUT_QTY",
            "entry_order_id": oid,
        }
    if qty_dec is None and price_dec is not None:
        return None, {
            "status": "INVALID_STATE",
            "reason": "UNPAIRED_FILL_PRICE_WITHOUT_QTY",
            "entry_order_id": oid,
        }
    if qty_dec is not None and qty_dec <= 0 and price_dec is not None:
        return None, {
            "status": "INVALID_STATE",
            "reason": "FILL_PRICE_REQUIRES_POSITIVE_EXEC_QTY",
            "entry_order_id": oid,
        }
    if (
        qty_dec is not None
        and qty_dec <= 0
        and entry_fill_time is not None
        and entry_fill_time > 0
    ):
        return None, {
            "status": "INVALID_STATE",
            "reason": "FILL_TIME_REQUIRES_POSITIVE_EXEC_QTY",
            "entry_order_id": oid,
        }
    if (qty_dec == 0 and quote_dec is not None and quote_dec > 0) or (
        qty_dec is not None
        and qty_dec > 0
        and quote_dec is not None
        and quote_dec <= 0
    ):
        return None, {
            "status": "INVALID_STATE",
            "reason": "INCOMING_QTY_QUOTE_SIGN_MISMATCH",
            "entry_order_id": oid,
        }

    if target_entry in ("PARTIALLY_FILLED", "FILLED"):
        if (
            qty_dec is None
            or qty_dec <= 0
            or quote_dec is None
            or quote_dec <= 0
            or price_dec is None
        ):
            return None, {
                "status": "INVALID_STATE",
                "reason": "MISSING_PAIRED_FILL_EVIDENCE",
                "entry_order_id": oid,
            }
        if target_entry == "FILLED" and target_oco == "OCO_NOT_ATTEMPTED":
            if (
                fee_verified is not True
                or entry_fill_time is None
                or entry_fill_time <= 0
            ):
                return None, {
                    "status": "INVALID_STATE",
                    "reason": "OCO_HANDOFF_UNVERIFIED",
                    "entry_order_id": oid,
                }
    elif target_entry in ("CANCELED", "REJECTED", "EXPIRED"):
        if (
            (qty_dec is not None and qty_dec != 0)
            or (quote_dec is not None and quote_dec != 0)
            or price_dec is not None
            or entry_fill_time is not None
            or exchange_verified_zero_fill is not True
        ):
            return None, {
                "status": "INVALID_STATE",
                "reason": "TERMINAL_ZERO_FILL_BLOCKED",
                "entry_order_id": oid,
            }

    return {
        "target_entry": target_entry,
        "target_exit": target_exit,
        "target_oco": target_oco if target_oco else None,
        "executed_qty_str": qty_str,
        "executed_quote_str": quote_str,
        "entry_fill_price_str": price_str,
        "entry_fill_time": entry_fill_time,
        "step_size_str": step_str,
        "fee_verified": fee_verified,
        "exchange_verified_zero_fill": exchange_verified_zero_fill,
        "exit_reason": exit_reason,
        "raw_entry_order": raw_entry_order,
        "raw_exit_detail": raw_exit_detail,
    }, None


def transition_tokocrypto_phase_a_entry(
    entry_order_id: str,
    expected_entry_statuses: tuple[str, ...] | list[str],
    target_entry_status: str,
    *,
    target_exit_status: str = "OPEN",
    target_oco_state: str | None = None,
    executed_qty: Decimal | int | str | None = None,
    executed_quote_idr: Decimal | int | str | None = None,
    entry_fill_price: Decimal | int | str | None = None,
    entry_fill_time: int | None = None,
    step_size: Decimal | int | str | None = None,
    fee_verified: bool = False,
    exchange_verified_zero_fill: bool = False,
    exit_reason: str | None = None,
    raw_entry_order: dict[str, Any] | None = None,
    raw_exit_detail: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Atomically advance a Phase A entry order via PostgreSQL RPC
    `public.transition_tokocrypto_phase_a_entry` (owned by `tokocrypto_phase_a_writer`).

    Enforces paired `(executed_qty, executed_quote_idr)` monotonicity, immutable
    `contract-v1` sizing fields, Trade #35 / `SUBMITTING_%` exclusion, and fail-closed
    handling on network/gateway ambiguity (`UNKNOWN` with zero blind retries).
    """
    _assert_safe_write_environment("transition_tokocrypto_phase_a_entry")

    oid = str(entry_order_id or "").strip() if isinstance(entry_order_id, str) else ""
    if not oid:
        return {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": "",
        }
    if oid in _PHASE_A_EXCLUDED_ORDER_IDS:
        return {
            "status": "INVALID_STATE",
            "reason": "EXCLUDED_TRADE",
            "entry_order_id": oid,
        }
    if oid.upper().startswith("SUBMITTING_"):
        return {
            "status": "INVALID_STATE",
            "reason": "UNCONFIRMED_SUBMISSION_PLACEHOLDER",
            "entry_order_id": oid,
        }

    if isinstance(expected_entry_statuses, (str, bytes)) or not isinstance(
        expected_entry_statuses, (list, tuple)
    ):
        return {
            "status": "ERROR",
            "reason": "EMPTY_EXPECTED_STATUSES",
            "entry_order_id": oid,
        }

    normalized_expected: list[str] = []
    for item in expected_entry_statuses:
        if not isinstance(item, str):
            return {
                "status": "ERROR",
                "reason": "INVALID_EXPECTED_STATUSES",
                "entry_order_id": oid,
            }
        normalized_expected.append(item.strip().upper())

    if not normalized_expected:
        return {
            "status": "ERROR",
            "reason": "EMPTY_EXPECTED_STATUSES",
            "entry_order_id": oid,
        }

    validated, err_resp = _validate_phase_a_mutation_inputs(
        oid,
        target_entry_status=target_entry_status,
        target_exit_status=target_exit_status,
        target_oco_state=target_oco_state,
        executed_qty=executed_qty,
        executed_quote_idr=executed_quote_idr,
        entry_fill_price=entry_fill_price,
        entry_fill_time=entry_fill_time,
        step_size=step_size,
        fee_verified=fee_verified,
        exchange_verified_zero_fill=exchange_verified_zero_fill,
        exit_reason=exit_reason,
        raw_entry_order=raw_entry_order,
        raw_exit_detail=raw_exit_detail,
    )
    if err_resp is not None or validated is None:
        return err_resp or {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    params = {
        "p_entry_order_id": oid,
        "p_expected_entry_statuses": normalized_expected,
        "p_target_entry_status": validated["target_entry"],
        "p_target_exit_status": validated["target_exit"],
        "p_target_oco_state": validated["target_oco"],
        "p_executed_qty": validated["executed_qty_str"],
        "p_executed_quote_idr": validated["executed_quote_str"],
        "p_entry_fill_price": validated["entry_fill_price_str"],
        "p_entry_fill_time": validated["entry_fill_time"],
        "p_step_size": validated["step_size_str"],
        "p_fee_verified": validated["fee_verified"],
        "p_exchange_verified_zero_fill": validated["exchange_verified_zero_fill"],
        "p_exit_reason": validated["exit_reason"],
        "p_raw_entry_order": validated["raw_entry_order"],
        "p_raw_exit_detail": validated["raw_exit_detail"],
    }

    try:
        res = get_client().rpc("transition_tokocrypto_phase_a_entry", params).execute()
    except RuntimeError:
        raise
    except Exception as exc:
        status = "UNKNOWN" if _is_ambiguous_rpc_error(exc) else "ERROR"
        safe_err = _redact_cancel_token_text(str(exc))
        print(f"⚠️ transition_tokocrypto_phase_a_entry({oid}) {status}: {safe_err}")
        return {"status": status, "reason": safe_err, "entry_order_id": oid}

    raw_data = getattr(res, "data", None)
    payload = _extract_rpc_dict(raw_data)
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": _describe_malformed_rpc_data(raw_data),
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_PHASE_A_TRANSITION_STATUSES:
        return {
            **_strip_cancel_tokens(payload),
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_PHASE_A_TRANSITION_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status in ("UPDATED", "ALREADY_APPLIED", "RECONCILIATION_EVIDENCE_UPDATED"):
        raw_ret_oid = payload.get("entry_order_id")
        ret_oid = raw_ret_oid.strip() if isinstance(raw_ret_oid, str) else ""
        if ret_oid != oid:
            return {
                "status": "UNKNOWN",
                "reason": "TRANSITION_RESPONSE_ORDER_MISMATCH",
                "entry_order_id": oid,
            }
        if status in ("UPDATED", "ALREADY_APPLIED"):
            if not _matches_expected_state_triple(payload, validated):
                return {
                    "status": "UNKNOWN",
                    "reason": "TRANSITION_RESPONSE_STATE_MISMATCH",
                    "entry_order_id": oid,
                }
        elif status == "RECONCILIATION_EVIDENCE_UPDATED":
            if (
                validated["target_entry"] != "RECONCILIATION_REQUIRED"
                or validated["target_exit"] != "OPEN"
                or (validated["target_oco"] or "") != "RECONCILIATION_REQUIRED"
            ):
                return {
                    "status": "UNKNOWN",
                    "reason": "TRANSITION_RESPONSE_STATE_MISMATCH",
                    "entry_order_id": oid,
                }

    _strip_cancel_tokens(payload)
    payload["status"] = status
    return payload


def claim_tokocrypto_stale_entry_cancel(
    entry_order_id: str,
    owner: str,
    *,
    lease_ttl_sec: int = 60,
) -> dict[str, Any]:
    """
    Atomically acquire an exclusive Phase A cancel lease (`ENTRY_CANCEL_PENDING`)
    via PostgreSQL RPC `public.claim_tokocrypto_stale_entry_cancel`.

    `cancel_token` is minted server-side in PostgreSQL (`gen_random_uuid()`) and is
    returned ONLY when `status == 'CLAIMED'`. Never exposes active tokens on `ALREADY_CLAIMED`.
    """
    _assert_safe_write_environment("claim_tokocrypto_stale_entry_cancel")

    oid = str(entry_order_id or "").strip() if isinstance(entry_order_id, str) else ""
    owner_str = str(owner or "").strip() if isinstance(owner, str) else ""
    if not oid or not owner_str:
        return {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    if (
        isinstance(lease_ttl_sec, bool)
        or not isinstance(lease_ttl_sec, int)
        or lease_ttl_sec < 1
        or lease_ttl_sec > 300
    ):
        return {
            "status": "ERROR",
            "reason": "INVALID_TTL",
            "entry_order_id": oid,
        }

    if oid in _PHASE_A_EXCLUDED_ORDER_IDS:
        return {
            "status": "INVALID_STATE",
            "reason": "EXCLUDED_TRADE",
            "entry_order_id": oid,
        }
    if oid.upper().startswith("SUBMITTING_"):
        return {
            "status": "INVALID_STATE",
            "reason": "UNCONFIRMED_SUBMISSION_PLACEHOLDER",
            "entry_order_id": oid,
        }

    params = {
        "p_entry_order_id": oid,
        "p_owner": owner_str,
        "p_lease_ttl_sec": lease_ttl_sec,
    }

    try:
        res = (
            get_client().rpc("claim_tokocrypto_stale_entry_cancel", params).execute()
        )
    except RuntimeError:
        raise
    except Exception as exc:
        status = "UNKNOWN" if _is_ambiguous_rpc_error(exc) else "ERROR"
        safe_err = _redact_cancel_token_text(str(exc))
        print(f"⚠️ claim_tokocrypto_stale_entry_cancel({oid}) {status}: {safe_err}")
        return {"status": status, "reason": safe_err, "entry_order_id": oid}

    raw_data = getattr(res, "data", None)
    payload = _extract_rpc_dict(raw_data)
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": _describe_malformed_rpc_data(raw_data),
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_PHASE_A_CANCEL_CLAIM_STATUSES:
        return {
            **_strip_cancel_tokens(payload),
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_CANCEL_CLAIM_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status == "CLAIMED":
        raw_ret_oid = payload.get("entry_order_id")
        raw_ret_entry = payload.get("current_entry_status")
        raw_ret_owner = payload.get("owner")
        ret_oid = raw_ret_oid.strip() if isinstance(raw_ret_oid, str) else ""
        ret_entry = (
            raw_ret_entry.strip().upper() if isinstance(raw_ret_entry, str) else ""
        )
        ret_owner = raw_ret_owner.strip() if isinstance(raw_ret_owner, str) else ""
        ret_token = payload.get("cancel_token")
        if (
            ret_oid != oid
            or ret_entry != "ENTRY_CANCEL_PENDING"
            or ret_owner != owner_str
            or not _is_valid_iso_timestamp(payload.get("expires_at"))
            or not _is_valid_cancel_token(ret_token)
        ):
            return {
                "status": "UNKNOWN",
                "reason": "CANCEL_CLAIM_RESPONSE_MISMATCH",
                "entry_order_id": oid,
            }
        payload["cancel_token"] = ret_token.strip()
        payload.pop("entry_cancel_token", None)
    else:
        _strip_cancel_tokens(payload)

    payload["status"] = status
    return payload


def verify_tokocrypto_stale_entry_cancel(
    entry_order_id: str,
    cancel_token: str,
    *,
    min_remaining_sec: int = 15,
) -> dict[str, Any]:
    """
    Verify an active Phase A `ENTRY_CANCEL_PENDING` lease immediately prior to
    calling exchange cancel via PostgreSQL RPC `public.verify_tokocrypto_stale_entry_cancel`.

    Note: Deliberately rejects `SUBMITTING_%` placeholders and Trade #35 IDs (`926294631` /
    `884072419`) client-side (`INVALID_STATE`) without a DB round-trip because placeholders
    and excluded trades can never hold a valid `ENTRY_CANCEL_PENDING` lease.
    """
    _assert_safe_write_environment("verify_tokocrypto_stale_entry_cancel")

    oid = str(entry_order_id or "").strip() if isinstance(entry_order_id, str) else ""
    token = str(cancel_token or "").strip() if isinstance(cancel_token, str) else ""
    if not oid or not token:
        return {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    if (
        isinstance(min_remaining_sec, bool)
        or not isinstance(min_remaining_sec, int)
        or min_remaining_sec < 1
        or min_remaining_sec > 240
    ):
        return {
            "status": "ERROR",
            "reason": "INVALID_MIN_REMAINING_SEC",
            "entry_order_id": oid,
        }

    if oid in _PHASE_A_EXCLUDED_ORDER_IDS:
        return {
            "status": "INVALID_STATE",
            "reason": "EXCLUDED_TRADE",
            "entry_order_id": oid,
        }
    if oid.upper().startswith("SUBMITTING_"):
        return {
            "status": "INVALID_STATE",
            "reason": "UNCONFIRMED_SUBMISSION_PLACEHOLDER",
            "entry_order_id": oid,
        }

    params = {
        "p_entry_order_id": oid,
        "p_cancel_token": token,
        "p_min_remaining_sec": min_remaining_sec,
    }
    secrets = (cancel_token, token)

    try:
        res = (
            get_client().rpc("verify_tokocrypto_stale_entry_cancel", params).execute()
        )
    except RuntimeError:
        raise
    except Exception as exc:
        status = "UNKNOWN" if _is_ambiguous_rpc_error(exc) else "ERROR"
        safe_err = _redact_cancel_token_text(str(exc), secrets)
        print(f"⚠️ verify_tokocrypto_stale_entry_cancel({oid}) {status}: {safe_err}")
        return {"status": status, "reason": safe_err, "entry_order_id": oid}

    raw_data = getattr(res, "data", None)
    payload = _extract_rpc_dict(raw_data)
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": _describe_malformed_rpc_data(raw_data),
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_PHASE_A_CANCEL_VERIFY_STATUSES:
        return {
            **_strip_cancel_tokens(payload, secrets),
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_CANCEL_VERIFY_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status == "VALID":
        raw_ret_oid = payload.get("entry_order_id")
        ret_oid = raw_ret_oid.strip() if isinstance(raw_ret_oid, str) else ""
        rem_dec = _parse_verify_remaining_sec(payload.get("remaining_sec"))
        if (
            ret_oid != oid
            or payload.get("valid") is not True
            or not _is_valid_iso_timestamp(payload.get("expires_at"))
            or rem_dec is None
            or rem_dec < Decimal(min_remaining_sec)
        ):
            return {
                "status": "UNKNOWN",
                "reason": "CANCEL_VERIFY_RESPONSE_MISMATCH",
                "entry_order_id": oid,
            }

    _strip_cancel_tokens(payload, secrets)
    payload["status"] = status
    return payload


def reclaim_tokocrypto_stale_entry_cancel(
    entry_order_id: str,
    new_owner: str,
    *,
    new_lease_ttl_sec: int = 60,
) -> dict[str, Any]:
    """
    Atomically rotate `entry_cancel_token` on an expired `ENTRY_CANCEL_PENDING`
    lease via PostgreSQL RPC `public.reclaim_tokocrypto_stale_entry_cancel`.

    Never exposes the existing owner's token when `status == 'LEASE_ACTIVE'`.
    Deliberately rejects `SUBMITTING_%` placeholders and Trade #35 IDs (`926294631` /
    `884072419`) client-side (`INVALID_STATE`) without a DB round-trip.
    """
    _assert_safe_write_environment("reclaim_tokocrypto_stale_entry_cancel")

    oid = str(entry_order_id or "").strip() if isinstance(entry_order_id, str) else ""
    owner_str = str(new_owner or "").strip() if isinstance(new_owner, str) else ""
    if not oid or not owner_str:
        return {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    if (
        isinstance(new_lease_ttl_sec, bool)
        or not isinstance(new_lease_ttl_sec, int)
        or new_lease_ttl_sec < 1
        or new_lease_ttl_sec > 300
    ):
        return {
            "status": "ERROR",
            "reason": "INVALID_TTL",
            "entry_order_id": oid,
        }

    if oid in _PHASE_A_EXCLUDED_ORDER_IDS:
        return {
            "status": "INVALID_STATE",
            "reason": "EXCLUDED_TRADE",
            "entry_order_id": oid,
        }
    if oid.upper().startswith("SUBMITTING_"):
        return {
            "status": "INVALID_STATE",
            "reason": "UNCONFIRMED_SUBMISSION_PLACEHOLDER",
            "entry_order_id": oid,
        }

    params = {
        "p_entry_order_id": oid,
        "p_new_owner": owner_str,
        "p_new_lease_ttl_sec": new_lease_ttl_sec,
    }

    try:
        res = (
            get_client()
            .rpc("reclaim_tokocrypto_stale_entry_cancel", params)
            .execute()
        )
    except RuntimeError:
        raise
    except Exception as exc:
        status = "UNKNOWN" if _is_ambiguous_rpc_error(exc) else "ERROR"
        safe_err = _redact_cancel_token_text(str(exc))
        print(f"⚠️ reclaim_tokocrypto_stale_entry_cancel({oid}) {status}: {safe_err}")
        return {"status": status, "reason": safe_err, "entry_order_id": oid}

    raw_data = getattr(res, "data", None)
    payload = _extract_rpc_dict(raw_data)
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": _describe_malformed_rpc_data(raw_data),
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_PHASE_A_CANCEL_RECLAIM_STATUSES:
        return {
            **_strip_cancel_tokens(payload),
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_CANCEL_RECLAIM_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status == "RECLAIMED":
        raw_ret_oid = payload.get("entry_order_id")
        raw_ret_owner = payload.get("owner")
        raw_reclaim_count = payload.get("reclaim_count")
        ret_oid = raw_ret_oid.strip() if isinstance(raw_ret_oid, str) else ""
        ret_owner = raw_ret_owner.strip() if isinstance(raw_ret_owner, str) else ""
        ret_token = payload.get("cancel_token")
        valid_reclaim_count = (
            not isinstance(raw_reclaim_count, bool)
            and isinstance(raw_reclaim_count, int)
            and raw_reclaim_count >= 1
        )
        if (
            ret_oid != oid
            or ret_owner != owner_str
            or not _is_valid_iso_timestamp(payload.get("expires_at"))
            or not valid_reclaim_count
            or not _is_valid_cancel_token(ret_token)
        ):
            return {
                "status": "UNKNOWN",
                "reason": "CANCEL_RECLAIM_RESPONSE_MISMATCH",
                "entry_order_id": oid,
            }
        payload["cancel_token"] = ret_token.strip()
        payload.pop("entry_cancel_token", None)
    else:
        _strip_cancel_tokens(payload)

    payload["status"] = status
    return payload


def finalize_tokocrypto_stale_entry_cancel(
    entry_order_id: str,
    cancel_token: str,
    target_entry_status: str,
    *,
    target_exit_status: str = "OPEN",
    target_oco_state: str | None = None,
    executed_qty: Decimal | int | str | None = None,
    executed_quote_idr: Decimal | int | str | None = None,
    entry_fill_price: Decimal | int | str | None = None,
    entry_fill_time: int | None = None,
    step_size: Decimal | int | str | None = None,
    fee_verified: bool = False,
    exchange_verified_zero_fill: bool = False,
    exit_reason: str | None = None,
    raw_entry_order: dict[str, Any] | None = None,
    raw_exit_detail: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Token-fenced finalization of an `ENTRY_CANCEL_PENDING` lease via PostgreSQL RPC
    `public.finalize_tokocrypto_stale_entry_cancel` (owned by `tokocrypto_phase_a_writer`).

    Rejects stale tokens (`STALE_OWNER` with zero DB mutation), forbids reverting to `NEW`,
    and enforces paired `(executed_qty, executed_quote_idr)` monotonicity. Deliberately
    rejects `SUBMITTING_%` placeholders and Trade #35 IDs (`926294631` / `884072419`)
    client-side (`INVALID_STATE`) without a DB round-trip.
    """
    _assert_safe_write_environment("finalize_tokocrypto_stale_entry_cancel")

    oid = str(entry_order_id or "").strip() if isinstance(entry_order_id, str) else ""
    token = str(cancel_token or "").strip() if isinstance(cancel_token, str) else ""
    if not oid or not token:
        return {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    if oid in _PHASE_A_EXCLUDED_ORDER_IDS:
        return {
            "status": "INVALID_STATE",
            "reason": "EXCLUDED_TRADE",
            "entry_order_id": oid,
        }
    if oid.upper().startswith("SUBMITTING_"):
        return {
            "status": "INVALID_STATE",
            "reason": "UNCONFIRMED_SUBMISSION_PLACEHOLDER",
            "entry_order_id": oid,
        }

    validated, err_resp = _validate_phase_a_mutation_inputs(
        oid,
        target_entry_status=target_entry_status,
        target_exit_status=target_exit_status,
        target_oco_state=target_oco_state,
        executed_qty=executed_qty,
        executed_quote_idr=executed_quote_idr,
        entry_fill_price=entry_fill_price,
        entry_fill_time=entry_fill_time,
        step_size=step_size,
        fee_verified=fee_verified,
        exchange_verified_zero_fill=exchange_verified_zero_fill,
        exit_reason=exit_reason,
        raw_entry_order=raw_entry_order,
        raw_exit_detail=raw_exit_detail,
    )
    if err_resp is not None or validated is None:
        return err_resp or {
            "status": "ERROR",
            "reason": "INVALID_ARGUMENTS",
            "entry_order_id": oid,
        }

    params = {
        "p_entry_order_id": oid,
        "p_cancel_token": token,
        "p_target_entry_status": validated["target_entry"],
        "p_target_exit_status": validated["target_exit"],
        "p_target_oco_state": validated["target_oco"],
        "p_executed_qty": validated["executed_qty_str"],
        "p_executed_quote_idr": validated["executed_quote_str"],
        "p_entry_fill_price": validated["entry_fill_price_str"],
        "p_entry_fill_time": validated["entry_fill_time"],
        "p_step_size": validated["step_size_str"],
        "p_fee_verified": validated["fee_verified"],
        "p_exchange_verified_zero_fill": validated["exchange_verified_zero_fill"],
        "p_exit_reason": validated["exit_reason"],
        "p_raw_entry_order": validated["raw_entry_order"],
        "p_raw_exit_detail": validated["raw_exit_detail"],
    }
    secrets = (cancel_token, token)

    try:
        res = (
            get_client()
            .rpc("finalize_tokocrypto_stale_entry_cancel", params)
            .execute()
        )
    except RuntimeError:
        raise
    except Exception as exc:
        status = "UNKNOWN" if _is_ambiguous_rpc_error(exc) else "ERROR"
        safe_err = _redact_cancel_token_text(str(exc), secrets)
        print(f"⚠️ finalize_tokocrypto_stale_entry_cancel({oid}) {status}: {safe_err}")
        return {"status": status, "reason": safe_err, "entry_order_id": oid}

    raw_data = getattr(res, "data", None)
    payload = _extract_rpc_dict(raw_data)
    if not payload:
        return {
            "status": "UNKNOWN",
            "reason": _describe_malformed_rpc_data(raw_data),
            "entry_order_id": oid,
        }

    status = str(payload.get("status") or "").strip().upper()
    if status not in _VALID_PHASE_A_CANCEL_FINALIZE_STATUSES:
        return {
            **_strip_cancel_tokens(payload, secrets),
            "status": "UNKNOWN",
            "reason": f"UNRECOGNIZED_CANCEL_FINALIZE_STATUS:{status or 'EMPTY'}",
            "entry_order_id": oid,
        }

    if status == "FINALIZED":
        raw_ret_oid = payload.get("entry_order_id")
        ret_oid = raw_ret_oid.strip() if isinstance(raw_ret_oid, str) else ""
        if ret_oid != oid or not _matches_expected_state_triple(payload, validated):
            return {
                "status": "UNKNOWN",
                "reason": "CANCEL_FINALIZE_RESPONSE_MISMATCH",
                "entry_order_id": oid,
            }

    _strip_cancel_tokens(payload, secrets)
    payload["status"] = status
    return payload
