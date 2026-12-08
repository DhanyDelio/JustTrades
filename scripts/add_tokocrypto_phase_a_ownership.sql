-- Migration: Phase A Ownership, Lease Fencing & Quantity Contract (V3.5.6 Stage 1)
-- Target Table: public."Toko_Crypto_Spot"
--
-- Purpose:
--   1. Establish explicit, database-enforced Phase A ownership and lease fencing
--      for stale-entry cancellation (ENTRY_CANCEL_PENDING) using row-persisted TTL
--      and post-lock clock_timestamp() expiry evaluation.
--   2. Establish the V3.5.6 quantity and provenance contract:
--        - Immutable entry_qty (original submitted order quantity) for contract-v1 rows.
--        - Monotonic, atomically paired (entry_executed_qty, entry_executed_quote_idr)
--          stored in unconstrained exact NUMERIC columns.
--        - Explicit quantity_contract_version marker (NULL = legacy row, 1 = contract-v1).
--          Legacy rows are never automatically upgraded to contract-v1.
--   3. Fence all Phase A state transitions against Stage 2 OCO claims/legs, active
--      cancel leases, regressive quantity/quote snapshots, and excluded Trade #35
--      (VIRTUAL_IDR, entry_order_id = '926294631').
--
-- Prerequisite Migration Ordering:
--   1. scripts/migrate_trades_tokocrypto.sql
--   2. scripts/reconcile_tokocrypto_table_name.sql
--   3. scripts/add_oco_placement_attempts.sql
--   4. scripts/add_tokocrypto_atomic_oco_claim.sql
--   5. scripts/add_tokocrypto_phase_a_ownership.sql (this file)
--
-- Rollback Considerations:
--   - Trigger, policies, and functions can be dropped without rewriting historical trade data:
--       DROP TRIGGER IF EXISTS trg_toko_spot_phase_a_immutability ON public."Toko_Crypto_Spot";
--       DROP FUNCTION IF EXISTS public.enforce_tokocrypto_phase_a_ownership_immutability();
--       DROP FUNCTION IF EXISTS public.finalize_tokocrypto_stale_entry_cancel(TEXT, TEXT, TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB);
--       DROP FUNCTION IF EXISTS public.reclaim_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT);
--       DROP FUNCTION IF EXISTS public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT);
--       DROP FUNCTION IF EXISTS public.claim_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT);
--       DROP FUNCTION IF EXISTS public.transition_tokocrypto_phase_a_entry(TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB);
--       DROP POLICY IF EXISTS tokocrypto_phase_a_writer_select ON public."Toko_Crypto_Spot";
--       DROP POLICY IF EXISTS tokocrypto_phase_a_writer_update ON public."Toko_Crypto_Spot";
--       REVOKE ALL ON TABLE public."Toko_Crypto_Spot" FROM tokocrypto_phase_a_writer;
--       REVOKE ALL ON SCHEMA public FROM tokocrypto_phase_a_writer;
--       DROP ROLE IF EXISTS tokocrypto_phase_a_writer;
--   - Constraints and indexes can be dropped idempotently:
--       DROP INDEX IF EXISTS public.idx_toko_spot_entry_cancel_pending;
--       DROP INDEX IF EXISTS public.idx_toko_spot_entry_cancel_token_unique;
--       DROP INDEX IF EXISTS public.idx_toko_spot_oco_claim_token_unique;
--       ALTER TABLE public."Toko_Crypto_Spot"
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_contract_v1_qualification,
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_executed_pair_integrity,
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_cancel_lease_coherence,
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_quantity_contract_version_valid,
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_executed_quote_valid,
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_executed_qty_valid,
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_cancel_ttl_bounds,
--           DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_cancel_reclaim_nonneg;

BEGIN;

-- ---------------------------------------------------------------------------
-- 1. Preflight Prerequisite, Writer Membership & Function ACL Verification
--    (Fail Closed if Run Out of Order or Against Unexpected Security State)
-- ---------------------------------------------------------------------------
DO $$
DECLARE
    v_missing_col          TEXT;
    v_canon_tbl_oid        OID := to_regclass('public."Toko_Crypto_Spot"');
    v_legacy_tbl_oid       OID := to_regclass('public.trades_tokocrypto');
    v_legacy_idx_oid       OID;
    v_canon_idx_oid        OID;
    v_legacy_idx_ok        BOOLEAN := FALSE;
    v_legacy_repl          BOOLEAN := FALSE;
    v_canon_idx_ok         BOOLEAN := FALSE;
    v_legacy_deps          BOOLEAN := FALSE;
    v_service_role_oid     OID := pg_catalog.to_regrole('service_role');
    v_anon_role_oid        OID := pg_catalog.to_regrole('anon');
    v_auth_role_oid        OID := pg_catalog.to_regrole('authenticated');
    v_cur_role_oid         OID := pg_catalog.to_regrole(current_user);
    v_is_cur_super         BOOLEAN := FALSE;
    v_schema_owner         OID;
    v_tbl_owner            OID;
    v_db_owner             OID;
    v_writer_oid           OID;
    v_rolsuper             BOOLEAN;
    v_rolinherit           BOOLEAN;
    v_rolcreaterole        BOOLEAN;
    v_rolcreatedb          BOOLEAN;
    v_rolcanlogin          BOOLEAN;
    v_rolbypassrls         BOOLEAN;
    v_bad_member_detail    TEXT;
    v_bad_acl_detail       TEXT;
    v_has_writer_owned_fn  BOOLEAN := FALSE;
BEGIN
    IF v_legacy_tbl_oid IS NOT NULL AND v_canon_tbl_oid IS NOT NULL THEN
        RAISE EXCEPTION 'PREFLIGHT_FAILED: Both public.trades_tokocrypto and public."Toko_Crypto_Spot" exist. Run scripts/reconcile_tokocrypto_table_name.sql after resolving table conflict.';
    END IF;

    IF v_canon_tbl_oid IS NULL THEN
        RAISE EXCEPTION 'PREFLIGHT_FAILED: Table public."Toko_Crypto_Spot" does not exist. Run base, reconciliation, and Stage 2 migrations first.';
    END IF;

    IF v_service_role_oid IS NULL OR v_anon_role_oid IS NULL OR v_auth_role_oid IS NULL THEN
        RAISE EXCEPTION 'PREFLIGHT_FAILED: Required runtime roles (service_role, anon, authenticated) must exist before Phase A migration.';
    END IF;

    SELECT req.col_name
      INTO v_missing_col
      FROM unnest(ARRAY[
          'id', 'symbol', 'entry_order_id', 'entry_status', 'entry_price',
          'entry_fill_price', 'entry_fill_time', 'entry_qty', 'entry_notional_idr',
          'b_order_list_id', 'tp_order_id', 'sl_order_id', 'oco_state',
          'oco_placement_attempts', 'oco_claim_token', 'oco_claimed_at', 'oco_claim_owner',
          'exit_status', 'exit_reason', 'raw_entry_order', 'raw_exit_detail', 'updated_at'
      ]) AS req(col_name)
     WHERE NOT EXISTS (
         SELECT 1
           FROM information_schema.columns c
          WHERE c.table_schema = 'public'
            AND c.table_name = 'Toko_Crypto_Spot'
            AND c.column_name = req.col_name
     )
     LIMIT 1;

    IF v_missing_col IS NOT NULL THEN
        RAISE EXCEPTION 'PREFLIGHT_FAILED: Required prerequisite column "%" is missing on public."Toko_Crypto_Spot".', v_missing_col;
    END IF;

    -- Reconcile duplicate unique index on (entry_order_id) if both exist from prior migrations
    v_legacy_idx_oid := to_regclass('public.idx_toko_entry_order');
    v_canon_idx_oid  := to_regclass('public.idx_toko_spot_entry_order_unique');

    IF v_legacy_idx_oid IS NOT NULL AND v_canon_idx_oid IS NOT NULL THEN
        SELECT (
            i.indrelid = v_canon_tbl_oid
            AND i.indisunique IS TRUE
            AND i.indisprimary IS FALSE
            AND i.indisvalid IS TRUE
            AND i.indisready IS TRUE
            AND i.indpred IS NULL
            AND i.indexprs IS NULL
            AND i.indnatts = 1
            AND i.indnkeyatts = 1
            AND am.amname = 'btree'
            AND a.attname = 'entry_order_id'
            AND NOT a.attisdropped
        ),
        COALESCE(i.indisreplident, FALSE)
          INTO v_legacy_idx_ok, v_legacy_repl
          FROM pg_catalog.pg_index i
          JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
          JOIN pg_catalog.pg_am am ON am.oid = c.relam
          JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
         WHERE i.indexrelid = v_legacy_idx_oid;

        SELECT (
            i.indrelid = v_canon_tbl_oid
            AND i.indisunique IS TRUE
            AND i.indisprimary IS FALSE
            AND i.indisvalid IS TRUE
            AND i.indisready IS TRUE
            AND i.indpred IS NULL
            AND i.indexprs IS NULL
            AND i.indnatts = 1
            AND i.indnkeyatts = 1
            AND am.amname = 'btree'
            AND a.attname = 'entry_order_id'
            AND NOT a.attisdropped
        )
          INTO v_canon_idx_ok
          FROM pg_catalog.pg_index i
          JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
          JOIN pg_catalog.pg_am am ON am.oid = c.relam
          JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
         WHERE i.indexrelid = v_canon_idx_oid;

        -- Check pg_constraint.conindid AND pg_depend (including extension 'e' and partition 'P'/'S' dependencies)
        SELECT (
            EXISTS (
                SELECT 1 FROM pg_catalog.pg_constraint con WHERE con.conindid = v_legacy_idx_oid
            )
            OR EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_depend dep
                 WHERE dep.refobjid = v_legacy_idx_oid
                   AND dep.refclassid = 'pg_catalog.pg_class'::regclass
                   AND dep.deptype IN ('n', 'a', 'i', 'e', 'P', 'S')
                   AND dep.objid <> v_legacy_idx_oid
            )
            OR EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_depend dep
                 WHERE dep.objid = v_legacy_idx_oid
                   AND dep.classid = 'pg_catalog.pg_class'::regclass
                   AND dep.deptype IN ('i', 'e', 'P', 'S')
            )
        ) INTO v_legacy_deps;

        IF COALESCE(v_legacy_repl, FALSE) IS TRUE THEN
            RAISE EXCEPTION 'PREFLIGHT_FAILED: public.idx_toko_entry_order is currently used as REPLICA IDENTITY (indisreplident=true); refusing to drop to prevent silent REPLICA IDENTITY reset.';
        END IF;

        IF COALESCE(v_legacy_idx_ok, FALSE) IS TRUE
           AND COALESCE(v_canon_idx_ok, FALSE) IS TRUE
           AND NOT v_legacy_deps THEN
            DROP INDEX public.idx_toko_entry_order;
        ELSE
            RAISE EXCEPTION 'PREFLIGHT_FAILED: Duplicate entry_order_id indexes detected (idx_toko_entry_order, idx_toko_spot_entry_order_unique) with non-equivalent, extension-owned, or constraint-bound state.';
        END IF;
    END IF;

    -- Resolve administrative owners for minimal writer-membership allowlist verification
    SELECT r.rolsuper INTO v_is_cur_super FROM pg_catalog.pg_roles r WHERE r.oid = v_cur_role_oid;
    SELECT n.nspowner INTO v_schema_owner FROM pg_catalog.pg_namespace n WHERE n.nspname = 'public';
    SELECT c.relowner INTO v_tbl_owner FROM pg_catalog.pg_class c WHERE c.oid = v_canon_tbl_oid;
    SELECT d.datdba INTO v_db_owner FROM pg_catalog.pg_database d WHERE d.datname = current_database();

    -- Validate pre-existing tokocrypto_phase_a_writer role attributes and complete direct +
    -- transitive membership graph BEFORE any DDL or temporary migration grant is issued.
    -- Never silently strip pre-existing memberships; fail closed on any unexpected state.
    SELECT r.oid, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, r.rolcanlogin, r.rolbypassrls
      INTO v_writer_oid, v_rolsuper, v_rolinherit, v_rolcreaterole, v_rolcreatedb, v_rolcanlogin, v_rolbypassrls
      FROM pg_catalog.pg_roles r
     WHERE r.rolname = 'tokocrypto_phase_a_writer';

    IF v_writer_oid IS NOT NULL THEN
        IF v_rolsuper IS TRUE
           OR v_rolinherit IS TRUE
           OR v_rolcreaterole IS TRUE
           OR v_rolcreatedb IS TRUE
           OR v_rolcanlogin IS TRUE
           OR v_rolbypassrls IS TRUE THEN
            RAISE EXCEPTION
                'PHASE_A_WRITER_ROLE_INVALID: Role tokocrypto_phase_a_writer has forbidden attributes (super=%, inherit=%, createrole=%, createdb=%, login=%, bypassrls=%). Refusing silent repair.',
                v_rolsuper, v_rolinherit, v_rolcreaterole, v_rolcreatedb, v_rolcanlogin, v_rolbypassrls;
        END IF;

        IF v_schema_owner = v_writer_oid OR v_tbl_owner = v_writer_oid OR v_db_owner = v_writer_oid THEN
            RAISE EXCEPTION 'PHASE_A_WRITER_ROLE_INVALID: Role tokocrypto_phase_a_writer must never own database, schema public, or public."Toko_Crypto_Spot".';
        END IF;

        WITH RECURSIVE writer_member_graph AS (
            SELECT
                1 AS depth,
                am.roleid,
                am.member,
                am.grantor,
                am.admin_option,
                am.inherit_option,
                am.set_option,
                ARRAY[am.roleid, am.member] AS role_path
              FROM pg_catalog.pg_auth_members am
             WHERE am.roleid = v_writer_oid

            UNION ALL

            SELECT
                g.depth + 1 AS depth,
                am.roleid,
                am.member,
                am.grantor,
                am.admin_option,
                am.inherit_option,
                am.set_option,
                g.role_path || am.member
              FROM writer_member_graph g
              JOIN pg_catalog.pg_auth_members am ON am.roleid = g.member
             WHERE NOT (am.member = ANY(g.role_path))
        )
        SELECT pg_catalog.format(
                   'depth=%s role=%s member=%s (super=%s, createrole=%s, login=%s) grantor=%s admin=%s inherit=%s set=%s',
                   g.depth,
                   pg_catalog.pg_get_userbyid(g.roleid),
                   m.rolname,
                   m.rolsuper,
                   m.rolcreaterole,
                   m.rolcanlogin,
                   pg_catalog.pg_get_userbyid(g.grantor),
                   g.admin_option,
                   g.inherit_option,
                   g.set_option
               )
          INTO v_bad_member_detail
          FROM writer_member_graph g
          JOIN pg_catalog.pg_roles m ON m.oid = g.member
         WHERE NOT COALESCE((
             (
                 -- Minimal allowlist for direct membership at rest (depth = 1):
                 -- ONLY a non-superuser CREATEROLE migration administrator owning the
                 -- database, schema public, canonical table, or executing the migration
                 -- may hold the PostgreSQL 16+ bootstrap ADMIN OPTION row, and ONLY with
                 -- inherit_option = FALSE and set_option = FALSE.
                 g.depth = 1
                 AND m.rolsuper IS FALSE
                 AND m.rolcreaterole IS TRUE
                 AND (
                     m.oid = v_cur_role_oid
                     OR m.oid = v_schema_owner
                     OR m.oid = v_tbl_owner
                     OR m.oid = v_db_owner
                 )
                 AND m.rolname NOT IN (
                     'service_role', 'anon', 'authenticated',
                     'authenticator', 'pgrst_authenticator', 'public_reader'
                 )
                 AND g.admin_option IS TRUE
                 AND g.inherit_option IS FALSE
                 AND g.set_option IS FALSE
             )
             OR (
                 -- Transitive closure (depth >= 2):
                 -- Zero non-superuser login/runtime roles may hold membership in any role
                 -- that administers tokocrypto_phase_a_writer.
                 g.depth >= 2
                 AND m.rolsuper IS TRUE
             )
         ), FALSE)
         ORDER BY g.depth, m.rolname
         LIMIT 1;

        IF v_bad_member_detail IS NOT NULL THEN
            RAISE EXCEPTION
                'PHASE_A_WRITER_MEMBERSHIP_VIOLATION: Unexpected pre-existing direct or transitive membership on tokocrypto_phase_a_writer (%). Refusing silent removal.',
                v_bad_member_detail;
        END IF;
    END IF;

    -- Validate complete ACLs on any pre-existing Phase A RPCs or trigger function via
    -- aclexplode(COALESCE(proacl, acldefault('f', proowner))) BEFORE CREATE OR REPLACE
    -- or REVOKE/GRANT runs, failing closed on any unauthorized grantee or privilege.
    SELECT pg_catalog.format(
               'function=%s(%s) owner=%s grantee=%s privilege=%s grantable=%s proacl_is_null=%s',
               p.proname,
               pg_catalog.pg_get_function_identity_arguments(p.oid),
               pg_catalog.pg_get_userbyid(p.proowner),
               CASE WHEN acl.grantee = 0::oid THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(acl.grantee) END,
               acl.privilege_type,
               acl.is_grantable,
               (p.proacl IS NULL)
           )
      INTO v_bad_acl_detail
      FROM pg_catalog.pg_proc p
      JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
      CROSS JOIN LATERAL pg_catalog.aclexplode(
          COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
      ) AS acl
     WHERE n.nspname = 'public'
       AND p.proname IN (
           'transition_tokocrypto_phase_a_entry',
           'claim_tokocrypto_stale_entry_cancel',
           'verify_tokocrypto_stale_entry_cancel',
           'reclaim_tokocrypto_stale_entry_cancel',
           'finalize_tokocrypto_stale_entry_cancel',
           'enforce_tokocrypto_phase_a_ownership_immutability'
       )
       AND (
           acl.privilege_type <> 'EXECUTE'
           OR acl.grantee = 0::oid
           OR (
               p.proname = 'enforce_tokocrypto_phase_a_ownership_immutability'
               AND acl.grantee IS DISTINCT FROM p.proowner
           )
           OR (
               p.proname <> 'enforce_tokocrypto_phase_a_ownership_immutability'
               AND (
                   (acl.grantee IS DISTINCT FROM p.proowner AND acl.grantee IS DISTINCT FROM v_service_role_oid)
                   OR (acl.grantee = v_service_role_oid AND acl.is_grantable IS TRUE)
               )
           )
       )
     ORDER BY p.proname, acl.grantee
     LIMIT 1;

    IF v_bad_acl_detail IS NOT NULL THEN
        RAISE EXCEPTION
            'PREFLIGHT_FAILED: PHASE_A_UNEXPECTED_EXECUTE_GRANT: Pre-existing Phase A function has unauthorized ACL (%). Refusing silent overwrite.',
            v_bad_acl_detail;
    END IF;

    -- For idempotent reruns executed by a non-superuser CREATEROLE administrator when the
    -- four mutating Phase A RPCs are already owned by tokocrypto_phase_a_writer, PostgreSQL
    -- requires temporary privilege inheritance (INHERIT TRUE) during CREATE OR REPLACE FUNCTION
    -- (Sections 5, 6, 8, 9). Grant temporary membership strictly inside this transaction and
    -- revoke it immediately in Section 10.3 before post-migration membership assertions run.
    IF v_writer_oid IS NOT NULL AND NOT COALESCE(v_is_cur_super, FALSE) THEN
        SELECT EXISTS (
            SELECT 1
              FROM pg_catalog.pg_proc p
              JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = 'public'
               AND p.proowner = v_writer_oid
        ) INTO v_has_writer_owned_fn;

        IF v_has_writer_owned_fn THEN
            EXECUTE pg_catalog.format(
                'GRANT tokocrypto_phase_a_writer TO %I WITH INHERIT TRUE, SET TRUE',
                current_user
            );
            PERFORM pg_catalog.set_config('tokocrypto.phase_a_temp_writer_grant', current_user, true);
        END IF;
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------
-- 2. Additive Phase A Columns (Existing Legacy Rows Remain NULL / 0)
-- ---------------------------------------------------------------------------
ALTER TABLE public."Toko_Crypto_Spot"
    ADD COLUMN IF NOT EXISTS entry_cancel_token TEXT,
    ADD COLUMN IF NOT EXISTS entry_cancel_owner TEXT,
    ADD COLUMN IF NOT EXISTS entry_cancel_claimed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS entry_cancel_ttl_sec INT,
    ADD COLUMN IF NOT EXISTS entry_cancel_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS entry_cancel_reclaim_count INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS entry_executed_qty NUMERIC,
    ADD COLUMN IF NOT EXISTS entry_executed_quote_idr NUMERIC,
    ADD COLUMN IF NOT EXISTS quantity_contract_version SMALLINT;

-- ---------------------------------------------------------------------------
-- 3. Idempotent Table Constraints & Indexes
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_cancel_reclaim_nonneg;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_entry_cancel_reclaim_nonneg
        CHECK (entry_cancel_reclaim_count >= 0);

    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_cancel_ttl_bounds;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_entry_cancel_ttl_bounds
        CHECK (entry_cancel_ttl_sec IS NULL OR (entry_cancel_ttl_sec >= 1 AND entry_cancel_ttl_sec <= 300));

    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_executed_qty_valid;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_entry_executed_qty_valid
        CHECK (
            entry_executed_qty IS NULL
            OR (entry_executed_qty >= 0 AND entry_executed_qty < 'Infinity'::NUMERIC)
        );

    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_executed_quote_valid;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_entry_executed_quote_valid
        CHECK (
            entry_executed_quote_idr IS NULL
            OR (entry_executed_quote_idr >= 0 AND entry_executed_quote_idr < 'Infinity'::NUMERIC)
        );

    -- Universal pair integrity across ALL rows (including legacy rows where quantity_contract_version IS NULL)
    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_executed_pair_integrity;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_entry_executed_pair_integrity
        CHECK (
            (entry_executed_quote_idr IS NULL OR entry_executed_qty IS NOT NULL)
            AND (
                entry_executed_quote_idr IS NULL
                OR (entry_executed_qty = 0 AND entry_executed_quote_idr = 0)
                OR (entry_executed_qty > 0 AND entry_executed_quote_idr > 0)
            )
        );

    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_quantity_contract_version_valid;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_quantity_contract_version_valid
        CHECK (quantity_contract_version IS NULL OR quantity_contract_version = 1);

    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_entry_cancel_lease_coherence;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_entry_cancel_lease_coherence
        CHECK (
            (
                UPPER(BTRIM(COALESCE(entry_status, ''))) = 'ENTRY_CANCEL_PENDING'
                AND NULLIF(BTRIM(COALESCE(entry_cancel_token, '')), '') IS NOT NULL
                AND NULLIF(BTRIM(COALESCE(entry_cancel_owner, '')), '') IS NOT NULL
                AND entry_cancel_claimed_at IS NOT NULL
                AND entry_cancel_ttl_sec IS NOT NULL
                AND entry_cancel_expires_at IS NOT NULL
                AND entry_cancel_expires_at > entry_cancel_claimed_at
            )
            OR (
                UPPER(BTRIM(COALESCE(entry_status, ''))) <> 'ENTRY_CANCEL_PENDING'
                AND entry_cancel_token IS NULL
                AND entry_cancel_owner IS NULL
                AND entry_cancel_claimed_at IS NULL
                AND entry_cancel_ttl_sec IS NULL
                AND entry_cancel_expires_at IS NULL
            )
        );

    ALTER TABLE public."Toko_Crypto_Spot"
        DROP CONSTRAINT IF EXISTS chk_toko_spot_contract_v1_qualification;
    ALTER TABLE public."Toko_Crypto_Spot"
        ADD CONSTRAINT chk_toko_spot_contract_v1_qualification
        CHECK (
            quantity_contract_version IS NULL
            OR (
                quantity_contract_version = 1
                AND NULLIF(BTRIM(COALESCE(symbol, '')), '') IS NOT NULL
                AND NULLIF(BTRIM(COALESCE(entry_order_id, '')), '') IS NOT NULL
                AND UPPER(BTRIM(entry_order_id)) NOT LIKE 'SUBMITTING_%'
                AND UPPER(BTRIM(entry_order_id)) NOT LIKE 'PLACEHOLDER%'
                AND UPPER(BTRIM(entry_order_id)) NOT LIKE 'DRY_%'
                AND UPPER(BTRIM(COALESCE(entry_status, ''))) NOT IN ('ENTRY_SUBMISSION_PENDING', 'ENTRY_SUBMISSION_UNKNOWN')
                AND UPPER(BTRIM(COALESCE(oco_state, ''))) NOT IN ('ENTRY_SUBMISSION_PENDING', 'ENTRY_SUBMISSION_UNKNOWN')
                AND entry_qty IS NOT NULL AND entry_qty > 0 AND entry_qty < 'Infinity'::NUMERIC
                AND entry_price IS NOT NULL AND entry_price > 0 AND entry_price < 'Infinity'::NUMERIC
                AND entry_notional_idr IS NOT NULL AND entry_notional_idr > 0 AND entry_notional_idr < 'Infinity'::NUMERIC
                AND (entry_executed_quote_idr IS NULL OR entry_executed_qty IS NOT NULL)
                AND (
                    entry_executed_quote_idr IS NULL
                    OR (entry_executed_qty = 0 AND entry_executed_quote_idr = 0)
                    OR (entry_executed_qty > 0 AND entry_executed_quote_idr > 0)
                )
            )
        );
END;
$$;

-- Partial index for active cancel lease expiry scans
CREATE INDEX IF NOT EXISTS idx_toko_spot_entry_cancel_pending
    ON public."Toko_Crypto_Spot" (entry_cancel_expires_at)
    WHERE entry_status = 'ENTRY_CANCEL_PENDING';

-- Unique active ownership token indexes (prevent duplicate token assignment across rows)
CREATE UNIQUE INDEX IF NOT EXISTS idx_toko_spot_entry_cancel_token_unique
    ON public."Toko_Crypto_Spot" (entry_cancel_token)
    WHERE entry_cancel_token IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_toko_spot_oco_claim_token_unique
    ON public."Toko_Crypto_Spot" (oco_claim_token)
    WHERE oco_claim_token IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 4. Trigger: Ownership Identity, Contract Version, Co-Monotonic Execution
--             Evidence, Cancel Lease Fencing & State-Machine Protection
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.enforce_tokocrypto_phase_a_ownership_immutability()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_old_oid TEXT := NULLIF(BTRIM(COALESCE(OLD.entry_order_id, '')), '');
    v_new_oid TEXT := NULLIF(BTRIM(COALESCE(NEW.entry_order_id, '')), '');
    v_old_entry TEXT := UPPER(BTRIM(COALESCE(OLD.entry_status, '')));
    v_new_entry TEXT := UPPER(BTRIM(COALESCE(NEW.entry_status, '')));
    v_old_exit  TEXT := UPPER(BTRIM(COALESCE(OLD.exit_status, '')));
    v_new_exit  TEXT := UPPER(BTRIM(COALESCE(NEW.exit_status, '')));
    v_old_oco   TEXT := UPPER(BTRIM(COALESCE(OLD.oco_state, '')));
    v_new_oco   TEXT := UPPER(BTRIM(COALESCE(NEW.oco_state, '')));
    v_is_pre_submit_placeholder BOOLEAN := (
        v_old_oid IS NOT NULL
        AND UPPER(v_old_oid) LIKE 'SUBMITTING_%'
        AND OLD.quantity_contract_version IS NULL
    );
    v_active_rpc TEXT := COALESCE(pg_catalog.current_setting('tokocrypto.phase_a_rpc_active', true), '');
    v_is_phase_a_writer_role BOOLEAN := (current_user = 'tokocrypto_phase_a_writer');
    v_is_authorized_phase_a_rpc BOOLEAN := FALSE;
    v_lease_fields_changed BOOLEAN := FALSE;
    v_phase_a_evidence_changed BOOLEAN := FALSE;
    v_exec_evidence_advanced BOOLEAN := FALSE;
BEGIN
    -- Kernel-enforced role boundary via dedicated NOLOGIN role `tokocrypto_phase_a_writer`
    -- (ZERO PG_CONTEXT text parsing; trigger stays SECURITY INVOKER).
    -- The GUC `tokocrypto.phase_a_rpc_active` only selects/validates the transition type
    -- among the four writer-owned Phase A RPCs; it NEVER authenticates caller identity.
    IF v_is_phase_a_writer_role
       AND v_active_rpc IN (
           'transition_tokocrypto_phase_a_entry',
           'claim_tokocrypto_stale_entry_cancel',
           'reclaim_tokocrypto_stale_entry_cancel',
           'finalize_tokocrypto_stale_entry_cancel'
       ) THEN
        v_is_authorized_phase_a_rpc := TRUE;
    END IF;

    -- 1. Excluded Trade #35 (VIRTUAL_IDR, entry_order_id = '926294631' / '884072419') must never be mutated
    IF v_old_oid IN ('926294631', '884072419')
       OR (OLD.id = 35 AND UPPER(BTRIM(COALESCE(OLD.symbol, ''))) = 'VIRTUAL_IDR') THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Excluded Trade #35 (926294631 / VIRTUAL_IDR) is immutable.';
    END IF;

    -- 2. Database primary identity (id) and symbol are immutable once created
    IF NEW.id IS DISTINCT FROM OLD.id THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Trade database id is immutable (% -> %).', OLD.id, NEW.id;
    END IF;

    IF UPPER(BTRIM(COALESCE(NEW.symbol, ''))) IS DISTINCT FROM UPPER(BTRIM(COALESCE(OLD.symbol, ''))) THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Trade symbol is immutable (% -> %).', OLD.symbol, NEW.symbol;
    END IF;

    -- 3. Exchange order identity (entry_order_id) is immutable once bound to a non-placeholder ID
    IF v_new_oid IS NULL THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_order_id cannot be cleared to NULL/empty.';
    END IF;

    IF v_old_oid IS NOT NULL AND v_new_oid <> v_old_oid THEN
        IF NOT v_is_pre_submit_placeholder
           OR UPPER(v_new_oid) LIKE 'SUBMITTING_%'
           OR UPPER(v_new_oid) LIKE 'PLACEHOLDER%'
           OR UPPER(v_new_oid) LIKE 'DRY_%' THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_order_id is immutable once assigned (% -> %).', v_old_oid, v_new_oid;
        END IF;
    END IF;

    -- 4. Contract version immutability:
    --    - Contract-v1 rows (OLD.quantity_contract_version = 1) can never be downgraded or altered.
    --    - Legacy rows (OLD.quantity_contract_version IS NULL) can never be upgraded to contract-v1
    --      via UPDATE except when finalizing a pre-submission SUBMITTING_% placeholder to a verified real orderId.
    IF OLD.quantity_contract_version IS NOT NULL THEN
        IF NEW.quantity_contract_version IS DISTINCT FROM OLD.quantity_contract_version THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: quantity_contract_version is immutable once set (% -> %).',
                OLD.quantity_contract_version, NEW.quantity_contract_version;
        END IF;
    ELSIF NEW.quantity_contract_version IS NOT NULL THEN
        IF NOT v_is_pre_submit_placeholder
           OR v_new_oid = v_old_oid
           OR UPPER(v_new_oid) LIKE 'SUBMITTING_%'
           OR UPPER(v_new_oid) LIKE 'PLACEHOLDER%'
           OR UPPER(v_new_oid) LIKE 'DRY_%'
           OR v_new_entry <> 'NEW'
           OR v_new_exit <> 'OPEN'
           OR v_new_oco <> ''
           OR NEW.entry_qty IS DISTINCT FROM OLD.entry_qty
           OR NEW.entry_price IS DISTINCT FROM OLD.entry_price
           OR NEW.entry_notional_idr IS DISTINCT FROM OLD.entry_notional_idr THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Legacy row (quantity_contract_version IS NULL) cannot be upgraded to contract-v1.';
        END IF;
    END IF;

    -- 5. Contract-v1 original order parameters (entry_qty, entry_price, entry_notional_idr, slot_size_idr) are immutable
    IF OLD.quantity_contract_version = 1 THEN
        IF NEW.entry_qty IS DISTINCT FROM OLD.entry_qty THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_qty is immutable on contract-v1 rows (% -> %).', OLD.entry_qty, NEW.entry_qty;
        END IF;
        IF NEW.entry_price IS DISTINCT FROM OLD.entry_price THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_price is immutable on contract-v1 rows (% -> %).', OLD.entry_price, NEW.entry_price;
        END IF;
        IF NEW.entry_notional_idr IS DISTINCT FROM OLD.entry_notional_idr THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_notional_idr is immutable on contract-v1 rows (% -> %).', OLD.entry_notional_idr, NEW.entry_notional_idr;
        END IF;
        IF NEW.slot_size_idr IS DISTINCT FROM OLD.slot_size_idr THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: slot_size_idr is immutable on contract-v1 rows (% -> %).', OLD.slot_size_idr, NEW.slot_size_idr;
        END IF;
    END IF;

    -- 6. Monotonicity, co-monotonic pairing, and fill-price immutability (all rows)
    IF OLD.entry_executed_qty IS NOT NULL THEN
        IF NEW.entry_executed_qty IS NULL OR NEW.entry_executed_qty < OLD.entry_executed_qty THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_executed_qty cannot decrease or be cleared (% -> %).',
                OLD.entry_executed_qty, NEW.entry_executed_qty;
        END IF;
    END IF;

    IF OLD.entry_executed_quote_idr IS NOT NULL THEN
        IF NEW.entry_executed_quote_idr IS NULL OR NEW.entry_executed_quote_idr < OLD.entry_executed_quote_idr THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_executed_quote_idr cannot decrease or be cleared (% -> %).',
                OLD.entry_executed_quote_idr, NEW.entry_executed_quote_idr;
        END IF;
    END IF;

    IF OLD.entry_executed_qty IS NOT NULL AND OLD.entry_executed_quote_idr IS NOT NULL THEN
        IF NEW.entry_executed_qty = OLD.entry_executed_qty
           AND NEW.entry_executed_quote_idr <> OLD.entry_executed_quote_idr THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_executed_quote_idr cannot change when entry_executed_qty is unchanged (% -> %).',
                OLD.entry_executed_quote_idr, NEW.entry_executed_quote_idr;
        END IF;

        IF NEW.entry_executed_qty > OLD.entry_executed_qty
           AND NEW.entry_executed_quote_idr <= OLD.entry_executed_quote_idr THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_executed_qty cannot increase without a paired increase in entry_executed_quote_idr (qty % -> %, quote % -> %).',
                OLD.entry_executed_qty, NEW.entry_executed_qty, OLD.entry_executed_quote_idr, NEW.entry_executed_quote_idr;
        END IF;
    END IF;

    IF NEW.entry_executed_qty IS NOT NULL AND NEW.entry_executed_qty > 0
       AND NEW.entry_executed_quote_idr IS NULL
       AND v_new_entry <> 'RECONCILIATION_REQUIRED' THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Positive entry_executed_qty without entry_executed_quote_idr is only permitted when entry_status = RECONCILIATION_REQUIRED.';
    END IF;

    -- Fill price immutability (applies to paired, incomplete reconciliation, and empty rows):
    --   1. Existing non-NULL entry_fill_price cannot be cleared to NULL.
    --   2. Fill price cannot change unless execution qty or quote advances (or legacy pre-Stage-3
    --      monitor fills a legacy row where entry_executed_qty was not yet populated).
    --   3. Positive fill price cannot be introduced without positive execution quantity.
    IF OLD.entry_fill_price IS NOT NULL AND NEW.entry_fill_price IS NULL THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_fill_price cannot be cleared to NULL once set (old=%).',
            OLD.entry_fill_price;
    END IF;

    v_exec_evidence_advanced := (
        (NEW.entry_executed_qty IS NOT NULL AND (OLD.entry_executed_qty IS NULL OR NEW.entry_executed_qty > OLD.entry_executed_qty))
        OR (NEW.entry_executed_quote_idr IS NOT NULL AND (OLD.entry_executed_quote_idr IS NULL OR NEW.entry_executed_quote_idr > OLD.entry_executed_quote_idr))
    );

    IF NEW.entry_fill_price IS DISTINCT FROM OLD.entry_fill_price THEN
        IF OLD.quantity_contract_version = 1 OR OLD.entry_executed_qty IS NOT NULL OR NEW.entry_executed_qty IS NOT NULL THEN
            IF NOT v_exec_evidence_advanced THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_fill_price cannot change without execution qty or quote advancement (% -> %).',
                    OLD.entry_fill_price, NEW.entry_fill_price;
            END IF;
            IF COALESCE(NEW.entry_executed_qty, 0) <= 0 THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_fill_price requires positive entry_executed_qty (qty=%).',
                    NEW.entry_executed_qty;
            END IF;
        ELSE
            -- Legacy pre-Stage-3 monitor path where entry_executed_qty is still NULL:
            -- only permit setting entry_fill_price on an explicit transition to PARTIALLY_FILLED/FILLED with positive entry_qty.
            IF NOT (
                v_new_entry IN ('PARTIALLY_FILLED', 'FILLED')
                AND COALESCE(NEW.entry_qty, 0) > 0
                AND (OLD.entry_fill_price IS NULL OR NEW.entry_qty > COALESCE(OLD.entry_qty, 0) OR v_new_entry <> v_old_entry)
            ) THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_fill_price cannot be introduced or mutated without positive execution evidence (% -> %).',
                    OLD.entry_fill_price, NEW.entry_fill_price;
            END IF;
        END IF;
    END IF;

    -- 7. Cancel ownership lease protection (entry_cancel_* and ENTRY_CANCEL_PENDING)
    IF COALESCE(NEW.entry_cancel_reclaim_count, -1) < COALESCE(OLD.entry_cancel_reclaim_count, 0) THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_cancel_reclaim_count cannot decrease (% -> %).',
            OLD.entry_cancel_reclaim_count, NEW.entry_cancel_reclaim_count;
    END IF;

    v_lease_fields_changed := (
        NEW.entry_cancel_token IS DISTINCT FROM OLD.entry_cancel_token
        OR NEW.entry_cancel_owner IS DISTINCT FROM OLD.entry_cancel_owner
        OR NEW.entry_cancel_claimed_at IS DISTINCT FROM OLD.entry_cancel_claimed_at
        OR NEW.entry_cancel_ttl_sec IS DISTINCT FROM OLD.entry_cancel_ttl_sec
        OR NEW.entry_cancel_expires_at IS DISTINCT FROM OLD.entry_cancel_expires_at
        OR NEW.entry_cancel_reclaim_count IS DISTINCT FROM OLD.entry_cancel_reclaim_count
    );

    IF v_old_entry = 'ENTRY_CANCEL_PENDING' OR v_new_entry = 'ENTRY_CANCEL_PENDING' OR v_lease_fields_changed THEN
        IF NOT v_is_authorized_phase_a_rpc
           OR v_active_rpc NOT IN (
               'claim_tokocrypto_stale_entry_cancel',
               'reclaim_tokocrypto_stale_entry_cancel',
               'finalize_tokocrypto_stale_entry_cancel'
           ) THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Direct table UPDATE of entry_cancel lease fields or ENTRY_CANCEL_PENDING state is forbidden; use stale-entry cancel RPCs.';
        END IF;

        IF v_old_entry <> 'ENTRY_CANCEL_PENDING' AND v_new_entry = 'ENTRY_CANCEL_PENDING' THEN
            IF v_active_rpc <> 'claim_tokocrypto_stale_entry_cancel'
               OR NEW.entry_cancel_reclaim_count <> OLD.entry_cancel_reclaim_count THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Invalid initial entry_cancel lease claim transition.';
            END IF;
        ELSIF v_old_entry = 'ENTRY_CANCEL_PENDING' AND v_new_entry = 'ENTRY_CANCEL_PENDING' THEN
            IF v_active_rpc <> 'reclaim_tokocrypto_stale_entry_cancel'
               OR OLD.entry_cancel_expires_at IS NULL
               OR pg_catalog.clock_timestamp() < OLD.entry_cancel_expires_at
               OR NEW.entry_cancel_token IS NULL
               OR NEW.entry_cancel_token = OLD.entry_cancel_token
               OR NEW.entry_cancel_reclaim_count <> OLD.entry_cancel_reclaim_count + 1 THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Invalid entry_cancel lease reclaim transition.';
            END IF;
        ELSIF v_old_entry = 'ENTRY_CANCEL_PENDING' AND v_new_entry <> 'ENTRY_CANCEL_PENDING' THEN
            IF v_active_rpc <> 'finalize_tokocrypto_stale_entry_cancel'
               OR v_new_entry NOT IN ('PARTIALLY_FILLED', 'FILLED', 'CANCELED', 'REJECTED', 'EXPIRED', 'RECONCILIATION_REQUIRED')
               OR NEW.entry_cancel_token IS NOT NULL
               OR NEW.entry_cancel_owner IS NOT NULL
               OR NEW.entry_cancel_claimed_at IS NOT NULL
               OR NEW.entry_cancel_ttl_sec IS NOT NULL
               OR NEW.entry_cancel_expires_at IS NOT NULL
               OR NEW.entry_cancel_reclaim_count <> OLD.entry_cancel_reclaim_count THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Invalid entry_cancel lease finalization transition.';
            END IF;
        ELSE
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: entry_cancel lease fields cannot be modified outside ENTRY_CANCEL_PENDING.';
        END IF;
    END IF;

    -- 8. Universal Phase A & Zero-Fill Terminal State Consistency (all rows)
    IF v_old_entry = 'RECONCILIATION_REQUIRED' AND v_new_entry <> 'RECONCILIATION_REQUIRED' THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Row in entry_status = RECONCILIATION_REQUIRED cannot transition to % without manual reconciliation.', v_new_entry;
    END IF;

    IF v_old_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') AND v_new_entry <> v_old_entry THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Terminal entry_status % is immutable (% -> %).', v_old_entry, v_old_entry, v_new_entry;
    END IF;

    IF v_old_exit IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        IF v_new_exit <> v_old_exit OR v_new_oco IS DISTINCT FROM v_old_oco THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Terminal zero-fill exit_status % is immutable (% -> %, oco % -> %).',
                v_old_exit, v_old_exit, v_new_exit, OLD.oco_state, NEW.oco_state;
        END IF;
    END IF;

    IF v_old_exit IN ('TP_HIT', 'SL_HIT', 'MANUAL_CLOSED', 'CLOSED') THEN
        IF v_new_exit <> v_old_exit
           OR v_new_oco IS DISTINCT FROM v_old_oco
           OR NEW.exit_price IS DISTINCT FROM OLD.exit_price
           OR NEW.exit_time IS DISTINCT FROM OLD.exit_time
           OR NEW.exit_reason IS DISTINCT FROM OLD.exit_reason THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Terminal exit_status % is immutable and cannot be reopened or overwritten by stale workers (% -> %, oco % -> %).',
                v_old_exit, v_old_exit, v_new_exit, OLD.oco_state, NEW.oco_state;
        END IF;
    END IF;

    -- Zero-fill terminal states (CANCELED / REJECTED / EXPIRED) must match on entry_status and exit_status
    -- and are strictly forbidden whenever any fill execution evidence or fill timestamp exists.
    IF v_new_entry IN ('CANCELED', 'REJECTED', 'EXPIRED')
       OR v_new_exit IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        IF v_new_entry <> v_new_exit THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Contradictory zero-fill terminal states (entry_status=%, exit_status=%).',
                NEW.entry_status, NEW.exit_status;
        END IF;
        IF v_old_entry IN ('PARTIALLY_FILLED', 'FILLED')
           OR COALESCE(OLD.entry_executed_qty, 0) > 0
           OR COALESCE(OLD.entry_executed_quote_idr, 0) > 0
           OR COALESCE(NEW.entry_executed_qty, 0) > 0
           OR COALESCE(NEW.entry_executed_quote_idr, 0) > 0
           OR OLD.entry_fill_price IS NOT NULL
           OR NEW.entry_fill_price IS NOT NULL
           OR OLD.entry_fill_time IS NOT NULL
           OR NEW.entry_fill_time IS NOT NULL THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Row with partial/filled execution evidence or fill timestamp cannot transition to zero-fill terminal status %.', v_new_entry;
        END IF;
    END IF;

    -- Filled exit outcomes (TP_HIT / SL_HIT / MANUAL_CLOSED / CLOSED) require a FILLED entry
    IF v_new_exit IN ('TP_HIT', 'SL_HIT', 'MANUAL_CLOSED', 'CLOSED')
       AND v_new_entry <> 'FILLED' THEN
        RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Phase B exit_status % requires entry_status = FILLED (got %).',
            NEW.exit_status, NEW.entry_status;
    END IF;

    -- 9. Phase A Immutability After FILLED (ALL rows) & RPC-Only Transition Gates:
    --    A. Regardless of contract version (legacy NULL or contract-v1), once OLD.entry_status = 'FILLED',
    --       Phase A entry_status and execution evidence are permanently frozen while Phase B / OCO / exit
    --       columns remain updatable.
    --    B. For contract-v1 rows (OLD.quantity_contract_version = 1) still in Phase A (OLD.entry_status <> 'FILLED'),
    --       ALL updates must occur through the authorized Stage 1 Phase A RPC.
    --    C. For legacy rows (OLD.quantity_contract_version IS NULL) still in Phase A, existing pre-Stage-3
    --       monitor transitions remain compatible, while direct bypasses of required fill verification
    --       (e.g. setting FILLED + OCO_NOT_ATTEMPTED without fill_price/fill_time, jumping straight to
    --       EXECUTING, or terminal cancel without exit_reason) are rejected.
    v_phase_a_evidence_changed := (
        v_new_entry IS DISTINCT FROM v_old_entry
        OR NEW.entry_executed_qty IS DISTINCT FROM OLD.entry_executed_qty
        OR NEW.entry_executed_quote_idr IS DISTINCT FROM OLD.entry_executed_quote_idr
        OR NEW.entry_fill_price IS DISTINCT FROM OLD.entry_fill_price
        OR NEW.entry_fill_time IS DISTINCT FROM OLD.entry_fill_time
    );

    IF v_old_entry = 'FILLED' THEN
        IF v_phase_a_evidence_changed THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Phase A entry_status and execution evidence are immutable once a row reaches FILLED (contract_version=%).',
                COALESCE(OLD.quantity_contract_version::TEXT, 'LEGACY');
        END IF;
    ELSIF OLD.quantity_contract_version = 1 THEN
        IF NOT v_is_authorized_phase_a_rpc THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Direct table UPDATE on Phase A contract-v1 row (entry_status=%) is forbidden; use Phase A RPCs.', OLD.entry_status;
        END IF;
        IF v_old_entry <> 'ENTRY_CANCEL_PENDING'
           AND v_new_entry <> 'ENTRY_CANCEL_PENDING'
           AND v_active_rpc <> 'transition_tokocrypto_phase_a_entry' THEN
            RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Phase A contract-v1 transition requires transition_tokocrypto_phase_a_entry (got %).', v_active_rpc;
        END IF;
    ELSIF NOT v_is_authorized_phase_a_rpc AND NOT v_is_pre_submit_placeholder THEN
        -- Legacy row (OLD.quantity_contract_version IS NULL) direct-UPDATE safety guards (pre-Stage-3 monitor boundary)
        IF v_new_entry = 'FILLED' THEN
            IF v_new_oco = 'EXECUTING' THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Legacy row cannot skip OCO claim and transition directly to FILLED / EXECUTING.';
            END IF;
            IF v_new_oco = 'OCO_NOT_ATTEMPTED'
               AND (NEW.entry_fill_price IS NULL OR NEW.entry_fill_price <= 0
                    OR NEW.entry_fill_time IS NULL OR NEW.entry_fill_time <= 0
                    OR NEW.entry_qty IS NULL OR NEW.entry_qty <= 0) THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Legacy direct transition to FILLED / OCO_NOT_ATTEMPTED requires positive entry_qty, entry_fill_price, and entry_fill_time.';
            END IF;
        ELSIF v_new_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
            IF NULLIF(BTRIM(COALESCE(NEW.exit_reason, '')), '') IS NULL THEN
                RAISE EXCEPTION 'OWNERSHIP_CONTRACT_VIOLATION: Legacy direct transition to zero-fill terminal status % requires non-empty exit_reason.', v_new_entry;
            END IF;
        END IF;
    END IF;

    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_toko_spot_phase_a_immutability ON public."Toko_Crypto_Spot";
CREATE TRIGGER trg_toko_spot_phase_a_immutability
    BEFORE UPDATE ON public."Toko_Crypto_Spot"
    FOR EACH ROW
    EXECUTE FUNCTION public.enforce_tokocrypto_phase_a_ownership_immutability();

-- ---------------------------------------------------------------------------
-- 5. RPC 1: transition_tokocrypto_phase_a_entry
-- Fenced Phase A state transitions from NEW / PARTIALLY_FILLED / '' (and
-- monotonic evidence updates on open RECONCILIATION_REQUIRED rows).
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.transition_tokocrypto_phase_a_entry(
    p_entry_order_id TEXT,
    p_expected_entry_statuses TEXT[],
    p_target_entry_status TEXT,
    p_target_exit_status TEXT DEFAULT 'OPEN',
    p_target_oco_state TEXT DEFAULT NULL,
    p_executed_qty NUMERIC DEFAULT NULL,
    p_executed_quote_idr NUMERIC DEFAULT NULL,
    p_entry_fill_price NUMERIC DEFAULT NULL,
    p_entry_fill_time BIGINT DEFAULT NULL,
    p_step_size NUMERIC DEFAULT NULL,
    p_fee_verified BOOLEAN DEFAULT FALSE,
    p_exchange_verified_zero_fill BOOLEAN DEFAULT FALSE,
    p_exit_reason TEXT DEFAULT NULL,
    p_raw_entry_order JSONB DEFAULT NULL,
    p_raw_exit_detail JSONB DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid            TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_target_entry   TEXT := UPPER(BTRIM(COALESCE(p_target_entry_status, '')));
    v_target_exit    TEXT := UPPER(BTRIM(COALESCE(p_target_exit_status, '')));
    v_target_oco_raw TEXT := BTRIM(COALESCE(p_target_oco_state, ''));
    v_target_oco     TEXT := UPPER(v_target_oco_raw);
    v_expected       TEXT[];
    v_row            public."Toko_Crypto_Spot"%ROWTYPE;
    v_now            TIMESTAMPTZ;
    v_cur_entry      TEXT;
    v_cur_exit       TEXT;
    v_cur_oco        TEXT;
    v_has_oco_fencing BOOLEAN := FALSE;
    v_next_exec_qty   NUMERIC;
    v_next_exec_quote NUMERIC;
    v_next_fill_price NUMERIC;
    v_next_fill_time  BIGINT;
    v_db_oco_val      TEXT;
    v_updated         INT := 0;
BEGIN
    IF v_oid IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_ARGUMENTS',
            'entry_order_id', ''
        );
    END IF;

    IF v_oid = '926294631' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_oid LIKE 'SUBMITTING_%' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'UNCONFIRMED_SUBMISSION_PLACEHOLDER',
            'entry_order_id', v_oid
        );
    END IF;

    -- Validate expected entry statuses array
    SELECT array_agg(UPPER(BTRIM(COALESCE(s, ''))))
      INTO v_expected
      FROM unnest(COALESCE(p_expected_entry_statuses, ARRAY[]::TEXT[])) AS s;

    IF v_expected IS NULL OR array_length(v_expected, 1) IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'EMPTY_EXPECTED_STATUSES',
            'entry_order_id', v_oid
        );
    END IF;

    -- Validate allowed (entry_status, exit_status, oco_state) target triples
    IF NOT (
        (v_target_entry = 'PARTIALLY_FILLED' AND v_target_exit = 'OPEN' AND v_target_oco = '')
        OR (v_target_entry = 'FILLED' AND v_target_exit = 'OPEN' AND v_target_oco IN ('OCO_NOT_ATTEMPTED', 'RECONCILIATION_REQUIRED'))
        OR (v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') AND v_target_exit = v_target_entry AND v_target_oco = '')
        OR (v_target_entry = 'RECONCILIATION_REQUIRED' AND v_target_exit = 'OPEN' AND v_target_oco = 'RECONCILIATION_REQUIRED')
    ) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'DISALLOWED_STATE_COMBINATION',
            'entry_order_id', v_oid,
            'target_entry_status', v_target_entry,
            'target_exit_status', v_target_exit,
            'target_oco_state', v_target_oco
        );
    END IF;

    -- Input numeric finiteness, sign, scale & overflow guards (zero mutations on error)
    IF (v_target_entry IN ('FILLED', 'PARTIALLY_FILLED')
        AND (p_step_size IS NULL OR p_step_size <= 0 OR p_step_size >= 'Infinity'::NUMERIC))
       OR (p_step_size IS NOT NULL AND (p_step_size <= 0 OR p_step_size >= 'Infinity'::NUMERIC)) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_STEP_SIZE',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_qty IS NOT NULL
       AND (p_executed_qty < 0 OR p_executed_qty >= 'Infinity'::NUMERIC) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_EXEC_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_quote_idr IS NOT NULL
       AND (p_executed_quote_idr < 0 OR p_executed_quote_idr >= 'Infinity'::NUMERIC) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_EXEC_QUOTE',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_entry_fill_price IS NOT NULL
       AND (p_entry_fill_price <= 0
            OR p_entry_fill_price >= 'Infinity'::NUMERIC
            OR p_entry_fill_price >= 100000000000000000000::NUMERIC
            OR pg_catalog.scale(p_entry_fill_price) > 10) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_FILL_PRICE',
            'entry_order_id', v_oid
        );
    END IF;

    -- Atomic pairing Rule 1: Quote or fill price cannot be supplied without a paired quantity
    IF p_executed_qty IS NULL AND p_executed_quote_idr IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'UNPAIRED_QUOTE_WITHOUT_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_qty IS NULL AND p_entry_fill_price IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'UNPAIRED_FILL_PRICE_WITHOUT_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_qty IS NOT NULL AND p_executed_qty <= 0 AND p_entry_fill_price IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'FILL_PRICE_REQUIRES_POSITIVE_EXEC_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    -- Atomic pairing Rule 2: Incoming (qty, quote) internal sign consistency
    IF (p_executed_qty = 0 AND p_executed_quote_idr IS NOT NULL AND p_executed_quote_idr > 0)
       OR (p_executed_qty > 0 AND p_executed_quote_idr IS NOT NULL AND p_executed_quote_idr <= 0) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'INCOMING_QTY_QUOTE_SIGN_MISMATCH',
            'entry_order_id', v_oid
        );
    END IF;

    -- Target-specific required inputs & caller attestations
    IF v_target_entry = 'PARTIALLY_FILLED' THEN
        IF p_executed_qty IS NULL OR p_executed_qty <= 0
           OR p_executed_quote_idr IS NULL OR p_executed_quote_idr <= 0
           OR p_entry_fill_price IS NULL THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'MISSING_PAIRED_FILL_EVIDENCE',
                'entry_order_id', v_oid
            );
        END IF;
    ELSIF v_target_entry = 'FILLED' THEN
        IF p_executed_qty IS NULL OR p_executed_qty <= 0
           OR p_executed_quote_idr IS NULL OR p_executed_quote_idr <= 0
           OR p_entry_fill_price IS NULL THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'MISSING_PAIRED_FILL_EVIDENCE',
                'entry_order_id', v_oid
            );
        END IF;
        IF v_target_oco = 'OCO_NOT_ATTEMPTED' THEN
            IF COALESCE(p_fee_verified, FALSE) IS NOT TRUE
               OR p_entry_fill_time IS NULL
               OR p_entry_fill_time <= 0 THEN
                RETURN jsonb_build_object(
                    'status', 'INVALID_STATE',
                    'reason', 'OCO_HANDOFF_UNVERIFIED',
                    'entry_order_id', v_oid
                );
            END IF;
        END IF;
    ELSIF v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        IF COALESCE(p_executed_qty, 0) <> 0
           OR COALESCE(p_executed_quote_idr, 0) <> 0
           OR p_entry_fill_price IS NOT NULL
           OR COALESCE(p_exchange_verified_zero_fill, FALSE) IS NOT TRUE THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'TERMINAL_ZERO_FILL_BLOCKED',
                'entry_order_id', v_oid
            );
        END IF;
    END IF;

    -- Lock target row FOR UPDATE and capture real wall-clock timestamp AFTER lock acquisition
    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR UPDATE;

    v_now := pg_catalog.clock_timestamp();

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    v_cur_entry := UPPER(BTRIM(COALESCE(v_row.entry_status, '')));
    v_cur_exit  := UPPER(BTRIM(COALESCE(v_row.exit_status, '')));
    v_cur_oco   := UPPER(BTRIM(COALESCE(v_row.oco_state, '')));

    v_has_oco_fencing := (
        NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '') IS NOT NULL
        OR v_row.oco_claimed_at IS NOT NULL
        OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_owner, '')), '') IS NOT NULL
        OR NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '') IS NOT NULL
        OR NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '') IS NOT NULL
        OR NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '') IS NOT NULL
    );

    IF v_has_oco_fencing THEN
        RETURN jsonb_build_object(
            'status', 'STATE_MISMATCH',
            'reason', 'ACTIVE_OCO_CLAIM_OR_LEGS_PRESENT',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status,
            'current_oco_state', v_row.oco_state
        );
    END IF;

    IF v_row.entry_cancel_token IS NOT NULL OR v_cur_entry = 'ENTRY_CANCEL_PENDING' THEN
        RETURN jsonb_build_object(
            'status', 'STATE_MISMATCH',
            'reason', 'ACTIVE_CANCEL_LEASE',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status
        );
    END IF;

    -- Stored row corruption check (Case 7: stored qty IS NULL while stored quote IS NOT NULL, or non-finite values)
    IF (v_row.entry_executed_qty IS NULL AND v_row.entry_executed_quote_idr IS NOT NULL)
       OR (v_row.entry_executed_qty IS NOT NULL AND (v_row.entry_executed_qty < 0 OR v_row.entry_executed_qty >= 'Infinity'::NUMERIC))
       OR (v_row.entry_executed_quote_idr IS NOT NULL AND (v_row.entry_executed_quote_idr < 0 OR v_row.entry_executed_quote_idr >= 'Infinity'::NUMERIC))
       OR (v_row.entry_fill_price IS NOT NULL AND (v_row.entry_fill_price <= 0 OR v_row.entry_fill_price >= 'Infinity'::NUMERIC)) THEN
        IF v_target_entry <> 'RECONCILIATION_REQUIRED' THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'CORRUPT_STORED_QTY_QUOTE_PAIR',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    -- Monotonicity & Atomic Pairing checks against stored (entry_executed_qty, entry_executed_quote_idr)
    IF v_row.entry_executed_qty IS NOT NULL
       AND v_row.entry_executed_qty >= 0 AND v_row.entry_executed_qty < 'Infinity'::NUMERIC
       AND p_executed_qty IS NOT NULL
       AND p_executed_qty < v_row.entry_executed_qty THEN
        RETURN jsonb_build_object(
            'status', 'STALE_EXEC_QTY',
            'reason', 'EXECUTED_QTY_REGRESSION',
            'entry_order_id', v_row.entry_order_id,
            'current_executed_qty', v_row.entry_executed_qty,
            'requested_executed_qty', p_executed_qty
        );
    END IF;

    IF v_row.entry_executed_quote_idr IS NOT NULL
       AND v_row.entry_executed_quote_idr >= 0 AND v_row.entry_executed_quote_idr < 'Infinity'::NUMERIC
       AND p_executed_quote_idr IS NOT NULL
       AND p_executed_quote_idr < v_row.entry_executed_quote_idr THEN
        RETURN jsonb_build_object(
            'status', 'STALE_QUOTE_QTY',
            'reason', 'EXECUTED_QUOTE_REGRESSION',
            'entry_order_id', v_row.entry_order_id,
            'current_executed_quote_idr', v_row.entry_executed_quote_idr,
            'requested_executed_quote_idr', p_executed_quote_idr
        );
    END IF;

    -- Reject any one-sided quote omission when a paired quote already exists on the row
    IF v_row.entry_executed_quote_idr IS NOT NULL
       AND p_executed_qty IS NOT NULL
       AND p_executed_quote_idr IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', CASE
                WHEN v_row.entry_executed_qty IS NULL OR p_executed_qty <> v_row.entry_executed_qty
                    THEN 'MISSING_PAIRED_QUOTE_FOR_QTY_ADVANCE'
                ELSE 'MISSING_PAIRED_QUOTE_FOR_EXISTING_PAIR'
            END,
            'entry_order_id', v_row.entry_order_id,
            'current_executed_qty', v_row.entry_executed_qty,
            'current_executed_quote_idr', v_row.entry_executed_quote_idr,
            'requested_executed_qty', p_executed_qty
        );
    END IF;

    -- Co-monotonicity when both stored qty and stored quote exist (Cases 3 & 8)
    IF v_row.entry_executed_qty IS NOT NULL AND v_row.entry_executed_qty < 'Infinity'::NUMERIC
       AND v_row.entry_executed_quote_idr IS NOT NULL AND v_row.entry_executed_quote_idr < 'Infinity'::NUMERIC
       AND p_executed_qty IS NOT NULL THEN
        IF p_executed_qty = v_row.entry_executed_qty
           AND p_executed_quote_idr IS NOT NULL
           AND p_executed_quote_idr <> v_row.entry_executed_quote_idr THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'QTY_UNCHANGED_QUOTE_CHANGED',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
        IF p_executed_qty > v_row.entry_executed_qty
           AND (p_executed_quote_idr IS NULL OR p_executed_quote_idr <= v_row.entry_executed_quote_idr) THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'QTY_INCREASED_WITHOUT_QUOTE_INCREASE',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    -- Fill price immutability (applies to BOTH paired rows AND incomplete reconciliation rows where quote IS NULL):
    --   1. Cannot mutate fill price when neither executed qty nor executed quote advances.
    --   2. Cannot omit fill price (NULL) on an advancing execution snapshot when fill price already exists.
    IF v_row.entry_fill_price IS NOT NULL AND p_executed_qty IS NOT NULL THEN
        IF p_entry_fill_price IS NOT NULL
           AND p_entry_fill_price <> v_row.entry_fill_price
           AND (v_row.entry_executed_qty IS NOT NULL AND p_executed_qty = v_row.entry_executed_qty)
           AND (p_executed_quote_idr IS NOT DISTINCT FROM v_row.entry_executed_quote_idr) THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'FILL_PRICE_CHANGED_WITHOUT_EXECUTION_ADVANCE',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
        IF p_entry_fill_price IS NULL
           AND (
               v_row.entry_executed_qty IS NULL
               OR p_executed_qty > v_row.entry_executed_qty
               OR (p_executed_quote_idr IS NOT NULL AND (v_row.entry_executed_quote_idr IS NULL OR p_executed_quote_idr > v_row.entry_executed_quote_idr))
           ) THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'MISSING_FILL_PRICE_FOR_EXECUTION_UPDATE',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    -- Upper bound against immutable entry_qty when entry_qty is finite > 0
    IF v_row.entry_qty IS NOT NULL AND v_row.entry_qty > 0 AND v_row.entry_qty < 'Infinity'::NUMERIC
       AND p_executed_qty IS NOT NULL AND p_executed_qty > v_row.entry_qty THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXEC_QTY_EXCEEDS_ORIG_QTY',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    -- Idempotent / Monotonic Evidence Update Branch when row is already in target state
    IF v_cur_entry = v_target_entry
       AND v_cur_exit = v_target_exit
       AND v_cur_oco = v_target_oco THEN

        IF (p_executed_qty IS NULL OR (v_row.entry_executed_qty IS NOT NULL AND p_executed_qty = v_row.entry_executed_qty))
           AND (p_executed_quote_idr IS NULL OR (v_row.entry_executed_quote_idr IS NOT NULL AND p_executed_quote_idr = v_row.entry_executed_quote_idr))
           AND (p_entry_fill_price IS NULL OR (v_row.entry_fill_price IS NOT NULL AND p_entry_fill_price = v_row.entry_fill_price)) THEN
            RETURN jsonb_build_object(
                'status', 'ALREADY_APPLIED',
                'entry_order_id', v_row.entry_order_id,
                'current_entry_status', v_row.entry_status,
                'current_exit_status', v_row.exit_status,
                'current_oco_state', v_row.oco_state,
                'current_executed_qty', v_row.entry_executed_qty,
                'current_executed_quote_idr', v_row.entry_executed_quote_idr
            );
        END IF;

        IF v_target_entry = 'RECONCILIATION_REQUIRED' AND v_cur_exit = 'OPEN' AND v_cur_oco = 'RECONCILIATION_REQUIRED' THEN
            v_next_exec_qty := COALESCE(p_executed_qty, v_row.entry_executed_qty);
            v_next_exec_quote := CASE
                WHEN p_executed_qty IS NULL THEN v_row.entry_executed_quote_idr
                ELSE p_executed_quote_idr
            END;

            PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
            UPDATE public."Toko_Crypto_Spot"
               SET entry_executed_qty       = v_next_exec_qty,
                   entry_executed_quote_idr = v_next_exec_quote,
                   entry_fill_price         = COALESCE(p_entry_fill_price, entry_fill_price),
                   raw_entry_order          = COALESCE(p_raw_entry_order, raw_entry_order),
                   updated_at               = v_now
             WHERE id = v_row.id
               AND entry_order_id = v_oid
               AND entry_status = 'RECONCILIATION_REQUIRED'
               AND exit_status = 'OPEN'
               AND oco_state = 'RECONCILIATION_REQUIRED'
               AND entry_cancel_token IS NULL;

            GET DIAGNOSTICS v_updated = ROW_COUNT;
            PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', '', true);
            IF v_updated <> 1 THEN
                RETURN jsonb_build_object(
                    'status', 'STATE_MISMATCH',
                    'reason', 'CONCURRENT_STATE_CHANGE',
                    'entry_order_id', v_row.entry_order_id
                );
            END IF;

            RETURN jsonb_build_object(
                'status', 'RECONCILIATION_EVIDENCE_UPDATED',
                'entry_order_id', v_row.entry_order_id,
                'previous_executed_qty', v_row.entry_executed_qty,
                'current_executed_qty', v_next_exec_qty,
                'previous_executed_quote_idr', v_row.entry_executed_quote_idr,
                'current_executed_quote_idr', v_next_exec_quote
            );
        END IF;
    END IF;

    -- Source state eligibility checks for state transitions
    IF v_cur_exit <> 'OPEN' THEN
        RETURN jsonb_build_object(
            'status', 'STATE_MISMATCH',
            'reason', 'EXIT_NOT_OPEN',
            'entry_order_id', v_row.entry_order_id,
            'current_exit_status', v_row.exit_status
        );
    END IF;

    IF v_cur_oco <> '' THEN
        RETURN jsonb_build_object(
            'status', 'STATE_MISMATCH',
            'reason', 'ACTIVE_OCO_CLAIM_OR_LEGS_PRESENT',
            'entry_order_id', v_row.entry_order_id,
            'current_oco_state', v_row.oco_state
        );
    END IF;

    IF NOT (v_cur_entry = ANY(v_expected)) OR v_cur_entry NOT IN ('NEW', 'PARTIALLY_FILLED', '') THEN
        RETURN jsonb_build_object(
            'status', 'STATE_MISMATCH',
            'reason', 'UNEXPECTED_SOURCE_ENTRY_STATUS',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status
        );
    END IF;

    -- Legacy PARTIALLY_FILLED (entry_executed_qty IS NULL) can ONLY transition to RECONCILIATION_REQUIRED
    IF v_cur_entry = 'PARTIALLY_FILLED' AND v_row.entry_executed_qty IS NULL
       AND v_target_entry <> 'RECONCILIATION_REQUIRED' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'LEGACY_PARTIAL_FILL_REQUIRES_RECONCILIATION',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    -- Target-specific row invariants
    IF v_target_entry IN ('PARTIALLY_FILLED', 'FILLED') THEN
        IF v_row.entry_qty IS NULL OR v_row.entry_qty <= 0 OR v_row.entry_qty >= 'Infinity'::NUMERIC THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'INVALID_ORIG_QTY_DB',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;

        IF v_target_entry = 'PARTIALLY_FILLED' THEN
            IF p_executed_qty >= v_row.entry_qty
               OR (v_row.entry_qty - p_executed_qty) < p_step_size THEN
                RETURN jsonb_build_object(
                    'status', 'INVALID_STATE',
                    'reason', 'EXEC_QTY_NOT_PARTIAL',
                    'entry_order_id', v_row.entry_order_id
                );
            END IF;
        ELSIF v_target_entry = 'FILLED' THEN
            IF p_executed_qty > v_row.entry_qty
               OR (v_row.entry_qty - p_executed_qty) >= p_step_size THEN
                RETURN jsonb_build_object(
                    'status', 'INVALID_STATE',
                    'reason', 'INVALID_FILLED_EXEC_QTY',
                    'entry_order_id', v_row.entry_order_id
                );
            END IF;
        END IF;
    ELSIF v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        IF v_cur_entry = 'PARTIALLY_FILLED'
           OR COALESCE(v_row.entry_executed_qty, 0) > 0
           OR COALESCE(v_row.entry_executed_quote_idr, 0) > 0
           OR v_row.entry_fill_price IS NOT NULL
           OR v_row.entry_fill_time IS NOT NULL THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'TERMINAL_ZERO_FILL_BLOCKED',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    -- Resolve atomic (v_next_exec_qty, v_next_exec_quote) tuple
    IF v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        v_next_exec_qty   := 0;
        v_next_exec_quote := 0;
        v_next_fill_price := v_row.entry_fill_price;
        v_next_fill_time  := v_row.entry_fill_time;
        v_db_oco_val      := NULL;
    ELSIF p_executed_qty IS NULL THEN
        v_next_exec_qty   := v_row.entry_executed_qty;
        v_next_exec_quote := v_row.entry_executed_quote_idr;
        v_next_fill_price := v_row.entry_fill_price;
        v_next_fill_time  := COALESCE(p_entry_fill_time, v_row.entry_fill_time);
        v_db_oco_val      := v_target_oco;
    ELSE
        v_next_exec_qty   := p_executed_qty;
        v_next_exec_quote := p_executed_quote_idr;
        v_next_fill_price := COALESCE(p_entry_fill_price, v_row.entry_fill_price);
        v_next_fill_time  := CASE
            WHEN v_target_entry = 'FILLED' AND v_target_oco = 'RECONCILIATION_REQUIRED' AND (p_entry_fill_time IS NULL OR p_entry_fill_time <= 0)
                 THEN NULL
            ELSE COALESCE(p_entry_fill_time, v_row.entry_fill_time)
        END;
        v_db_oco_val      := v_target_oco;
    END IF;

    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'transition_tokocrypto_phase_a_entry', true);
    UPDATE public."Toko_Crypto_Spot"
       SET entry_status             = v_target_entry,
           exit_status              = v_target_exit,
           oco_state                = v_db_oco_val,
           entry_executed_qty       = v_next_exec_qty,
           entry_executed_quote_idr = v_next_exec_quote,
           entry_fill_price         = v_next_fill_price,
           entry_fill_time          = v_next_fill_time,
           exit_reason              = COALESCE(p_exit_reason, exit_reason),
           raw_entry_order          = COALESCE(p_raw_entry_order, raw_entry_order),
           raw_exit_detail          = COALESCE(p_raw_exit_detail, raw_exit_detail),
           updated_at               = v_now
     WHERE id = v_row.id
       AND entry_order_id = v_oid
       AND COALESCE(entry_status, '') IS NOT DISTINCT FROM COALESCE(v_row.entry_status, '')
       AND COALESCE(exit_status, '') = 'OPEN'
       AND COALESCE(oco_state, '') = ''
       AND entry_cancel_token IS NULL
       AND oco_claim_token IS NULL;

    GET DIAGNOSTICS v_updated = ROW_COUNT;
    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', '', true);
    IF v_updated <> 1 THEN
        RETURN jsonb_build_object(
            'status', 'STATE_MISMATCH',
            'reason', 'CONCURRENT_STATE_CHANGE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'UPDATED',
        'entry_order_id', v_row.entry_order_id,
        'previous_entry_status', v_cur_entry,
        'current_entry_status', v_target_entry,
        'current_exit_status', v_target_exit,
        'current_oco_state', v_db_oco_val,
        'current_executed_qty', v_next_exec_qty,
        'current_executed_quote_idr', v_next_exec_quote,
        'updated_at', v_now
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- 6. RPC 2: claim_tokocrypto_stale_entry_cancel
-- Atomically acquires an exclusive lease (ENTRY_CANCEL_PENDING) to cancel a
-- stale working NEW entry order. Evaluates clock_timestamp() strictly post-lock.
-- Never returns an active token to a non-owner.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.claim_tokocrypto_stale_entry_cancel(
    p_entry_order_id TEXT,
    p_owner TEXT,
    p_lease_ttl_sec INT DEFAULT 60
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid        TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_owner      TEXT := NULLIF(BTRIM(COALESCE(p_owner, '')), '');
    v_row        public."Toko_Crypto_Spot"%ROWTYPE;
    v_now        TIMESTAMPTZ;
    v_expires_at TIMESTAMPTZ;
    v_token      TEXT;
    v_cur_entry  TEXT;
    v_cur_exit   TEXT;
    v_cur_oco    TEXT;
    v_updated    INT := 0;
BEGIN
    IF v_oid IS NULL OR v_owner IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_ARGUMENTS',
            'entry_order_id', COALESCE(v_oid, '')
        );
    END IF;

    IF p_lease_ttl_sec IS NULL OR p_lease_ttl_sec < 1 OR p_lease_ttl_sec > 300 THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_TTL',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_oid = '926294631' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_oid LIKE 'SUBMITTING_%' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'UNCONFIRMED_SUBMISSION_PLACEHOLDER',
            'entry_order_id', v_oid
        );
    END IF;

    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR UPDATE;

    v_now := pg_catalog.clock_timestamp();

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    v_cur_entry := UPPER(BTRIM(COALESCE(v_row.entry_status, '')));
    v_cur_exit  := UPPER(BTRIM(COALESCE(v_row.exit_status, '')));
    v_cur_oco   := UPPER(BTRIM(COALESCE(v_row.oco_state, '')));

    -- If already claimed, return ALREADY_CLAIMED without exposing entry_cancel_token
    IF v_cur_entry = 'ENTRY_CANCEL_PENDING' OR v_row.entry_cancel_token IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'ALREADY_CLAIMED',
            'reason', 'CANCEL_LEASE_ALREADY_PENDING',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status,
            'owner', v_row.entry_cancel_owner,
            'claimed_at', v_row.entry_cancel_claimed_at,
            'expires_at', v_row.entry_cancel_expires_at
        );
    END IF;

    IF v_cur_entry <> 'NEW'
       OR v_cur_exit <> 'OPEN'
       OR v_cur_oco <> ''
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '') IS NOT NULL
       OR v_row.oco_claimed_at IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_owner, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '') IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'NOT_ELIGIBLE_FOR_CANCEL_CLAIM',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status,
            'current_exit_status', v_row.exit_status,
            'current_oco_state', v_row.oco_state
        );
    END IF;

    IF v_row.entry_qty IS NULL OR v_row.entry_qty <= 0 OR v_row.entry_qty >= 'Infinity'::NUMERIC THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'INVALID_ORIG_QTY_DB',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF COALESCE(v_row.entry_executed_qty, 0) <> 0
       OR COALESCE(v_row.entry_executed_quote_idr, 0) <> 0
       OR v_row.entry_fill_price IS NOT NULL
       OR v_row.entry_fill_time IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'FILL_METADATA_PRESENT',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    v_token      := pg_catalog.gen_random_uuid()::TEXT;
    v_expires_at := v_now + pg_catalog.make_interval(secs => p_lease_ttl_sec);

    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'claim_tokocrypto_stale_entry_cancel', true);
    UPDATE public."Toko_Crypto_Spot"
       SET entry_status            = 'ENTRY_CANCEL_PENDING',
           entry_cancel_token      = v_token,
           entry_cancel_owner      = v_owner,
           entry_cancel_claimed_at = v_now,
           entry_cancel_ttl_sec    = p_lease_ttl_sec,
           entry_cancel_expires_at = v_expires_at,
           updated_at              = v_now
     WHERE id = v_row.id
       AND entry_order_id = v_oid
       AND entry_status = 'NEW'
       AND exit_status = 'OPEN'
       AND COALESCE(oco_state, '') = ''
       AND entry_cancel_token IS NULL
       AND oco_claim_token IS NULL;

    GET DIAGNOSTICS v_updated = ROW_COUNT;
    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', '', true);
    IF v_updated <> 1 THEN
        RETURN jsonb_build_object(
            'status', 'ALREADY_CLAIMED',
            'reason', 'CONCURRENT_CLAIM_CONFLICT',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'CLAIMED',
        'entry_order_id', v_row.entry_order_id,
        'previous_entry_status', 'NEW',
        'current_entry_status', 'ENTRY_CANCEL_PENDING',
        'cancel_token', v_token,
        'owner', v_owner,
        'claimed_at', v_now,
        'lease_ttl_sec', p_lease_ttl_sec,
        'expires_at', v_expires_at
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- 7. RPC 3: verify_tokocrypto_stale_entry_cancel
-- Read-only pre-POST verification of an active cancel lease using post-lock
-- clock_timestamp() and row-persisted entry_cancel_expires_at.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.verify_tokocrypto_stale_entry_cancel(
    p_entry_order_id TEXT,
    p_cancel_token TEXT,
    p_min_remaining_sec INT DEFAULT 15
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid        TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_token      TEXT := NULLIF(BTRIM(COALESCE(p_cancel_token, '')), '');
    v_row        public."Toko_Crypto_Spot"%ROWTYPE;
    v_now        TIMESTAMPTZ;
    v_rem_sec    NUMERIC;
BEGIN
    IF v_oid IS NULL OR v_token IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_ARGUMENTS',
            'entry_order_id', COALESCE(v_oid, '')
        );
    END IF;

    IF p_min_remaining_sec IS NULL OR p_min_remaining_sec < 1 OR p_min_remaining_sec > 240 THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_MIN_REMAINING_SEC',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_oid = '926294631' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_oid
        );
    END IF;

    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR SHARE;

    v_now := pg_catalog.clock_timestamp();

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF UPPER(BTRIM(COALESCE(v_row.entry_status, ''))) <> 'ENTRY_CANCEL_PENDING'
       OR UPPER(BTRIM(COALESCE(v_row.exit_status, ''))) <> 'OPEN'
       OR UPPER(BTRIM(COALESCE(v_row.oco_state, ''))) <> ''
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '') IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'NOT_IN_ENTRY_CANCEL_PENDING',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status
        );
    END IF;

    IF v_row.entry_cancel_token IS NULL OR v_row.entry_cancel_token <> v_token THEN
        RETURN jsonb_build_object(
            'status', 'STALE_OWNER',
            'reason', 'CANCEL_TOKEN_MISMATCH',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF v_row.entry_cancel_expires_at IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'MISSING_LEASE_EXPIRY',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    v_rem_sec := EXTRACT(EPOCH FROM (v_row.entry_cancel_expires_at - v_now));

    IF v_now >= v_row.entry_cancel_expires_at OR v_rem_sec <= 0 THEN
        RETURN jsonb_build_object(
            'status', 'LEASE_EXPIRED',
            'reason', 'CANCEL_LEASE_EXPIRED',
            'entry_order_id', v_row.entry_order_id,
            'remaining_sec', v_rem_sec,
            'expires_at', v_row.entry_cancel_expires_at
        );
    END IF;

    IF v_rem_sec < p_min_remaining_sec THEN
        RETURN jsonb_build_object(
            'status', 'LEASE_EXPIRING',
            'reason', 'REMAINING_LEASE_BELOW_MINIMUM',
            'entry_order_id', v_row.entry_order_id,
            'remaining_sec', v_rem_sec,
            'min_remaining_sec', p_min_remaining_sec,
            'expires_at', v_row.entry_cancel_expires_at
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'VALID',
        'valid', TRUE,
        'entry_order_id', v_row.entry_order_id,
        'remaining_sec', v_rem_sec,
        'expires_at', v_row.entry_cancel_expires_at
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- 8. RPC 4: reclaim_tokocrypto_stale_entry_cancel
-- Atomically rotates entry_cancel_token (T1 -> T2) when an ENTRY_CANCEL_PENDING
-- lease has expired according to post-lock clock_timestamp() >= entry_cancel_expires_at.
-- Never returns the existing owner's token when LEASE_ACTIVE.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.reclaim_tokocrypto_stale_entry_cancel(
    p_entry_order_id TEXT,
    p_new_owner TEXT,
    p_new_lease_ttl_sec INT DEFAULT 60
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid            TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_new_owner      TEXT := NULLIF(BTRIM(COALESCE(p_new_owner, '')), '');
    v_row            public."Toko_Crypto_Spot"%ROWTYPE;
    v_now            TIMESTAMPTZ;
    v_new_expires_at TIMESTAMPTZ;
    v_new_token      TEXT;
    v_rem_sec        NUMERIC;
    v_new_count      INT;
    v_updated        INT := 0;
BEGIN
    IF v_oid IS NULL OR v_new_owner IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_ARGUMENTS',
            'entry_order_id', COALESCE(v_oid, '')
        );
    END IF;

    IF p_new_lease_ttl_sec IS NULL OR p_new_lease_ttl_sec < 1 OR p_new_lease_ttl_sec > 300 THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_TTL',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_oid = '926294631' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_oid
        );
    END IF;

    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR UPDATE;

    v_now := pg_catalog.clock_timestamp();

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF UPPER(BTRIM(COALESCE(v_row.entry_status, ''))) <> 'ENTRY_CANCEL_PENDING'
       OR UPPER(BTRIM(COALESCE(v_row.exit_status, ''))) <> 'OPEN'
       OR UPPER(BTRIM(COALESCE(v_row.oco_state, ''))) <> ''
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '') IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'NOT_IN_ENTRY_CANCEL_PENDING',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status
        );
    END IF;

    IF v_row.entry_cancel_expires_at IS NULL OR v_row.entry_cancel_token IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'CORRUPT_CANCEL_LEASE_METADATA',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    -- Evaluate expiry of the existing lease strictly against row-persisted entry_cancel_expires_at
    IF v_now < v_row.entry_cancel_expires_at THEN
        v_rem_sec := EXTRACT(EPOCH FROM (v_row.entry_cancel_expires_at - v_now));
        RETURN jsonb_build_object(
            'status', 'LEASE_ACTIVE',
            'reason', 'CANCEL_LEASE_NOT_EXPIRED',
            'entry_order_id', v_row.entry_order_id,
            'remaining_sec', v_rem_sec,
            'expires_at', v_row.entry_cancel_expires_at,
            'current_owner', v_row.entry_cancel_owner
        );
    END IF;

    LOOP
        v_new_token := pg_catalog.gen_random_uuid()::TEXT;
        EXIT WHEN v_new_token <> v_row.entry_cancel_token;
    END LOOP;

    v_new_expires_at := v_now + pg_catalog.make_interval(secs => p_new_lease_ttl_sec);
    v_new_count      := COALESCE(v_row.entry_cancel_reclaim_count, 0) + 1;

    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'reclaim_tokocrypto_stale_entry_cancel', true);
    UPDATE public."Toko_Crypto_Spot"
       SET entry_cancel_token         = v_new_token,
           entry_cancel_owner         = v_new_owner,
           entry_cancel_claimed_at    = v_now,
           entry_cancel_ttl_sec       = p_new_lease_ttl_sec,
           entry_cancel_expires_at    = v_new_expires_at,
           entry_cancel_reclaim_count = v_new_count,
           updated_at                 = v_now
     WHERE id = v_row.id
       AND entry_order_id = v_oid
       AND entry_status = 'ENTRY_CANCEL_PENDING'
       AND exit_status = 'OPEN'
       AND COALESCE(oco_state, '') = ''
       AND entry_cancel_token IS NOT DISTINCT FROM v_row.entry_cancel_token
       AND entry_cancel_expires_at IS NOT DISTINCT FROM v_row.entry_cancel_expires_at;

    GET DIAGNOSTICS v_updated = ROW_COUNT;
    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', '', true);
    IF v_updated <> 1 THEN
        RETURN jsonb_build_object(
            'status', 'LEASE_ACTIVE',
            'reason', 'CONCURRENT_RECLAIM_CONFLICT',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'RECLAIMED',
        'entry_order_id', v_row.entry_order_id,
        'cancel_token', v_new_token,
        'owner', v_new_owner,
        'claimed_at', v_now,
        'lease_ttl_sec', p_new_lease_ttl_sec,
        'expires_at', v_new_expires_at,
        'reclaim_count', v_new_count
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- 9. RPC 5: finalize_tokocrypto_stale_entry_cancel
-- Token-fenced finalization of an ENTRY_CANCEL_PENDING lease.
-- Rejects stale tokens with STALE_OWNER and 0 mutations. Forbids reverting to NEW.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.finalize_tokocrypto_stale_entry_cancel(
    p_entry_order_id TEXT,
    p_cancel_token TEXT,
    p_target_entry_status TEXT,
    p_target_exit_status TEXT DEFAULT 'OPEN',
    p_target_oco_state TEXT DEFAULT NULL,
    p_executed_qty NUMERIC DEFAULT NULL,
    p_executed_quote_idr NUMERIC DEFAULT NULL,
    p_entry_fill_price NUMERIC DEFAULT NULL,
    p_entry_fill_time BIGINT DEFAULT NULL,
    p_step_size NUMERIC DEFAULT NULL,
    p_fee_verified BOOLEAN DEFAULT FALSE,
    p_exchange_verified_zero_fill BOOLEAN DEFAULT FALSE,
    p_exit_reason TEXT DEFAULT NULL,
    p_raw_entry_order JSONB DEFAULT NULL,
    p_raw_exit_detail JSONB DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid            TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_token          TEXT := NULLIF(BTRIM(COALESCE(p_cancel_token, '')), '');
    v_target_entry   TEXT := UPPER(BTRIM(COALESCE(p_target_entry_status, '')));
    v_target_exit    TEXT := UPPER(BTRIM(COALESCE(p_target_exit_status, '')));
    v_target_oco_raw TEXT := BTRIM(COALESCE(p_target_oco_state, ''));
    v_target_oco     TEXT := UPPER(v_target_oco_raw);
    v_row            public."Toko_Crypto_Spot"%ROWTYPE;
    v_now            TIMESTAMPTZ;
    v_next_exec_qty   NUMERIC;
    v_next_exec_quote NUMERIC;
    v_next_fill_price NUMERIC;
    v_next_fill_time  BIGINT;
    v_db_oco_val      TEXT;
    v_updated         INT := 0;
BEGIN
    IF v_oid IS NULL OR v_token IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_ARGUMENTS',
            'entry_order_id', COALESCE(v_oid, '')
        );
    END IF;

    IF v_oid = '926294631' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_oid
        );
    END IF;

    -- Validate allowed finalize target triples (NEW is strictly forbidden)
    IF NOT (
        (v_target_entry = 'PARTIALLY_FILLED' AND v_target_exit = 'OPEN' AND v_target_oco = '')
        OR (v_target_entry = 'FILLED' AND v_target_exit = 'OPEN' AND v_target_oco IN ('OCO_NOT_ATTEMPTED', 'RECONCILIATION_REQUIRED'))
        OR (v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') AND v_target_exit = v_target_entry AND v_target_oco = '')
        OR (v_target_entry = 'RECONCILIATION_REQUIRED' AND v_target_exit = 'OPEN' AND v_target_oco = 'RECONCILIATION_REQUIRED')
    ) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'DISALLOWED_STATE_COMBINATION',
            'entry_order_id', v_oid,
            'target_entry_status', v_target_entry,
            'target_exit_status', v_target_exit,
            'target_oco_state', v_target_oco
        );
    END IF;

    -- Input numeric finiteness, sign, scale & overflow guards
    IF (v_target_entry IN ('FILLED', 'PARTIALLY_FILLED')
        AND (p_step_size IS NULL OR p_step_size <= 0 OR p_step_size >= 'Infinity'::NUMERIC))
       OR (p_step_size IS NOT NULL AND (p_step_size <= 0 OR p_step_size >= 'Infinity'::NUMERIC)) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_STEP_SIZE',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_qty IS NOT NULL
       AND (p_executed_qty < 0 OR p_executed_qty >= 'Infinity'::NUMERIC) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_EXEC_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_quote_idr IS NOT NULL
       AND (p_executed_quote_idr < 0 OR p_executed_quote_idr >= 'Infinity'::NUMERIC) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_EXEC_QUOTE',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_entry_fill_price IS NOT NULL
       AND (p_entry_fill_price <= 0
            OR p_entry_fill_price >= 'Infinity'::NUMERIC
            OR p_entry_fill_price >= 100000000000000000000::NUMERIC
            OR pg_catalog.scale(p_entry_fill_price) > 10) THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_FILL_PRICE',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_qty IS NULL AND p_executed_quote_idr IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'UNPAIRED_QUOTE_WITHOUT_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_qty IS NULL AND p_entry_fill_price IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'UNPAIRED_FILL_PRICE_WITHOUT_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    IF p_executed_qty IS NOT NULL AND p_executed_qty <= 0 AND p_entry_fill_price IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'FILL_PRICE_REQUIRES_POSITIVE_EXEC_QTY',
            'entry_order_id', v_oid
        );
    END IF;

    IF (p_executed_qty = 0 AND p_executed_quote_idr IS NOT NULL AND p_executed_quote_idr > 0)
       OR (p_executed_qty > 0 AND p_executed_quote_idr IS NOT NULL AND p_executed_quote_idr <= 0) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'INCOMING_QTY_QUOTE_SIGN_MISMATCH',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_target_entry = 'PARTIALLY_FILLED' THEN
        IF p_executed_qty IS NULL OR p_executed_qty <= 0
           OR p_executed_quote_idr IS NULL OR p_executed_quote_idr <= 0
           OR p_entry_fill_price IS NULL THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'MISSING_PAIRED_FILL_EVIDENCE',
                'entry_order_id', v_oid
            );
        END IF;
    ELSIF v_target_entry = 'FILLED' THEN
        IF p_executed_qty IS NULL OR p_executed_qty <= 0
           OR p_executed_quote_idr IS NULL OR p_executed_quote_idr <= 0
           OR p_entry_fill_price IS NULL THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'MISSING_PAIRED_FILL_EVIDENCE',
                'entry_order_id', v_oid
            );
        END IF;
        IF v_target_oco = 'OCO_NOT_ATTEMPTED' THEN
            IF COALESCE(p_fee_verified, FALSE) IS NOT TRUE
               OR p_entry_fill_time IS NULL
               OR p_entry_fill_time <= 0 THEN
                RETURN jsonb_build_object(
                    'status', 'INVALID_STATE',
                    'reason', 'OCO_HANDOFF_UNVERIFIED',
                    'entry_order_id', v_oid
                );
            END IF;
        END IF;
    ELSIF v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        IF COALESCE(p_executed_qty, 0) <> 0
           OR COALESCE(p_executed_quote_idr, 0) <> 0
           OR p_entry_fill_price IS NOT NULL
           OR COALESCE(p_exchange_verified_zero_fill, FALSE) IS NOT TRUE THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'TERMINAL_ZERO_FILL_BLOCKED',
                'entry_order_id', v_oid
            );
        END IF;
    END IF;

    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR UPDATE;

    v_now := pg_catalog.clock_timestamp();

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    -- Active token ownership verification (never returns stored token on failure)
    IF UPPER(BTRIM(COALESCE(v_row.entry_status, ''))) <> 'ENTRY_CANCEL_PENDING'
       OR v_row.entry_cancel_token IS NULL
       OR v_row.entry_cancel_token <> v_token THEN
        RETURN jsonb_build_object(
            'status', 'STALE_OWNER',
            'reason', 'CANCEL_TOKEN_MISMATCH_OR_NOT_PENDING',
            'entry_order_id', v_row.entry_order_id,
            'current_entry_status', v_row.entry_status
        );
    END IF;

    IF UPPER(BTRIM(COALESCE(v_row.exit_status, ''))) <> 'OPEN'
       OR UPPER(BTRIM(COALESCE(v_row.oco_state, ''))) <> ''
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '') IS NOT NULL
       OR v_row.oco_claimed_at IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_owner, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '') IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'ACTIVE_OCO_CLAIM_OR_EXIT_NOT_OPEN',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    -- Stored row corruption check
    IF (v_row.entry_executed_qty IS NULL AND v_row.entry_executed_quote_idr IS NOT NULL)
       OR (v_row.entry_executed_qty IS NOT NULL AND (v_row.entry_executed_qty < 0 OR v_row.entry_executed_qty >= 'Infinity'::NUMERIC))
       OR (v_row.entry_executed_quote_idr IS NOT NULL AND (v_row.entry_executed_quote_idr < 0 OR v_row.entry_executed_quote_idr >= 'Infinity'::NUMERIC))
       OR (v_row.entry_fill_price IS NOT NULL AND (v_row.entry_fill_price <= 0 OR v_row.entry_fill_price >= 'Infinity'::NUMERIC)) THEN
        IF v_target_entry <> 'RECONCILIATION_REQUIRED' THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'CORRUPT_STORED_QTY_QUOTE_PAIR',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    -- Monotonicity & atomic pairing checks
    IF v_row.entry_executed_qty IS NOT NULL
       AND v_row.entry_executed_qty >= 0 AND v_row.entry_executed_qty < 'Infinity'::NUMERIC
       AND p_executed_qty IS NOT NULL
       AND p_executed_qty < v_row.entry_executed_qty THEN
        RETURN jsonb_build_object(
            'status', 'STALE_EXEC_QTY',
            'reason', 'EXECUTED_QTY_REGRESSION',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF v_row.entry_executed_quote_idr IS NOT NULL
       AND v_row.entry_executed_quote_idr >= 0 AND v_row.entry_executed_quote_idr < 'Infinity'::NUMERIC
       AND p_executed_quote_idr IS NOT NULL
       AND p_executed_quote_idr < v_row.entry_executed_quote_idr THEN
        RETURN jsonb_build_object(
            'status', 'STALE_QUOTE_QTY',
            'reason', 'EXECUTED_QUOTE_REGRESSION',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    -- Reject any one-sided quote omission when a paired quote already exists on the row
    IF v_row.entry_executed_quote_idr IS NOT NULL
       AND p_executed_qty IS NOT NULL
       AND p_executed_quote_idr IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', CASE
                WHEN v_row.entry_executed_qty IS NULL OR p_executed_qty <> v_row.entry_executed_qty
                    THEN 'MISSING_PAIRED_QUOTE_FOR_QTY_ADVANCE'
                ELSE 'MISSING_PAIRED_QUOTE_FOR_EXISTING_PAIR'
            END,
            'entry_order_id', v_row.entry_order_id,
            'current_executed_qty', v_row.entry_executed_qty,
            'current_executed_quote_idr', v_row.entry_executed_quote_idr,
            'requested_executed_qty', p_executed_qty
        );
    END IF;

    IF v_row.entry_executed_qty IS NOT NULL AND v_row.entry_executed_qty < 'Infinity'::NUMERIC
       AND v_row.entry_executed_quote_idr IS NOT NULL AND v_row.entry_executed_quote_idr < 'Infinity'::NUMERIC
       AND p_executed_qty IS NOT NULL THEN
        IF p_executed_qty = v_row.entry_executed_qty
           AND p_executed_quote_idr IS NOT NULL
           AND p_executed_quote_idr <> v_row.entry_executed_quote_idr THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'QTY_UNCHANGED_QUOTE_CHANGED',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
        IF p_executed_qty > v_row.entry_executed_qty
           AND (p_executed_quote_idr IS NULL OR p_executed_quote_idr <= v_row.entry_executed_quote_idr) THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'QTY_INCREASED_WITHOUT_QUOTE_INCREASE',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    -- Fill price immutability (applies to BOTH paired rows AND incomplete reconciliation rows where quote IS NULL)
    IF v_row.entry_fill_price IS NOT NULL AND p_executed_qty IS NOT NULL THEN
        IF p_entry_fill_price IS NOT NULL
           AND p_entry_fill_price <> v_row.entry_fill_price
           AND (v_row.entry_executed_qty IS NOT NULL AND p_executed_qty = v_row.entry_executed_qty)
           AND (p_executed_quote_idr IS NOT DISTINCT FROM v_row.entry_executed_quote_idr) THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'FILL_PRICE_CHANGED_WITHOUT_EXECUTION_ADVANCE',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
        IF p_entry_fill_price IS NULL
           AND (
               v_row.entry_executed_qty IS NULL
               OR p_executed_qty > v_row.entry_executed_qty
               OR (p_executed_quote_idr IS NOT NULL AND (v_row.entry_executed_quote_idr IS NULL OR p_executed_quote_idr > v_row.entry_executed_quote_idr))
           ) THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'MISSING_FILL_PRICE_FOR_EXECUTION_UPDATE',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    IF v_row.entry_qty IS NOT NULL AND v_row.entry_qty > 0 AND v_row.entry_qty < 'Infinity'::NUMERIC
       AND p_executed_qty IS NOT NULL AND p_executed_qty > v_row.entry_qty THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXEC_QTY_EXCEEDS_ORIG_QTY',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF v_target_entry IN ('PARTIALLY_FILLED', 'FILLED') THEN
        IF v_row.entry_qty IS NULL OR v_row.entry_qty <= 0 OR v_row.entry_qty >= 'Infinity'::NUMERIC THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'INVALID_ORIG_QTY_DB',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
        IF v_target_entry = 'PARTIALLY_FILLED' THEN
            IF p_executed_qty >= v_row.entry_qty
               OR (v_row.entry_qty - p_executed_qty) < p_step_size THEN
                RETURN jsonb_build_object(
                    'status', 'INVALID_STATE',
                    'reason', 'EXEC_QTY_NOT_PARTIAL',
                    'entry_order_id', v_row.entry_order_id
                );
            END IF;
        ELSIF v_target_entry = 'FILLED' THEN
            IF p_executed_qty > v_row.entry_qty
               OR (v_row.entry_qty - p_executed_qty) >= p_step_size THEN
                RETURN jsonb_build_object(
                    'status', 'INVALID_STATE',
                    'reason', 'INVALID_FILLED_EXEC_QTY',
                    'entry_order_id', v_row.entry_order_id
                );
            END IF;
        END IF;
    ELSIF v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        IF COALESCE(v_row.entry_executed_qty, 0) > 0
           OR COALESCE(v_row.entry_executed_quote_idr, 0) > 0
           OR v_row.entry_fill_price IS NOT NULL
           OR v_row.entry_fill_time IS NOT NULL THEN
            RETURN jsonb_build_object(
                'status', 'INVALID_STATE',
                'reason', 'TERMINAL_ZERO_FILL_BLOCKED',
                'entry_order_id', v_row.entry_order_id
            );
        END IF;
    END IF;

    IF v_target_entry IN ('CANCELED', 'REJECTED', 'EXPIRED') THEN
        v_next_exec_qty   := 0;
        v_next_exec_quote := 0;
        v_next_fill_price := v_row.entry_fill_price;
        v_next_fill_time  := v_row.entry_fill_time;
        v_db_oco_val      := NULL;
    ELSIF p_executed_qty IS NULL THEN
        v_next_exec_qty   := v_row.entry_executed_qty;
        v_next_exec_quote := v_row.entry_executed_quote_idr;
        v_next_fill_price := v_row.entry_fill_price;
        v_next_fill_time  := COALESCE(p_entry_fill_time, v_row.entry_fill_time);
        v_db_oco_val      := v_target_oco;
    ELSE
        v_next_exec_qty   := p_executed_qty;
        v_next_exec_quote := p_executed_quote_idr;
        v_next_fill_price := COALESCE(p_entry_fill_price, v_row.entry_fill_price);
        v_next_fill_time  := CASE
            WHEN v_target_entry = 'FILLED' AND v_target_oco = 'RECONCILIATION_REQUIRED' AND (p_entry_fill_time IS NULL OR p_entry_fill_time <= 0)
                 THEN NULL
            ELSE COALESCE(p_entry_fill_time, v_row.entry_fill_time)
        END;
        v_db_oco_val      := v_target_oco;
    END IF;

    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', 'finalize_tokocrypto_stale_entry_cancel', true);
    UPDATE public."Toko_Crypto_Spot"
       SET entry_status             = v_target_entry,
           exit_status              = v_target_exit,
           oco_state                = v_db_oco_val,
           entry_executed_qty       = v_next_exec_qty,
           entry_executed_quote_idr = v_next_exec_quote,
           entry_fill_price         = v_next_fill_price,
           entry_fill_time          = v_next_fill_time,
           exit_reason              = COALESCE(p_exit_reason, exit_reason),
           raw_entry_order          = COALESCE(p_raw_entry_order, raw_entry_order),
           raw_exit_detail          = COALESCE(p_raw_exit_detail, raw_exit_detail),
           entry_cancel_token       = NULL,
           entry_cancel_owner       = NULL,
           entry_cancel_claimed_at  = NULL,
           entry_cancel_ttl_sec     = NULL,
           entry_cancel_expires_at  = NULL,
           updated_at               = v_now
     WHERE id = v_row.id
       AND entry_order_id = v_oid
       AND entry_status = 'ENTRY_CANCEL_PENDING'
       AND exit_status = 'OPEN'
       AND COALESCE(oco_state, '') = ''
       AND entry_cancel_token = v_token
       AND oco_claim_token IS NULL;

    GET DIAGNOSTICS v_updated = ROW_COUNT;
    PERFORM pg_catalog.set_config('tokocrypto.phase_a_rpc_active', '', true);
    IF v_updated <> 1 THEN
        RETURN jsonb_build_object(
            'status', 'STALE_OWNER',
            'reason', 'CONCURRENT_FINALIZE_CONFLICT',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'FINALIZED',
        'entry_order_id', v_row.entry_order_id,
        'current_entry_status', v_target_entry,
        'current_exit_status', v_target_exit,
        'current_oco_state', v_db_oco_val,
        'current_executed_qty', v_next_exec_qty,
        'current_executed_quote_idr', v_next_exec_quote,
        'reclaim_count', v_row.entry_cancel_reclaim_count,
        'updated_at', v_now
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- 10. Dedicated Phase A Writer Role, Least-Privilege Column/RLS Grants,
--     Atomic Ownership Transfer & Fail-Closed Security Assertions
-- ---------------------------------------------------------------------------
-- Security Model (Stage 1.5 / Stage 1.6 / Stage 1.6.1 Option A):
--   - `tokocrypto_phase_a_writer` is a dedicated NOLOGIN, NOSUPERUSER, NOCREATEDB,
--     NOCREATEROLE, NOBYPASSRLS, NOINHERIT role that owns ONLY the four mutating
--     Phase A SECURITY DEFINER RPCs.
--   - Writer Membership Policy:
--       * Superuser migrations leave ZERO rows in `pg_auth_members` for `tokocrypto_phase_a_writer`.
--       * Non-superuser CREATEROLE migrations temporarily grant `INHERIT TRUE, SET TRUE`
--         only for ownership transfer / ACL setup (and rerun `CREATE OR REPLACE FUNCTION`)
--         and revoke it before commit, leaving at rest ONLY PostgreSQL 16+'s bootstrap
--         `admin_option = TRUE, inherit_option = FALSE, set_option = FALSE` row for that
--         migration administrator, with zero non-superuser transitive members.
--       * Any unexpected direct or transitive membership fails closed without silent removal.
--   - Function EXECUTE ACL Policy:
--       * All 5 Phase A RPCs are verified via `aclexplode(COALESCE(proacl, acldefault('f', proowner)))`
--         to grant `EXECUTE` ONLY to `{proowner, service_role}` (with `is_grantable = FALSE`
--         on `service_role` and `PUBLIC` revoked).
--       * `enforce_tokocrypto_phase_a_ownership_immutability()` remains `SECURITY INVOKER`,
--         non-writer-owned, with `EXECUTE` restricted strictly to `{proowner}`.
--       * Any unexpected grantee (including arbitrary roles or `ALTER DEFAULT PRIVILEGES`)
--         fails closed and rolls back the entire transaction.
DO $$
DECLARE
    v_writer_oid          OID;
    v_rolsuper            BOOLEAN;
    v_rolinherit          BOOLEAN;
    v_rolcreaterole       BOOLEAN;
    v_rolcreatedb         BOOLEAN;
    v_rolcanlogin         BOOLEAN;
    v_rolbypassrls        BOOLEAN;
    v_cur_role_oid        OID := pg_catalog.to_regrole(current_user);
    v_service_role_oid    OID := pg_catalog.to_regrole('service_role');
    v_is_cur_super        BOOLEAN := FALSE;
    v_bad_member_detail   TEXT;
    v_bad_acl_detail      TEXT;
    v_bad_policy          TEXT;
    v_tbl_owner           OID;
    v_schema_owner        OID;
    v_db_owner            OID;
    v_needs_transfer      BOOLEAN := FALSE;
    v_phase_a_fn_count    INT := 0;
    v_owned_funcs         TEXT[];
    v_expected_funcs      TEXT[] := ARRAY[
        'public.claim_tokocrypto_stale_entry_cancel',
        'public.finalize_tokocrypto_stale_entry_cancel',
        'public.reclaim_tokocrypto_stale_entry_cancel',
        'public.transition_tokocrypto_phase_a_entry'
    ];
    v_bad_fn              TEXT;
    v_col                 TEXT;
    v_allowed_upd_cols    TEXT[] := ARRAY[
        'entry_status',
        'exit_status',
        'oco_state',
        'entry_executed_qty',
        'entry_executed_quote_idr',
        'entry_fill_price',
        'entry_fill_time',
        'exit_reason',
        'raw_entry_order',
        'raw_exit_detail',
        'entry_cancel_token',
        'entry_cancel_owner',
        'entry_cancel_claimed_at',
        'entry_cancel_ttl_sec',
        'entry_cancel_expires_at',
        'entry_cancel_reclaim_count',
        'updated_at'
    ];
BEGIN
    SELECT r.rolsuper INTO v_is_cur_super FROM pg_catalog.pg_roles r WHERE r.oid = v_cur_role_oid;
    SELECT n.nspowner INTO v_schema_owner FROM pg_catalog.pg_namespace n WHERE n.nspname = 'public';
    SELECT c.relowner INTO v_tbl_owner FROM pg_catalog.pg_class c WHERE c.oid = 'public."Toko_Crypto_Spot"'::regclass;
    SELECT d.datdba INTO v_db_owner FROM pg_catalog.pg_database d WHERE d.datname = current_database();

    -- 10.1 Provision or strictly validate `tokocrypto_phase_a_writer` role
    SELECT r.oid, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, r.rolcanlogin, r.rolbypassrls
      INTO v_writer_oid, v_rolsuper, v_rolinherit, v_rolcreaterole, v_rolcreatedb, v_rolcanlogin, v_rolbypassrls
      FROM pg_catalog.pg_roles r
     WHERE r.rolname = 'tokocrypto_phase_a_writer';

    IF v_writer_oid IS NULL THEN
        -- Prevent server-level createrole_self_grant settings from injecting SET/INHERIT onto
        -- the bootstrap ADMIN OPTION row when created by a non-superuser CREATEROLE admin.
        SET LOCAL createrole_self_grant = '';

        CREATE ROLE tokocrypto_phase_a_writer
            NOLOGIN
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOBYPASSRLS
            NOINHERIT;

        SELECT r.oid, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, r.rolcanlogin, r.rolbypassrls
          INTO v_writer_oid, v_rolsuper, v_rolinherit, v_rolcreaterole, v_rolcreatedb, v_rolcanlogin, v_rolbypassrls
          FROM pg_catalog.pg_roles r
         WHERE r.rolname = 'tokocrypto_phase_a_writer';
    END IF;

    IF v_writer_oid IS NULL
       OR v_rolsuper IS TRUE
       OR v_rolinherit IS TRUE
       OR v_rolcreaterole IS TRUE
       OR v_rolcreatedb IS TRUE
       OR v_rolcanlogin IS TRUE
       OR v_rolbypassrls IS TRUE THEN
        RAISE EXCEPTION
            'PHASE_A_WRITER_ROLE_INVALID: Role tokocrypto_phase_a_writer has forbidden attributes (super=%, inherit=%, createrole=%, createdb=%, login=%, bypassrls=%). Refusing silent repair.',
            v_rolsuper, v_rolinherit, v_rolcreaterole, v_rolcreatedb, v_rolcanlogin, v_rolbypassrls;
    END IF;

    -- Fail closed if writer role unexpectedly owns database, schema public, or canonical table
    IF v_schema_owner = v_writer_oid OR v_tbl_owner = v_writer_oid OR v_db_owner = v_writer_oid THEN
        RAISE EXCEPTION 'PHASE_A_WRITER_ROLE_INVALID: Role tokocrypto_phase_a_writer must never own database, schema public, or public."Toko_Crypto_Spot".';
    END IF;

    -- When no Section 1 rerun temporary grant is active, verify complete membership boundary immediately
    IF COALESCE(pg_catalog.current_setting('tokocrypto.phase_a_temp_writer_grant', true), '') = '' THEN
        WITH RECURSIVE writer_member_graph AS (
            SELECT
                1 AS depth,
                am.roleid,
                am.member,
                am.grantor,
                am.admin_option,
                am.inherit_option,
                am.set_option,
                ARRAY[am.roleid, am.member] AS role_path
              FROM pg_catalog.pg_auth_members am
             WHERE am.roleid = v_writer_oid

            UNION ALL

            SELECT
                g.depth + 1 AS depth,
                am.roleid,
                am.member,
                am.grantor,
                am.admin_option,
                am.inherit_option,
                am.set_option,
                g.role_path || am.member
              FROM writer_member_graph g
              JOIN pg_catalog.pg_auth_members am ON am.roleid = g.member
             WHERE NOT (am.member = ANY(g.role_path))
        )
        SELECT pg_catalog.format(
                   'depth=%s role=%s member=%s (super=%s, createrole=%s, login=%s) grantor=%s admin=%s inherit=%s set=%s',
                   g.depth,
                   pg_catalog.pg_get_userbyid(g.roleid),
                   m.rolname,
                   m.rolsuper,
                   m.rolcreaterole,
                   m.rolcanlogin,
                   pg_catalog.pg_get_userbyid(g.grantor),
                   g.admin_option,
                   g.inherit_option,
                   g.set_option
               )
          INTO v_bad_member_detail
          FROM writer_member_graph g
          JOIN pg_catalog.pg_roles m ON m.oid = g.member
         WHERE NOT COALESCE((
             (
                 g.depth = 1
                 AND m.rolsuper IS FALSE
                 AND m.rolcreaterole IS TRUE
                 AND (
                     m.oid = v_cur_role_oid
                     OR m.oid = v_schema_owner
                     OR m.oid = v_tbl_owner
                     OR m.oid = v_db_owner
                 )
                 AND m.rolname NOT IN (
                     'service_role', 'anon', 'authenticated',
                     'authenticator', 'pgrst_authenticator', 'public_reader'
                 )
                 AND g.admin_option IS TRUE
                 AND g.inherit_option IS FALSE
                 AND g.set_option IS FALSE
             )
             OR (
                 g.depth >= 2
                 AND m.rolsuper IS TRUE
             )
         ), FALSE)
         ORDER BY g.depth, m.rolname
         LIMIT 1;

        IF v_bad_member_detail IS NOT NULL THEN
            RAISE EXCEPTION
                'PHASE_A_WRITER_MEMBERSHIP_VIOLATION: Unexpected membership on tokocrypto_phase_a_writer (%). Refusing silent removal.',
                v_bad_member_detail;
        END IF;
    END IF;

    -- 10.2 Least-privilege schema, table, column-level UPDATE & scoped RLS policies
    REVOKE CREATE ON SCHEMA public FROM PUBLIC, anon, authenticated, service_role, tokocrypto_phase_a_writer;
    GRANT USAGE ON SCHEMA public TO tokocrypto_phase_a_writer;

    ALTER TABLE public."Toko_Crypto_Spot" ENABLE ROW LEVEL SECURITY;
    REVOKE ALL ON TABLE public."Toko_Crypto_Spot" FROM PUBLIC, anon, authenticated, tokocrypto_phase_a_writer;
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public."Toko_Crypto_Spot" TO service_role;

    -- Exact minimum table/column privileges required by the four mutating Phase A RPCs:
    --   - Table-level SELECT is required by `SELECT * INTO v_row ... FOR UPDATE`.
    --   - Column-level UPDATE on ONLY the 17 columns written by the four Phase A RPCs
    --     (also satisfies PostgreSQL's `FOR UPDATE` locking requirement without granting
    --     UPDATE on immutable identity/order-sizing or Phase B OCO/exit columns).
    GRANT SELECT ON TABLE public."Toko_Crypto_Spot" TO tokocrypto_phase_a_writer;
    GRANT UPDATE (
        entry_status,
        exit_status,
        oco_state,
        entry_executed_qty,
        entry_executed_quote_idr,
        entry_fill_price,
        entry_fill_time,
        exit_reason,
        raw_entry_order,
        raw_exit_detail,
        entry_cancel_token,
        entry_cancel_owner,
        entry_cancel_claimed_at,
        entry_cancel_ttl_sec,
        entry_cancel_expires_at,
        entry_cancel_reclaim_count,
        updated_at
    ) ON TABLE public."Toko_Crypto_Spot" TO tokocrypto_phase_a_writer;

    -- Fail closed if any pre-existing RLS policy exposes public."Toko_Crypto_Spot" to public/runtime roles
    SELECT pol.polname
      INTO v_bad_policy
      FROM pg_catalog.pg_policy pol
     WHERE pol.polrelid = 'public."Toko_Crypto_Spot"'::regclass
       AND pol.polname NOT IN ('tokocrypto_phase_a_writer_select', 'tokocrypto_phase_a_writer_update')
     LIMIT 1;

    IF v_bad_policy IS NOT NULL THEN
        RAISE EXCEPTION 'PHASE_A_RLS_POLICY_UNEXPECTED: Unexpected pre-existing RLS policy "%" on public."Toko_Crypto_Spot". Manual inspection required.', v_bad_policy;
    END IF;

    DROP POLICY IF EXISTS tokocrypto_phase_a_writer_select ON public."Toko_Crypto_Spot";
    CREATE POLICY tokocrypto_phase_a_writer_select
        ON public."Toko_Crypto_Spot"
        FOR SELECT
        TO tokocrypto_phase_a_writer
        USING (true);

    DROP POLICY IF EXISTS tokocrypto_phase_a_writer_update ON public."Toko_Crypto_Spot";
    CREATE POLICY tokocrypto_phase_a_writer_update
        ON public."Toko_Crypto_Spot"
        FOR UPDATE
        TO tokocrypto_phase_a_writer
        USING (true)
        WITH CHECK (true);

    -- 10.3 Least-privilege function ACLs & atomic ownership transfer of ONLY the 4 mutating Phase A RPCs
    REVOKE ALL ON FUNCTION public.enforce_tokocrypto_phase_a_ownership_immutability() FROM PUBLIC, anon, authenticated;
    REVOKE ALL ON FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) FROM PUBLIC, anon, authenticated;
    GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) TO service_role;

    IF NOT COALESCE(v_is_cur_super, FALSE) THEN
        EXECUTE pg_catalog.format(
            'GRANT tokocrypto_phase_a_writer TO %I WITH INHERIT TRUE, SET TRUE',
            current_user
        );
    END IF;

    SELECT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'public'
           AND p.proname IN (
               'transition_tokocrypto_phase_a_entry',
               'claim_tokocrypto_stale_entry_cancel',
               'reclaim_tokocrypto_stale_entry_cancel',
               'finalize_tokocrypto_stale_entry_cancel'
           )
           AND p.proowner <> v_writer_oid
    ) INTO v_needs_transfer;

    IF v_needs_transfer THEN
        -- Non-superuser ALTER FUNCTION ... OWNER TO requires temporary CREATE on schema public
        -- for the new owner role; revoked immediately inside the same atomic block.
        IF NOT COALESCE(v_is_cur_super, FALSE) THEN
            GRANT CREATE ON SCHEMA public TO tokocrypto_phase_a_writer;
        END IF;

        ALTER FUNCTION public.transition_tokocrypto_phase_a_entry(
            TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB
        ) OWNER TO tokocrypto_phase_a_writer;

        ALTER FUNCTION public.claim_tokocrypto_stale_entry_cancel(
            TEXT, TEXT, INT
        ) OWNER TO tokocrypto_phase_a_writer;

        ALTER FUNCTION public.reclaim_tokocrypto_stale_entry_cancel(
            TEXT, TEXT, INT
        ) OWNER TO tokocrypto_phase_a_writer;

        ALTER FUNCTION public.finalize_tokocrypto_stale_entry_cancel(
            TEXT, TEXT, TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB
        ) OWNER TO tokocrypto_phase_a_writer;

        REVOKE CREATE ON SCHEMA public FROM tokocrypto_phase_a_writer;
    END IF;

    -- Apply EXECUTE ACLs as owner when non-superuser, then immediately revoke temporary membership
    IF NOT COALESCE(v_is_cur_super, FALSE) THEN
        SET LOCAL ROLE tokocrypto_phase_a_writer;
    END IF;

    REVOKE ALL ON FUNCTION public.transition_tokocrypto_phase_a_entry(TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB) FROM PUBLIC, anon, authenticated;
    REVOKE ALL ON FUNCTION public.claim_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) FROM PUBLIC, anon, authenticated;
    REVOKE ALL ON FUNCTION public.reclaim_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) FROM PUBLIC, anon, authenticated;
    REVOKE ALL ON FUNCTION public.finalize_tokocrypto_stale_entry_cancel(TEXT, TEXT, TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB) FROM PUBLIC, anon, authenticated;

    GRANT EXECUTE ON FUNCTION public.transition_tokocrypto_phase_a_entry(TEXT, TEXT[], TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB) TO service_role;
    GRANT EXECUTE ON FUNCTION public.claim_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) TO service_role;
    GRANT EXECUTE ON FUNCTION public.reclaim_tokocrypto_stale_entry_cancel(TEXT, TEXT, INT) TO service_role;
    GRANT EXECUTE ON FUNCTION public.finalize_tokocrypto_stale_entry_cancel(TEXT, TEXT, TEXT, TEXT, TEXT, NUMERIC, NUMERIC, NUMERIC, BIGINT, NUMERIC, BOOLEAN, BOOLEAN, TEXT, JSONB, JSONB) TO service_role;

    IF NOT COALESCE(v_is_cur_super, FALSE) THEN
        RESET ROLE;
        EXECUTE pg_catalog.format('REVOKE tokocrypto_phase_a_writer FROM %I', current_user);
        PERFORM pg_catalog.set_config('tokocrypto.phase_a_temp_writer_grant', '', true);
    END IF;

    -- 10.4 Fail-closed post-migration security assertions (transaction rolls back on any failure)
    -- A0. Complete direct + transitive writer membership boundary at rest
    v_bad_member_detail := NULL;
    WITH RECURSIVE writer_member_graph AS (
        SELECT
            1 AS depth,
            am.roleid,
            am.member,
            am.grantor,
            am.admin_option,
            am.inherit_option,
            am.set_option,
            ARRAY[am.roleid, am.member] AS role_path
          FROM pg_catalog.pg_auth_members am
         WHERE am.roleid = v_writer_oid

        UNION ALL

        SELECT
            g.depth + 1 AS depth,
            am.roleid,
            am.member,
            am.grantor,
            am.admin_option,
            am.inherit_option,
            am.set_option,
            g.role_path || am.member
          FROM writer_member_graph g
          JOIN pg_catalog.pg_auth_members am ON am.roleid = g.member
         WHERE NOT (am.member = ANY(g.role_path))
    )
    SELECT pg_catalog.format(
               'depth=%s role=%s member=%s (super=%s, createrole=%s, login=%s) grantor=%s admin=%s inherit=%s set=%s',
               g.depth,
               pg_catalog.pg_get_userbyid(g.roleid),
               m.rolname,
               m.rolsuper,
               m.rolcreaterole,
               m.rolcanlogin,
               pg_catalog.pg_get_userbyid(g.grantor),
               g.admin_option,
               g.inherit_option,
               g.set_option
           )
      INTO v_bad_member_detail
      FROM writer_member_graph g
      JOIN pg_catalog.pg_roles m ON m.oid = g.member
     WHERE NOT COALESCE((
         (
             g.depth = 1
             AND m.rolsuper IS FALSE
             AND m.rolcreaterole IS TRUE
             AND (
                 m.oid = v_cur_role_oid
                 OR m.oid = v_schema_owner
                 OR m.oid = v_tbl_owner
                 OR m.oid = v_db_owner
             )
             AND m.rolname NOT IN (
                 'service_role', 'anon', 'authenticated',
                 'authenticator', 'pgrst_authenticator', 'public_reader'
             )
             AND g.admin_option IS TRUE
             AND g.inherit_option IS FALSE
             AND g.set_option IS FALSE
         )
         OR (
             g.depth >= 2
             AND m.rolsuper IS TRUE
         )
     ), FALSE)
     ORDER BY g.depth, m.rolname
     LIMIT 1;

    IF v_bad_member_detail IS NOT NULL THEN
        RAISE EXCEPTION
            'PHASE_A_SECURITY_ASSERTION_FAILED: PHASE_A_WRITER_MEMBERSHIP_VIOLATION: Post-migration writer membership boundary violated (%).',
            v_bad_member_detail;
    END IF;

    -- A. Schema CREATE revoked from PUBLIC, runtime roles, and writer role; USAGE retained for writer
    IF pg_catalog.has_schema_privilege('public', 'public', 'CREATE')
       OR pg_catalog.has_schema_privilege('anon', 'public', 'CREATE')
       OR pg_catalog.has_schema_privilege('authenticated', 'public', 'CREATE')
       OR pg_catalog.has_schema_privilege('service_role', 'public', 'CREATE')
       OR pg_catalog.has_schema_privilege('tokocrypto_phase_a_writer', 'public', 'CREATE')
       OR NOT pg_catalog.has_schema_privilege('tokocrypto_phase_a_writer', 'public', 'USAGE') THEN
        RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: Unexpected schema public CREATE/USAGE privilege configuration.';
    END IF;

    -- B. Exact table & column privilege isolation on tokocrypto_phase_a_writer
    IF NOT pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'SELECT')
       OR pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'INSERT')
       OR pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'DELETE')
       OR pg_catalog.has_table_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', 'UPDATE') THEN
        RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: tokocrypto_phase_a_writer must have table SELECT and column-only UPDATE (no INSERT/DELETE/table-wide UPDATE).';
    END IF;

    FOREACH v_col IN ARRAY v_allowed_upd_cols LOOP
        IF NOT pg_catalog.has_column_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', v_col, 'UPDATE') THEN
            RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: tokocrypto_phase_a_writer missing required UPDATE privilege on column "%".', v_col;
        END IF;
    END LOOP;

    FOR v_col IN
        SELECT a.attname
          FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = 'public."Toko_Crypto_Spot"'::regclass
           AND a.attnum > 0
           AND NOT a.attisdropped
           AND NOT (a.attname = ANY(v_allowed_upd_cols))
    LOOP
        IF pg_catalog.has_column_privilege('tokocrypto_phase_a_writer', 'public."Toko_Crypto_Spot"', v_col, 'UPDATE') THEN
            RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: tokocrypto_phase_a_writer unexpectedly holds UPDATE privilege on non-Phase-A column "%".', v_col;
        END IF;
    END LOOP;

    -- C. RLS enabled & scoped strictly to tokocrypto_phase_a_writer (SELECT + UPDATE)
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_class c
         WHERE c.oid = 'public."Toko_Crypto_Spot"'::regclass
           AND c.relrowsecurity IS TRUE
    ) OR (
        SELECT count(*)
          FROM pg_catalog.pg_policy pol
         WHERE pol.polrelid = 'public."Toko_Crypto_Spot"'::regclass
           AND pol.polname IN ('tokocrypto_phase_a_writer_select', 'tokocrypto_phase_a_writer_update')
           AND pol.polroles = ARRAY[v_writer_oid]
    ) <> 2 THEN
        RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: Scoped RLS policies for tokocrypto_phase_a_writer are missing or misconfigured.';
    END IF;

    -- D. Exact function ownership inventory: ONLY the 4 approved Phase A mutating RPCs may be owned by writer role
    SELECT array_agg(n.nspname || '.' || p.proname ORDER BY n.nspname, p.proname)
      INTO v_owned_funcs
      FROM pg_catalog.pg_proc p
      JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
     WHERE p.proowner = v_writer_oid;

    IF v_owned_funcs IS DISTINCT FROM v_expected_funcs THEN
        RAISE EXCEPTION
            'PHASE_A_SECURITY_ASSERTION_FAILED: Unexpected function ownership for tokocrypto_phase_a_writer (expected=%, actual=%).',
            v_expected_funcs, v_owned_funcs;
    END IF;

    SELECT count(*)
      INTO v_phase_a_fn_count
      FROM pg_catalog.pg_proc p
      JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = 'public'
       AND p.proname IN (
           'transition_tokocrypto_phase_a_entry',
           'claim_tokocrypto_stale_entry_cancel',
           'verify_tokocrypto_stale_entry_cancel',
           'reclaim_tokocrypto_stale_entry_cancel',
           'finalize_tokocrypto_stale_entry_cancel',
           'enforce_tokocrypto_phase_a_ownership_immutability'
       );

    IF v_phase_a_fn_count <> 6 THEN
        RAISE EXCEPTION
            'PHASE_A_SECURITY_ASSERTION_FAILED: Expected exactly 6 Phase A functions in schema public, found %.',
            v_phase_a_fn_count;
    END IF;

    -- E. SECURITY DEFINER, fixed search_path, intended owner, and complete EXECUTE ACL
    --    verification via pg_proc.proacl + aclexplode() on all 5 Phase A RPCs
    SELECT p.proname
      INTO v_bad_fn
      FROM pg_catalog.pg_proc p
      JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = 'public'
       AND p.proname IN (
           'transition_tokocrypto_phase_a_entry',
           'claim_tokocrypto_stale_entry_cancel',
           'verify_tokocrypto_stale_entry_cancel',
           'reclaim_tokocrypto_stale_entry_cancel',
           'finalize_tokocrypto_stale_entry_cancel'
       )
       AND (
           p.prosecdef IS NOT TRUE
           OR p.proconfig IS NULL
           OR NOT ('search_path=pg_catalog, public' = ANY(p.proconfig))
           OR p.proacl IS NULL
           OR (
               p.proname = 'verify_tokocrypto_stale_entry_cancel'
               AND (
                   p.proowner = v_writer_oid
                   OR NOT EXISTS (
                       SELECT 1
                         FROM pg_catalog.pg_roles ro
                        WHERE ro.oid = p.proowner
                          AND (
                              ro.rolsuper IS TRUE
                              OR ro.rolcreaterole IS TRUE
                              OR ro.oid = v_cur_role_oid
                              OR ro.oid = v_schema_owner
                              OR ro.oid = v_tbl_owner
                              OR ro.oid = v_db_owner
                          )
                          AND ro.rolname NOT IN (
                              'service_role', 'anon', 'authenticated',
                              'authenticator', 'pgrst_authenticator', 'public_reader'
                          )
                   )
               )
           )
           OR (
               p.proname <> 'verify_tokocrypto_stale_entry_cancel'
               AND p.proowner <> v_writer_oid
           )
           OR NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.aclexplode(
                     COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
                 ) AS acl
                WHERE acl.grantee = v_service_role_oid
                  AND acl.privilege_type = 'EXECUTE'
                  AND acl.is_grantable IS FALSE
           )
       )
     LIMIT 1;

    IF v_bad_fn IS NOT NULL THEN
        RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: Phase A RPC "%" failed SECURITY DEFINER / search_path / owner / service_role ACL verification.', v_bad_fn;
    END IF;

    v_bad_acl_detail := NULL;
    SELECT pg_catalog.format(
               'function=%s(%s) owner=%s grantee=%s privilege=%s grantable=%s',
               p.proname,
               pg_catalog.pg_get_function_identity_arguments(p.oid),
               pg_catalog.pg_get_userbyid(p.proowner),
               CASE WHEN acl.grantee = 0::oid THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(acl.grantee) END,
               acl.privilege_type,
               acl.is_grantable
           )
      INTO v_bad_acl_detail
      FROM pg_catalog.pg_proc p
      JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
      CROSS JOIN LATERAL pg_catalog.aclexplode(
          COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
      ) AS acl
     WHERE n.nspname = 'public'
       AND p.proname IN (
           'transition_tokocrypto_phase_a_entry',
           'claim_tokocrypto_stale_entry_cancel',
           'verify_tokocrypto_stale_entry_cancel',
           'reclaim_tokocrypto_stale_entry_cancel',
           'finalize_tokocrypto_stale_entry_cancel'
       )
       AND (
           acl.privilege_type <> 'EXECUTE'
           OR acl.grantee = 0::oid
           OR (acl.grantee IS DISTINCT FROM p.proowner AND acl.grantee IS DISTINCT FROM v_service_role_oid)
           OR (acl.grantee = v_service_role_oid AND acl.is_grantable IS TRUE)
       )
     ORDER BY p.proname, acl.grantee
     LIMIT 1;

    IF v_bad_acl_detail IS NOT NULL THEN
        RAISE EXCEPTION
            'PHASE_A_SECURITY_ASSERTION_FAILED: PHASE_A_UNEXPECTED_EXECUTE_GRANT: Phase A RPC has unauthorized ACL entry (%).',
            v_bad_acl_detail;
    END IF;

    -- F. Trigger function must remain SECURITY INVOKER, pinned search_path, non-writer-owned,
    --    and restricted strictly to {proowner} in complete aclexplode() inspection
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'public'
           AND p.proname = 'enforce_tokocrypto_phase_a_ownership_immutability'
           AND p.prosecdef IS FALSE
           AND p.proowner <> v_writer_oid
           AND p.proconfig IS NOT NULL
           AND 'search_path=pg_catalog, public' = ANY(p.proconfig)
           AND p.proacl IS NOT NULL
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.aclexplode(
                     COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
                 ) AS acl
                WHERE acl.privilege_type <> 'EXECUTE'
                   OR acl.grantee = 0::oid
                   OR acl.grantee IS DISTINCT FROM p.proowner
           )
    ) THEN
        RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: Trigger function enforce_tokocrypto_phase_a_ownership_immutability failed SECURITY INVOKER / ownership / complete ACL verification.';
    END IF;

    -- G. Stage 2 OCO RPCs must NOT be owned by tokocrypto_phase_a_writer
    IF EXISTS (
        SELECT 1
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'public'
           AND p.proname IN (
               'claim_tokocrypto_oco_submission',
               'verify_tokocrypto_oco_claim',
               'finalize_tokocrypto_oco_claim',
               'backfill_tokocrypto_discovered_oco'
           )
           AND p.proowner = v_writer_oid
    ) THEN
        RAISE EXCEPTION 'PHASE_A_SECURITY_ASSERTION_FAILED: Stage 2 OCO RPC must never be owned by tokocrypto_phase_a_writer.';
    END IF;
END;
$$;

NOTIFY pgrst, 'reload schema';

COMMIT;
