-- Migration: Canonical Table Name, Sequence & Unique Index Reconciliation for Tokocrypto Spot
-- Position in Canonical Migration Sequence:
--   1. scripts/migrate_trades_tokocrypto.sql
--   2. scripts/reconcile_tokocrypto_table_name.sql (this file)
--   3. scripts/add_oco_placement_attempts.sql
--   4. scripts/add_tokocrypto_atomic_oco_claim.sql
--   5. scripts/add_tokocrypto_phase_a_ownership.sql
--
-- Purpose:
--   Reconcile the historical bootstrap table name `public.trades_tokocrypto`
--   (created by `scripts/migrate_trades_tokocrypto.sql`) with the canonical
--   production table name `public."Toko_Crypto_Spot"` (targeted by all subsequent
--   migrations and runtime `TABLE_TOKOCRYPTO = "Toko_Crypto_Spot"` since commit c5cde35).
--
-- Safeguards:
--   1. Four table-existence scenarios:
--        - Only `public.trades_tokocrypto` exists: rename to `public."Toko_Crypto_Spot"`.
--        - Only `public."Toko_Crypto_Spot"` exists: treat as already canonical.
--        - Both exist: fail closed (`MIGRATION_TABLE_CONFLICT`).
--        - Neither exists: fail closed (`MIGRATION_TABLE_MISSING`).
--   2. Base-column preflight verification on `public."Toko_Crypto_Spot"` before
--      sequence or index reconciliation (`MIGRATION_PREFLIGHT_FAILED`).
--   3. Sequence strategy detection (`attidentity` for IDENTITY vs ordinary SERIAL):
--        - Fails closed if both `trades_tokocrypto_id_seq` and `"Toko_Crypto_Spot_id_seq"`
--          exist simultaneously (`MIGRATION_SEQUENCE_CONFLICT`).
--        - Never executes `ALTER SEQUENCE ... OWNED BY` on an IDENTITY sequence.
--        - Verifies actual `pg_attrdef -> pg_depend` sequence OID dependency (never textual
--          `nextval(` matching) and fails closed on custom, orphan, or ambiguous sequences.
--   4. Dependency-safe `(entry_order_id)` unique index reconciliation checking
--      `pg_index.indisreplident`, `pg_constraint.conindid`, and `pg_depend`
--      (including extension `'e'` and partition `'P'`/`'S'` dependency types) before any
--      `ALTER INDEX` or `DROP INDEX`.

DO $$
DECLARE
    v_legacy_table_oid  OID := to_regclass('public.trades_tokocrypto');
    v_canon_table_oid   OID := to_regclass('public."Toko_Crypto_Spot"');
    v_target_table_oid  OID;
    v_missing_col       TEXT;
    v_id_attidentity    CHAR(1);
    v_id_attnum         SMALLINT;
    v_id_attrdef_oid    OID;
    v_default_seq_oids  OID[];
    v_default_seq_oid   OID;
    v_serial_seq_name   TEXT;
    v_serial_seq_oid    OID;
    v_legacy_seq_oid    OID;
    v_canon_seq_oid     OID;
    v_seq_owner_relid   OID;
    v_seq_to_grant      TEXT;
    v_legacy_idx_oid    OID;
    v_canon_idx_oid     OID;
    v_unexpected_idx    TEXT;
    v_legacy_idx_ok     BOOLEAN := FALSE;
    v_legacy_idx_repl   BOOLEAN := FALSE;
    v_canon_idx_ok      BOOLEAN := FALSE;
    v_legacy_idx_deps   BOOLEAN := FALSE;
BEGIN
    -- 1. Four-scenario table-name verification and reconciliation
    IF v_legacy_table_oid IS NOT NULL AND v_canon_table_oid IS NOT NULL THEN
        RAISE EXCEPTION
            'MIGRATION_TABLE_CONFLICT: Both public.trades_tokocrypto (oid=%) and public."Toko_Crypto_Spot" (oid=%) exist. Manual inspection required; refusing automatic merge, drop, or overwrite.',
            v_legacy_table_oid, v_canon_table_oid;
    ELSIF v_legacy_table_oid IS NULL AND v_canon_table_oid IS NULL THEN
        RAISE EXCEPTION
            'MIGRATION_TABLE_MISSING: Neither public.trades_tokocrypto nor public."Toko_Crypto_Spot" exists. Run scripts/migrate_trades_tokocrypto.sql first.';
    ELSIF v_legacy_table_oid IS NOT NULL AND v_canon_table_oid IS NULL THEN
        ALTER TABLE public.trades_tokocrypto RENAME TO "Toko_Crypto_Spot";
    END IF;

    v_target_table_oid := to_regclass('public."Toko_Crypto_Spot"');
    IF v_target_table_oid IS NULL THEN
        RAISE EXCEPTION 'MIGRATION_RECONCILIATION_FAILED: public."Toko_Crypto_Spot" could not be resolved after rename.';
    END IF;

    -- 2. Verify required canonical base columns BEFORE sequence or index operations
    SELECT req.col_name
      INTO v_missing_col
      FROM unnest(ARRAY[
          'id', 'symbol', 'entry_order_id', 'entry_status', 'entry_price',
          'entry_fill_price', 'entry_fill_time', 'entry_qty', 'entry_notional_idr',
          'b_order_list_id', 'tp_order_id', 'sl_order_id', 'oco_state',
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
        RAISE EXCEPTION
            'MIGRATION_PREFLIGHT_FAILED: Required canonical base column "%" is missing on public."Toko_Crypto_Spot". Refusing sequence/index reconciliation on an incompatible table.',
            v_missing_col;
    END IF;

    -- 3. Reconcile primary key constraint name if created under legacy name
    IF EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint
         WHERE conrelid = v_target_table_oid
           AND conname = 'trades_tokocrypto_pkey'
           AND contype = 'p'
    ) AND NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_constraint
         WHERE conrelid = v_target_table_oid
           AND conname = 'Toko_Crypto_Spot_pkey'
    ) THEN
        ALTER TABLE public."Toko_Crypto_Spot"
            RENAME CONSTRAINT trades_tokocrypto_pkey TO "Toko_Crypto_Spot_pkey";
    END IF;

    -- 4. Reconcile sequence strategy (IDENTITY vs ordinary SERIAL) via catalog OIDs
    --    and pg_attrdef -> pg_depend verification (never textual nextval() matching).
    v_legacy_seq_oid := to_regclass('public.trades_tokocrypto_id_seq');
    v_canon_seq_oid  := to_regclass('public."Toko_Crypto_Spot_id_seq"');

    IF v_legacy_seq_oid IS NOT NULL AND v_canon_seq_oid IS NOT NULL THEN
        RAISE EXCEPTION
            'MIGRATION_SEQUENCE_CONFLICT: Both public.trades_tokocrypto_id_seq (oid=%) and public."Toko_Crypto_Spot_id_seq" (oid=%) exist simultaneously. Manual inspection required; refusing to guess or drop.',
            v_legacy_seq_oid, v_canon_seq_oid;
    END IF;

    SELECT a.attnum, a.attidentity, d.oid
      INTO v_id_attnum, v_id_attidentity, v_id_attrdef_oid
      FROM pg_catalog.pg_attribute a
      LEFT JOIN pg_catalog.pg_attrdef d
        ON d.adrelid = a.attrelid
       AND d.adnum = a.attnum
     WHERE a.attrelid = v_target_table_oid
       AND a.attname = 'id'
       AND NOT a.attisdropped;

    v_serial_seq_name := pg_catalog.pg_get_serial_sequence('public."Toko_Crypto_Spot"', 'id');
    v_serial_seq_oid  := CASE
        WHEN v_serial_seq_name IS NOT NULL THEN to_regclass(v_serial_seq_name)
        ELSE NULL
    END;

    IF v_id_attidentity IN ('a', 'd') THEN
        -- PostgreSQL IDENTITY column: never run ALTER SEQUENCE ... OWNED BY (PostgreSQL forbids it).
        IF v_serial_seq_oid IS NULL THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_INVALID: public."Toko_Crypto_Spot".id is an IDENTITY column (attidentity=%) but pg_get_serial_sequence returned NULL.',
                v_id_attidentity;
        END IF;

        IF v_legacy_seq_oid IS NOT NULL
           AND v_serial_seq_oid = v_legacy_seq_oid
           AND v_canon_seq_oid IS NULL THEN
            ALTER SEQUENCE public.trades_tokocrypto_id_seq RENAME TO "Toko_Crypto_Spot_id_seq";
            v_serial_seq_name := pg_catalog.pg_get_serial_sequence('public."Toko_Crypto_Spot"', 'id');
            v_serial_seq_oid  := to_regclass(v_serial_seq_name);
        ELSIF v_legacy_seq_oid IS NOT NULL
              AND v_serial_seq_oid <> v_legacy_seq_oid THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_CONFLICT: Legacy sequence public.trades_tokocrypto_id_seq (oid=%) exists alongside unrelated IDENTITY sequence % (oid=%) on public."Toko_Crypto_Spot".id.',
                v_legacy_seq_oid, v_serial_seq_name, v_serial_seq_oid;
        ELSIF v_canon_seq_oid IS NOT NULL
              AND v_serial_seq_oid <> v_canon_seq_oid THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_CONFLICT: Canonical sequence public."Toko_Crypto_Spot_id_seq" (oid=%) conflicts with IDENTITY sequence % (oid=%) on public."Toko_Crypto_Spot".id.',
                v_canon_seq_oid, v_serial_seq_name, v_serial_seq_oid;
        ELSIF v_legacy_seq_oid IS NULL AND v_canon_seq_oid IS NULL THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_UNEXPECTED: public."Toko_Crypto_Spot".id IDENTITY column uses unexpected custom sequence % (oid=%). Manual inspection required.',
                v_serial_seq_name, v_serial_seq_oid;
        END IF;

        v_seq_to_grant := v_serial_seq_name;
    ELSE
        -- Ordinary SERIAL / column default: resolve actual referenced sequence OID(s) strictly
        -- through pg_attrdef -> pg_depend -> pg_class (relkind = 'S').
        IF v_id_attrdef_oid IS NULL THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_INVALID: public."Toko_Crypto_Spot".id has neither an IDENTITY sequence nor a pg_attrdef column default.';
        END IF;

        SELECT array_agg(DISTINCT dep.refobjid ORDER BY dep.refobjid)
          INTO v_default_seq_oids
          FROM pg_catalog.pg_depend dep
          JOIN pg_catalog.pg_class refc ON refc.oid = dep.refobjid
         WHERE dep.classid = 'pg_catalog.pg_attrdef'::regclass
           AND dep.objid = v_id_attrdef_oid
           AND dep.refclassid = 'pg_catalog.pg_class'::regclass
           AND refc.relkind = 'S';

        IF v_default_seq_oids IS NULL OR array_length(v_default_seq_oids, 1) IS NULL THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_INVALID: public."Toko_Crypto_Spot".id pg_attrdef (oid=%) has no pg_depend reference to any sequence.',
                v_id_attrdef_oid;
        END IF;

        IF array_length(v_default_seq_oids, 1) > 1 THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_AMBIGUOUS: public."Toko_Crypto_Spot".id pg_attrdef (oid=%) references multiple sequences (%). Manual inspection required.',
                v_id_attrdef_oid, v_default_seq_oids;
        END IF;

        v_default_seq_oid := v_default_seq_oids[1];

        -- Fail closed if an OWNED BY sequence on id disagrees with the pg_attrdef referenced sequence OID
        IF v_serial_seq_oid IS NOT NULL AND v_serial_seq_oid <> v_default_seq_oid THEN
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_AMBIGUOUS: public."Toko_Crypto_Spot".id owned sequence (oid=%) does not match pg_attrdef default sequence (oid=%). Manual inspection required.',
                v_serial_seq_oid, v_default_seq_oid;
        END IF;

        IF v_legacy_seq_oid IS NOT NULL AND v_canon_seq_oid IS NULL THEN
            -- Verify legacy sequence is not owned by an unrelated table
            SELECT dep.refobjid
              INTO v_seq_owner_relid
              FROM pg_catalog.pg_depend dep
             WHERE dep.classid = 'pg_catalog.pg_class'::regclass
               AND dep.objid = v_legacy_seq_oid
               AND dep.refclassid = 'pg_catalog.pg_class'::regclass
               AND dep.deptype = 'a'
             LIMIT 1;

            IF v_seq_owner_relid IS NOT NULL AND v_seq_owner_relid <> v_target_table_oid THEN
                RAISE EXCEPTION
                    'MIGRATION_SEQUENCE_CONFLICT: public.trades_tokocrypto_id_seq (oid=%) is owned by unrelated relation oid=%.',
                    v_legacy_seq_oid, v_seq_owner_relid;
            END IF;

            -- Actual default sequence OID MUST match the legacy candidate sequence OID
            IF v_default_seq_oid <> v_legacy_seq_oid THEN
                RAISE EXCEPTION
                    'MIGRATION_SEQUENCE_CONFLICT: public."Toko_Crypto_Spot".id default references sequence oid=%, not legacy candidate public.trades_tokocrypto_id_seq (oid=%). Refusing to rename or attach unrelated sequence.',
                    v_default_seq_oid, v_legacy_seq_oid;
            END IF;

            ALTER SEQUENCE public.trades_tokocrypto_id_seq RENAME TO "Toko_Crypto_Spot_id_seq";
            v_canon_seq_oid   := to_regclass('public."Toko_Crypto_Spot_id_seq"');
            v_serial_seq_name := pg_catalog.pg_get_serial_sequence('public."Toko_Crypto_Spot"', 'id');
            v_serial_seq_oid  := CASE
                WHEN v_serial_seq_name IS NOT NULL THEN to_regclass(v_serial_seq_name)
                ELSE NULL
            END;
        END IF;

        IF v_canon_seq_oid IS NOT NULL THEN
            -- Verify canonical sequence is not owned by a different table before enforcing ownership
            SELECT dep.refobjid
              INTO v_seq_owner_relid
              FROM pg_catalog.pg_depend dep
             WHERE dep.classid = 'pg_catalog.pg_class'::regclass
               AND dep.objid = v_canon_seq_oid
               AND dep.refclassid = 'pg_catalog.pg_class'::regclass
               AND dep.deptype = 'a'
             LIMIT 1;

            IF v_seq_owner_relid IS NOT NULL AND v_seq_owner_relid <> v_target_table_oid THEN
                RAISE EXCEPTION
                    'MIGRATION_SEQUENCE_CONFLICT: public."Toko_Crypto_Spot_id_seq" (oid=%) is owned by unrelated relation oid=%.',
                    v_canon_seq_oid, v_seq_owner_relid;
            END IF;

            -- Actual default sequence OID MUST match the canonical sequence OID (never attach an orphan sequence!)
            IF v_default_seq_oid <> v_canon_seq_oid THEN
                RAISE EXCEPTION
                    'MIGRATION_SEQUENCE_CONFLICT: public."Toko_Crypto_Spot".id default references sequence oid=%, not public."Toko_Crypto_Spot_id_seq" (oid=%). Refusing to attach unrelated orphan sequence.',
                    v_default_seq_oid, v_canon_seq_oid;
            END IF;

            IF v_seq_owner_relid IS NULL THEN
                ALTER SEQUENCE public."Toko_Crypto_Spot_id_seq"
                    OWNED BY public."Toko_Crypto_Spot".id;
            END IF;

            v_seq_to_grant := 'public."Toko_Crypto_Spot_id_seq"';
        ELSE
            -- Neither legacy nor canonical sequence exists; fail closed on custom sequence default
            RAISE EXCEPTION
                'MIGRATION_SEQUENCE_UNEXPECTED: public."Toko_Crypto_Spot".id default references unexpected custom sequence oid=% (neither trades_tokocrypto_id_seq nor "Toko_Crypto_Spot_id_seq"). Manual inspection required.',
                v_default_seq_oid;
        END IF;
    END IF;

    -- 5. Dependency-safe reconciliation of unique index on (entry_order_id):
    --    Ensure only one valid, equivalent unique btree index (`idx_toko_spot_entry_order_unique`)
    --    remains on `public."Toko_Crypto_Spot" (entry_order_id)`.
    SELECT c.relname
      INTO v_unexpected_idx
      FROM pg_catalog.pg_index i
      JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
      JOIN pg_catalog.pg_attribute a
        ON a.attrelid = i.indrelid
       AND a.attnum = i.indkey[0]
     WHERE i.indrelid = v_target_table_oid
       AND i.indnkeyatts = 1
       AND a.attname = 'entry_order_id'
       AND NOT a.attisdropped
       AND c.relname NOT IN ('idx_toko_entry_order', 'idx_toko_spot_entry_order_unique')
     LIMIT 1;

    IF v_unexpected_idx IS NOT NULL THEN
        RAISE EXCEPTION
            'INDEX_RECONCILIATION_FAILED: Unexpected index or constraint "%" already exists on public."Toko_Crypto_Spot"(entry_order_id); refusing to create duplicate index or alter it.',
            v_unexpected_idx;
    END IF;

    v_legacy_idx_oid := to_regclass('public.idx_toko_entry_order');
    v_canon_idx_oid  := to_regclass('public.idx_toko_spot_entry_order_unique');

    IF v_legacy_idx_oid IS NOT NULL THEN
        SELECT (
            i.indrelid = v_target_table_oid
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
          INTO v_legacy_idx_ok, v_legacy_idx_repl
          FROM pg_catalog.pg_index i
          JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
          JOIN pg_catalog.pg_am am ON am.oid = c.relam
          JOIN pg_catalog.pg_attribute a
            ON a.attrelid = i.indrelid
           AND a.attnum = i.indkey[0]
         WHERE i.indexrelid = v_legacy_idx_oid;

        -- Check pg_constraint.conindid AND pg_depend (including extension 'e' and partition 'P'/'S' dependencies)
        SELECT (
            EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_constraint con
                 WHERE con.conindid = v_legacy_idx_oid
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
        )
          INTO v_legacy_idx_deps;

        IF COALESCE(v_legacy_idx_ok, FALSE) IS NOT TRUE THEN
            RAISE EXCEPTION
                'INDEX_RECONCILIATION_FAILED: public.idx_toko_entry_order is invalid or not an equivalent single-column unique btree index on public."Toko_Crypto_Spot"(entry_order_id).';
        END IF;

        IF COALESCE(v_legacy_idx_repl, FALSE) IS TRUE THEN
            RAISE EXCEPTION
                'INDEX_RECONCILIATION_FAILED: public.idx_toko_entry_order is currently used as REPLICA IDENTITY (indisreplident=true); refusing to rename or drop to prevent silent REPLICA IDENTITY reset.';
        END IF;

        IF v_legacy_idx_deps THEN
            RAISE EXCEPTION
                'INDEX_RECONCILIATION_FAILED: public.idx_toko_entry_order has active constraint, extension, or catalog dependencies; refusing to rename or drop.';
        END IF;
    END IF;

    IF v_canon_idx_oid IS NOT NULL THEN
        SELECT (
            i.indrelid = v_target_table_oid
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
          JOIN pg_catalog.pg_attribute a
            ON a.attrelid = i.indrelid
           AND a.attnum = i.indkey[0]
         WHERE i.indexrelid = v_canon_idx_oid;

        IF COALESCE(v_canon_idx_ok, FALSE) IS NOT TRUE THEN
            RAISE EXCEPTION
                'INDEX_RECONCILIATION_FAILED: public.idx_toko_spot_entry_order_unique is invalid or not an equivalent single-column unique btree index on public."Toko_Crypto_Spot"(entry_order_id).';
        END IF;
    END IF;

    IF v_legacy_idx_oid IS NOT NULL AND v_canon_idx_oid IS NULL THEN
        ALTER INDEX public.idx_toko_entry_order RENAME TO idx_toko_spot_entry_order_unique;
    ELSIF v_legacy_idx_oid IS NOT NULL AND v_canon_idx_oid IS NOT NULL THEN
        -- Both indexes verified equivalent, valid, and dependency-free above
        DROP INDEX public.idx_toko_entry_order;
    ELSIF v_legacy_idx_oid IS NULL AND v_canon_idx_oid IS NULL THEN
        CREATE UNIQUE INDEX idx_toko_spot_entry_order_unique
            ON public."Toko_Crypto_Spot" (entry_order_id);
    END IF;

    -- 6. Enforce RLS and least-privilege Data API grants on canonical table & resolved sequence
    ALTER TABLE public."Toko_Crypto_Spot" ENABLE ROW LEVEL SECURITY;

    REVOKE ALL ON TABLE public."Toko_Crypto_Spot" FROM PUBLIC;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'anon') THEN
        REVOKE ALL ON TABLE public."Toko_Crypto_Spot" FROM anon;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'authenticated') THEN
        REVOKE ALL ON TABLE public."Toko_Crypto_Spot" FROM authenticated;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'service_role') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public."Toko_Crypto_Spot" TO service_role;
        IF v_seq_to_grant IS NOT NULL AND to_regclass(v_seq_to_grant) IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT ON SEQUENCE %s TO service_role', v_seq_to_grant);
        END IF;
    END IF;
END;
$$;

NOTIFY pgrst, 'reload schema';
