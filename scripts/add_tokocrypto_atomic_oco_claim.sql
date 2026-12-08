-- Migration: Stage 2 Atomic Cross-Process OCO Claim for "Toko_Crypto_Spot"
-- Purpose:
--   1. Prevent two independent bot processes from submitting duplicate OCO orders
--      for the same Tokocrypto position via a PostgreSQL-enforced CAS state claim.
--   2. Bind each pending claim to a unique fencing token (oco_claim_token) so a
--      stale owner can never overwrite a newer owner's state or OCO leg IDs.
--   3. Reject Trade #35 (VIRTUAL_IDR, entry_order_id='926294631') at the DB layer too.
--
-- Safety:
--   - Additive and idempotent: existing rows remain intact with NULL claim metadata.
--   - Does not weaken RLS on public."Toko_Crypto_Spot".
--   - SECURITY DEFINER RPCs pin search_path = pg_catalog, public and restrict
--     EXECUTE privilege strictly to service_role.
--
-- Rollback considerations:
--   - Functions can be dropped safely without touching table data:
--       DROP FUNCTION IF EXISTS public.backfill_tokocrypto_discovered_oco(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT);
--       DROP FUNCTION IF EXISTS public.verify_tokocrypto_oco_claim(TEXT, TEXT);
--       DROP FUNCTION IF EXISTS public.finalize_tokocrypto_oco_claim(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, INT, JSONB, BOOLEAN);
--       DROP FUNCTION IF EXISTS public.claim_tokocrypto_oco_submission(TEXT, TEXT, TEXT, INT, TEXT[]);
--
-- Safe manual resolution runbook (for RECONCILIATION_REQUIRED / interrupted OCO_SUBMISSION_PENDING):
--   1. Inspect Tokocrypto open orders AND recent order history for the symbol FIRST.
--   2. Never clear oco_state blindly without verifying no live TP/SL orders or fills exist.
--   3. If exchange confirms a live OCO pair exists: backfill b_order_list_id, tp_order_id, sl_order_id,
--      set oco_state = 'EXECUTING', and clear oco_claim_token = NULL, oco_claimed_at = NULL, oco_claim_owner = NULL.
--   4. If exchange confirms ZERO OCO orders and position inventory is still held unsold: reset
--      oco_state = 'OCO_NOT_ATTEMPTED', oco_placement_attempts = 0, oco_claim_token = NULL,
--      oco_claimed_at = NULL, oco_claim_owner = NULL.
--   5. Never modify Trade #35 (VIRTUAL_IDR, entry_order_id = '926294631').
--   - Added columns (oco_claim_token, oco_claimed_at, oco_claim_owner) are nullable
--     and optional; removing them does not require rewriting trade history:
--       ALTER TABLE public."Toko_Crypto_Spot"
--           DROP COLUMN IF EXISTS oco_claim_owner,
--           DROP COLUMN IF EXISTS oco_claimed_at,
--           DROP COLUMN IF EXISTS oco_claim_token;

ALTER TABLE public."Toko_Crypto_Spot"
    ADD COLUMN IF NOT EXISTS oco_claim_token TEXT,
    ADD COLUMN IF NOT EXISTS oco_claimed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS oco_claim_owner TEXT;

-- Ensure entry_order_id cannot be duplicated across rows (matches upsert on_conflict).
CREATE UNIQUE INDEX IF NOT EXISTS idx_toko_spot_entry_order_unique
    ON public."Toko_Crypto_Spot" (entry_order_id);

-- ---------------------------------------------------------------------------
-- RPC 1: claim_tokocrypto_oco_submission
-- Atomically claims Phase B OCO submission right inside a single transaction
-- using SELECT ... FOR UPDATE + conditional CAS UPDATE.
-- Returns JSONB with explicit status:
--   CLAIMED | ALREADY_CLAIMED | INVALID_STATE | NOT_FOUND | ERROR
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.claim_tokocrypto_oco_submission(
    p_entry_order_id TEXT,
    p_claim_token TEXT,
    p_owner TEXT DEFAULT NULL,
    p_max_attempts INT DEFAULT 3,
    p_allowed_states TEXT[] DEFAULT ARRAY['OCO_NOT_ATTEMPTED', 'OCO_PLACEMENT_FAILED']
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid           TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_token         TEXT := NULLIF(BTRIM(COALESCE(p_claim_token, '')), '');
    v_owner         TEXT := NULLIF(BTRIM(COALESCE(p_owner, '')), '');
    v_max_attempts  INT  := GREATEST(COALESCE(p_max_attempts, 3), 0);
    v_allowed       TEXT[];
    v_row           public."Toko_Crypto_Spot"%ROWTYPE;
    v_oco_state     TEXT;
    v_entry_status  TEXT;
    v_exit_status   TEXT;
    v_attempts      INT;
    v_now           TIMESTAMPTZ;
    v_updated       INT := 0;
BEGIN
    IF v_oid IS NULL OR v_token IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'ERROR',
            'reason', 'INVALID_ARGUMENTS',
            'entry_order_id', COALESCE(v_oid, '')
        );
    END IF;

    -- Immutable Stage 0/1 safety exclusion: Trade #35 (VIRTUAL_IDR / 926294631)
    IF v_oid = '926294631' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_oid
        );
    END IF;

    SELECT COALESCE(
        array_agg(UPPER(BTRIM(s))),
        ARRAY['OCO_NOT_ATTEMPTED', 'OCO_PLACEMENT_FAILED']::TEXT[]
    )
      INTO v_allowed
      FROM unnest(COALESCE(p_allowed_states, ARRAY['OCO_NOT_ATTEMPTED', 'OCO_PLACEMENT_FAILED'])) AS s
     WHERE NULLIF(BTRIM(s), '') IS NOT NULL;

    -- Lock target position row for the duration of this transaction
    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR UPDATE;

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    v_now := pg_catalog.clock_timestamp();

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    v_oco_state    := UPPER(BTRIM(COALESCE(v_row.oco_state, '')));
    v_entry_status := UPPER(BTRIM(COALESCE(v_row.entry_status, '')));
    v_exit_status  := UPPER(BTRIM(COALESCE(v_row.exit_status, '')));
    v_attempts     := COALESCE(v_row.oco_placement_attempts, 0);

    IF v_oco_state = 'OCO_SUBMISSION_PENDING' THEN
        RETURN jsonb_build_object(
            'status', 'ALREADY_CLAIMED',
            'reason', 'SUBMISSION_ALREADY_PENDING',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'claim_token', v_row.oco_claim_token,
            'claimed_at', v_row.oco_claimed_at,
            'claim_owner', v_row.oco_claim_owner,
            'attempts', v_attempts
        );
    END IF;

    IF v_entry_status <> 'FILLED' OR v_exit_status IN (
        'TP_HIT', 'SL_HIT', 'CANCELED', 'REJECTED', 'EXPIRED',
        'MANUAL_CLOSED', 'CLOSED', 'RECONCILIATION_REQUIRED'
    ) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'ENTRY_NOT_FILLED_OR_EXIT_CLOSED',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'entry_status', v_row.entry_status,
            'exit_status', v_row.exit_status
        );
    END IF;

    IF NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '') IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'OCO_IDS_ALREADY_PRESENT',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'tp_order_id', v_row.tp_order_id,
            'sl_order_id', v_row.sl_order_id,
            'b_order_list_id', v_row.b_order_list_id
        );
    END IF;

    IF NOT (v_oco_state = ANY(v_allowed)) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'STATE_NOT_ELIGIBLE',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'attempts', v_attempts
        );
    END IF;

    IF v_attempts >= v_max_attempts THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'MAX_RETRIES_EXHAUSTED',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'attempts', v_attempts
        );
    END IF;

    UPDATE public."Toko_Crypto_Spot"
       SET oco_state       = 'OCO_SUBMISSION_PENDING',
           oco_claim_token = v_token,
           oco_claimed_at  = v_now,
           oco_claim_owner = v_owner,
           updated_at      = v_now
     WHERE id = v_row.id
       AND entry_order_id = v_oid
       AND COALESCE(oco_state, '') IS NOT DISTINCT FROM COALESCE(v_row.oco_state, '')
       AND COALESCE(oco_claim_token, '') IS NOT DISTINCT FROM COALESCE(v_row.oco_claim_token, '');

    GET DIAGNOSTICS v_updated = ROW_COUNT;
    IF v_updated <> 1 THEN
        RETURN jsonb_build_object(
            'status', 'ALREADY_CLAIMED',
            'reason', 'CONCURRENT_STATE_CHANGE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'CLAIMED',
        'entry_order_id', v_row.entry_order_id,
        'previous_state', v_oco_state,
        'current_state', 'OCO_SUBMISSION_PENDING',
        'claim_token', v_token,
        'claimed_at', v_now,
        'claim_owner', v_owner,
        'attempts', v_attempts
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- RPC 2: finalize_tokocrypto_oco_claim
-- Fenced state transition from OCO_SUBMISSION_PENDING using p_claim_token.
-- Rejects stale owners with status='STALE_OWNER' and zero DB mutations.
-- Returns JSONB: FINALIZED | STALE_OWNER | INVALID_STATE | NOT_FOUND | ERROR
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.finalize_tokocrypto_oco_claim(
    p_entry_order_id TEXT,
    p_claim_token TEXT,
    p_next_oco_state TEXT,
    p_b_order_list_id TEXT DEFAULT NULL,
    p_tp_order_id TEXT DEFAULT NULL,
    p_sl_order_id TEXT DEFAULT NULL,
    p_oco_placement_attempts INT DEFAULT NULL,
    p_raw_entry_order JSONB DEFAULT NULL,
    p_clear_claim BOOLEAN DEFAULT TRUE
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid        TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_token      TEXT := NULLIF(BTRIM(COALESCE(p_claim_token, '')), '');
    v_next_state TEXT := UPPER(BTRIM(COALESCE(p_next_oco_state, '')));
    v_row        public."Toko_Crypto_Spot"%ROWTYPE;
    v_now        TIMESTAMPTZ;
    v_updated    INT := 0;
BEGIN
    IF v_oid IS NULL OR v_token IS NULL OR v_next_state NOT IN (
        'EXECUTING', 'OCO_PLACEMENT_FAILED', 'RECONCILIATION_REQUIRED'
    ) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'INVALID_FINALIZE_ARGUMENTS',
            'entry_order_id', COALESCE(v_oid, ''),
            'requested_state', v_next_state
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

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    v_now := pg_catalog.clock_timestamp();

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF UPPER(BTRIM(COALESCE(v_row.oco_state, ''))) <> 'OCO_SUBMISSION_PENDING'
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '') IS NULL
       OR v_row.oco_claim_token <> v_token THEN
        RETURN jsonb_build_object(
            'status', 'STALE_OWNER',
            'reason', 'CLAIM_TOKEN_MISMATCH_OR_NOT_PENDING',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'current_claim_token', v_row.oco_claim_token,
            'current_claim_owner', v_row.oco_claim_owner
        );
    END IF;

    IF UPPER(BTRIM(COALESCE(v_row.entry_status, ''))) <> 'FILLED'
       OR UPPER(BTRIM(COALESCE(v_row.exit_status, ''))) IN (
           'TP_HIT', 'SL_HIT', 'CANCELED', 'REJECTED', 'EXPIRED',
           'MANUAL_CLOSED', 'CLOSED', 'RECONCILIATION_REQUIRED'
       ) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'ENTRY_NOT_FILLED_OR_EXIT_CLOSED',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'entry_status', v_row.entry_status,
            'exit_status', v_row.exit_status
        );
    END IF;

    UPDATE public."Toko_Crypto_Spot"
       SET oco_state              = v_next_state,
           b_order_list_id        = COALESCE(p_b_order_list_id, b_order_list_id),
           tp_order_id            = COALESCE(p_tp_order_id, tp_order_id),
           sl_order_id            = COALESCE(p_sl_order_id, sl_order_id),
           oco_placement_attempts = COALESCE(p_oco_placement_attempts, oco_placement_attempts),
           raw_entry_order        = COALESCE(p_raw_entry_order, raw_entry_order),
           oco_claim_token        = CASE WHEN COALESCE(p_clear_claim, TRUE) THEN NULL ELSE oco_claim_token END,
           oco_claimed_at         = CASE WHEN COALESCE(p_clear_claim, TRUE) THEN NULL ELSE oco_claimed_at END,
           oco_claim_owner        = CASE WHEN COALESCE(p_clear_claim, TRUE) THEN NULL ELSE oco_claim_owner END,
           updated_at             = v_now
     WHERE id = v_row.id
       AND entry_order_id = v_oid
       AND oco_state = 'OCO_SUBMISSION_PENDING'
       AND oco_claim_token = v_token;

    GET DIAGNOSTICS v_updated = ROW_COUNT;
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
        'oco_state', v_next_state,
        'claim_token', v_token
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- RPC 3: verify_tokocrypto_oco_claim
-- Verifies immediately before exchange submission that the DB row is currently
-- in OCO_SUBMISSION_PENDING owned by the supplied claim token with no OCO legs.
-- Prevents callers from forging oco_state/token locally or using stale claims.
-- Returns JSONB:
--   CONFIRMED | CLAIM_EXPIRED | STALE_OR_UNCONFIRMED | INVALID_STATE | NOT_FOUND | ERROR
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.verify_tokocrypto_oco_claim(
    p_entry_order_id TEXT,
    p_claim_token TEXT
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid   TEXT        := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_token TEXT        := NULLIF(BTRIM(COALESCE(p_claim_token, '')), '');
    v_row   public."Toko_Crypto_Spot"%ROWTYPE;
    v_now   TIMESTAMPTZ;
BEGIN
    IF v_oid IS NULL OR v_token IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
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

    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR UPDATE;

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    v_now := pg_catalog.clock_timestamp();

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    IF UPPER(BTRIM(COALESCE(v_row.oco_state, ''))) <> 'OCO_SUBMISSION_PENDING'
       OR NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '') IS NULL
       OR v_row.oco_claim_token <> v_token THEN
        RETURN jsonb_build_object(
            'status', 'STALE_OR_UNCONFIRMED',
            'reason', 'CLAIM_TOKEN_MISMATCH_OR_NOT_PENDING',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'current_claim_token', v_row.oco_claim_token
        );
    END IF;

    IF UPPER(BTRIM(COALESCE(v_row.entry_status, ''))) <> 'FILLED'
       OR UPPER(BTRIM(COALESCE(v_row.exit_status, ''))) IN (
           'TP_HIT', 'SL_HIT', 'CANCELED', 'REJECTED', 'EXPIRED',
           'MANUAL_CLOSED', 'CLOSED', 'RECONCILIATION_REQUIRED'
       )
       OR NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '') IS NOT NULL
       OR NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '') IS NOT NULL THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'POSITION_NOT_ELIGIBLE_OR_OCO_PRESENT',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state
        );
    END IF;

    IF v_row.oco_claimed_at IS NULL
       OR v_now >= v_row.oco_claimed_at + INTERVAL '25 seconds' THEN
        RETURN jsonb_build_object(
            'status', 'CLAIM_EXPIRED',
            'reason', 'OCO_CLAIM_LEASE_EXPIRED_OR_MISSING_TIMESTAMP',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'claimed_at', v_row.oco_claimed_at,
            'claim_age_sec', CASE
                WHEN v_row.oco_claimed_at IS NOT NULL
                THEN EXTRACT(EPOCH FROM (v_now - v_row.oco_claimed_at))
                ELSE NULL
            END
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'CONFIRMED',
        'entry_order_id', v_row.entry_order_id,
        'oco_state', 'OCO_SUBMISSION_PENDING',
        'claim_token', v_token,
        'claimed_at', v_row.oco_claimed_at,
        'claim_age_sec', EXTRACT(EPOCH FROM (v_now - v_row.oco_claimed_at)),
        'claim_owner', v_row.oco_claim_owner
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- RPC 4: backfill_tokocrypto_discovered_oco
-- Atomically backfills already-existing active exchange OCO leg IDs discovered
-- during Phase B reconciliation without overwriting a newer active claim owner
-- or conflicting/terminal DB state.
-- Returns JSONB:
--   BACKFILLED | ALREADY_BACKFILLED | STALE_OWNER | INVALID_STATE | NOT_FOUND
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION public.backfill_tokocrypto_discovered_oco(
    p_entry_order_id TEXT,
    p_tp_order_id TEXT,
    p_sl_order_id TEXT,
    p_b_order_list_id TEXT DEFAULT NULL,
    p_expected_oco_state TEXT DEFAULT NULL,
    p_expected_claim_token TEXT DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_oid           TEXT := NULLIF(BTRIM(COALESCE(p_entry_order_id, '')), '');
    v_tp            TEXT := NULLIF(BTRIM(COALESCE(p_tp_order_id, '')), '');
    v_sl            TEXT := NULLIF(BTRIM(COALESCE(p_sl_order_id, '')), '');
    v_list          TEXT := NULLIF(BTRIM(COALESCE(p_b_order_list_id, '')), '');
    v_exp_token     TEXT := NULLIF(BTRIM(COALESCE(p_expected_claim_token, '')), '');
    v_row           public."Toko_Crypto_Spot"%ROWTYPE;
    v_oco_state     TEXT;
    v_entry_status  TEXT;
    v_exit_status   TEXT;
    v_cur_tp        TEXT;
    v_cur_sl        TEXT;
    v_cur_list      TEXT;
    v_cur_token     TEXT;
    v_now           TIMESTAMPTZ;
    v_updated       INT := 0;
BEGIN
    IF v_oid IS NULL OR v_tp IS NULL OR v_sl IS NULL OR v_tp = v_sl THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'INVALID_BACKFILL_ARGUMENTS',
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

    SELECT *
      INTO v_row
      FROM public."Toko_Crypto_Spot"
     WHERE entry_order_id = v_oid
       FOR UPDATE;

    IF NOT FOUND THEN
        RETURN jsonb_build_object(
            'status', 'NOT_FOUND',
            'reason', 'POSITION_NOT_FOUND',
            'entry_order_id', v_oid
        );
    END IF;

    v_now := pg_catalog.clock_timestamp();

    IF v_row.id = 35 AND UPPER(BTRIM(COALESCE(v_row.symbol, ''))) = 'VIRTUAL_IDR' THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'EXCLUDED_TRADE',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    v_oco_state    := UPPER(BTRIM(COALESCE(v_row.oco_state, '')));
    v_entry_status := UPPER(BTRIM(COALESCE(v_row.entry_status, '')));
    v_exit_status  := UPPER(BTRIM(COALESCE(v_row.exit_status, '')));
    v_cur_tp       := NULLIF(BTRIM(COALESCE(v_row.tp_order_id, '')), '');
    v_cur_sl       := NULLIF(BTRIM(COALESCE(v_row.sl_order_id, '')), '');
    v_cur_list     := NULLIF(BTRIM(COALESCE(v_row.b_order_list_id, '')), '');
    v_cur_token    := NULLIF(BTRIM(COALESCE(v_row.oco_claim_token, '')), '');

    IF v_entry_status <> 'FILLED' OR v_exit_status IN (
        'TP_HIT', 'SL_HIT', 'CANCELED', 'REJECTED', 'EXPIRED',
        'MANUAL_CLOSED', 'CLOSED', 'RECONCILIATION_REQUIRED'
    ) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'ENTRY_NOT_FILLED_OR_EXIT_CLOSED',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'entry_status', v_row.entry_status,
            'exit_status', v_row.exit_status
        );
    END IF;

    -- Idempotent check if OCO leg pointers were already persisted by another worker
    IF v_cur_tp IS NOT NULL OR v_cur_sl IS NOT NULL THEN
        IF v_cur_tp = v_tp AND v_cur_sl = v_sl AND (v_cur_list IS NULL OR v_list IS NULL OR v_cur_list = v_list) THEN
            RETURN jsonb_build_object(
                'status', 'ALREADY_BACKFILLED',
                'entry_order_id', v_row.entry_order_id,
                'tp_order_id', v_cur_tp,
                'sl_order_id', v_cur_sl,
                'b_order_list_id', COALESCE(v_cur_list, v_list),
                'oco_state', v_row.oco_state
            );
        END IF;
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'CONFLICTING_OCO_IDS',
            'entry_order_id', v_row.entry_order_id,
            'current_tp_order_id', v_cur_tp,
            'current_sl_order_id', v_cur_sl
        );
    END IF;

    IF v_cur_list IS NOT NULL AND v_list IS NOT NULL AND v_cur_list <> v_list THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'CONFLICTING_OCO_LIST_ID',
            'entry_order_id', v_row.entry_order_id,
            'current_b_order_list_id', v_cur_list
        );
    END IF;

    IF v_oco_state NOT IN (
        '', 'OCO_NOT_ATTEMPTED', 'OCO_PLACEMENT_FAILED',
        'OCO_SUBMISSION_PENDING', 'RECONCILIATION_REQUIRED'
    ) THEN
        RETURN jsonb_build_object(
            'status', 'INVALID_STATE',
            'reason', 'STATE_NOT_ELIGIBLE_FOR_BACKFILL',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state
        );
    END IF;

    -- Fencing rule: never overwrite an active claim owner that differs from the
    -- caller's observed claim token (protects concurrent/newer claim owners).
    IF v_oco_state = 'OCO_SUBMISSION_PENDING' THEN
        IF (v_cur_token IS NOT NULL AND (v_exp_token IS NULL OR v_cur_token <> v_exp_token))
           OR (v_cur_token IS NULL AND v_exp_token IS NOT NULL) THEN
            RETURN jsonb_build_object(
                'status', 'STALE_OWNER',
                'reason', 'CLAIM_OWNER_CHANGED',
                'entry_order_id', v_row.entry_order_id,
                'current_state', v_row.oco_state,
                'current_claim_token', v_cur_token,
                'current_claim_owner', v_row.oco_claim_owner
            );
        END IF;
    ELSIF v_cur_token IS NOT NULL AND (v_exp_token IS NULL OR v_cur_token <> v_exp_token) THEN
        RETURN jsonb_build_object(
            'status', 'STALE_OWNER',
            'reason', 'UNEXPECTED_ACTIVE_CLAIM_TOKEN',
            'entry_order_id', v_row.entry_order_id,
            'current_state', v_row.oco_state,
            'current_claim_token', v_cur_token
        );
    END IF;

    UPDATE public."Toko_Crypto_Spot"
       SET tp_order_id     = v_tp,
           sl_order_id     = v_sl,
           b_order_list_id = COALESCE(v_list, b_order_list_id),
           oco_state       = 'EXECUTING',
           oco_claim_token = NULL,
           oco_claimed_at  = NULL,
           oco_claim_owner = NULL,
           updated_at      = v_now
     WHERE id = v_row.id
       AND entry_order_id = v_oid
       AND NULLIF(BTRIM(COALESCE(tp_order_id, '')), '') IS NULL
       AND NULLIF(BTRIM(COALESCE(sl_order_id, '')), '') IS NULL
       AND COALESCE(oco_claim_token, '') IS NOT DISTINCT FROM COALESCE(v_row.oco_claim_token, '');

    GET DIAGNOSTICS v_updated = ROW_COUNT;
    IF v_updated <> 1 THEN
        RETURN jsonb_build_object(
            'status', 'STALE_OWNER',
            'reason', 'CONCURRENT_BACKFILL_CONFLICT',
            'entry_order_id', v_row.entry_order_id
        );
    END IF;

    RETURN jsonb_build_object(
        'status', 'BACKFILLED',
        'entry_order_id', v_row.entry_order_id,
        'tp_order_id', v_tp,
        'sl_order_id', v_sl,
        'b_order_list_id', COALESCE(v_list, v_cur_list),
        'oco_state', 'EXECUTING'
    );
END;
$$;

-- Least-privilege execution grants
REVOKE ALL ON FUNCTION public.claim_tokocrypto_oco_submission(TEXT, TEXT, TEXT, INT, TEXT[]) FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.finalize_tokocrypto_oco_claim(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, INT, JSONB, BOOLEAN) FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.verify_tokocrypto_oco_claim(TEXT, TEXT) FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.backfill_tokocrypto_discovered_oco(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT) FROM PUBLIC, anon, authenticated;

GRANT EXECUTE ON FUNCTION public.claim_tokocrypto_oco_submission(TEXT, TEXT, TEXT, INT, TEXT[]) TO service_role;
GRANT EXECUTE ON FUNCTION public.finalize_tokocrypto_oco_claim(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, INT, JSONB, BOOLEAN) TO service_role;
GRANT EXECUTE ON FUNCTION public.verify_tokocrypto_oco_claim(TEXT, TEXT) TO service_role;
GRANT EXECUTE ON FUNCTION public.backfill_tokocrypto_discovered_oco(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT) TO service_role;

NOTIFY pgrst, 'reload schema';
