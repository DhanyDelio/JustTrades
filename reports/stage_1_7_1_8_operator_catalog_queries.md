# JUSTTRADES — STAGE 1.7.1.8 FINAL ADVERSARIAL REVIEW & OPERATOR CATALOG SQL PACK
## WRITER ROLE NOT YET CREATED, `SET ROLE` FEASIBILITY & `PUBLIC` `CREATE` AUDIT

**VERDICT:** `READY FOR INDEPENDENT MANUAL REVIEW`  
**MODE:** DOCUMENT-ONLY AUDIT AND MINIMAL CORRECTION (ZERO SQL MODIFICATIONS / ZERO DATABASE ACCESS)  
**AUDITED BASELINE (UNMODIFIED):** `reports/stage_1_7_1_6_operator_catalog_queries.md` (`SHA-256: ebbc2ad5369d79c508ad53febc70a8ea7957d89970b92daed447af86b700da96`)  
**OUTPUT DOCUMENT:** `reports/stage_1_7_1_8_operator_catalog_queries.md` *(full-file SHA-256 reported in delivery manifest; 20-query canonical SQL payload `SHA-256: 878070d9bf76cb0f4e3ffe90835abd2fd26261cad9333ac8ffc893f36323e493` — 100% identical to Stage 1.7.1.6)*  
**SQL CHANGE STATEMENT:** **All 20 SQL statements (`OQ-01` through `OQ-12B`) remain 100% byte-for-byte identical to Stage 1.7.1.6 (`0` SQL statements modified, `0` queries added or removed).**  
**QUERY EXECUTION COMPATIBILITY RANGE:** PostgreSQL `12` – `17+` (read-only catalog inspection; `OQ-12B` gated by `OQ-12A`)  
**PHASE A SECURITY CONTRACT PREREQUISITE:** PostgreSQL `16+` (`server_version_num >= 160000`; verified target `PostgreSQL 17.11`)  

> [!CAUTION]
> **MANDATORY PRE-EXECUTION GATES & FAIL-CLOSED PRINCIPLE:**  
> 1. **Independent Project Identity Verification (`OQ171-05`):** SQL `current_database()` (typically `'postgres'` across all Supabase Cloud projects) **DOES NOT** prove Supabase project identity. Before executing any query, the operator **MUST** independently verify that the browser URL (`https://supabase.com/dashboard/project/<project-ref>/...`) and Dashboard project selector match the JustTrades production project (`gctv...rybp`). If project identity is ambiguous or does not match, **STOP**.  
> 2. **Single-Statement `SELECT`-Only Check:** Visually confirm every pasted query is a single `SELECT` or `WITH ... SELECT` statement before pressing **Run**; **STOP** immediately if anything else appears.  
> 3. **Conditional Schema & Type Gate on `OQ-12B` (`A1711-02` / `A1713-01`):** Execute `OQ-12B` **ONLY** if `OQ-12A` returns `oq_12b_gate_passed = true` (`version_base_type` and `name_base_type` confirmed as `'text'` or `'character varying'`). Otherwise skip `OQ-12B` (`SKIPPED_TABLE_ABSENT`, `SKIPPED_NO_PRIVILEGE`, or `SKIPPED_SCHEMA_MISMATCH`).  
> 4. **Preserved `PF-01` Migration Guard (P0):** **DO NOT** execute `scripts/migrate_trades_tokocrypto.sql` against Production without resolving the table-name conflict first through a separately reviewed migration plan.  
> 5. **Fail-Closed `NOT VERIFIED` Principle:** Never convert `NULL` privileges or unproven catalog/operational prerequisites into `PASS`. Any prerequisite not proven by actual query output MUST remain **`NOT VERIFIED`**.

---

## 1. ADVERSARIAL AUDIT FINDINGS, SCENARIO A/B/C VERIFICATION & EVIDENCE MAPPING

### 1.1 Findings Against Baseline Stage 1.7.1.6 Ordered by Severity

| Finding ID | Severity | Affected Section(s) in `1.7.1.6` | Adversarial Audit Finding | Resolution in Stage 1.7.1.8 (`SQL Changed?`) |
|---|---|---|---|---|
| — | **`P0`** | None | **Zero `P0` SQL or safety defects found.** All 20 queries in `1.7.1.6` are strictly read-only single `SELECT` / `WITH ... SELECT` statements; `OQ-02D` properly emits `role_exists = false`, `role_oid = NULL`, and `NULL` privilege columns (never `false`) when `tokocrypto_phase_a_writer` is absent; `PF-01` and secret redaction are intact. | Preserved intact (`NO SQL change`). |
| **`A1718-01`** | **`P1`** | `OQ-02D` (`L1291`), `OQ-08C` (`L1408–L1410`), Sec. 7 (`L1742`) | **Scenario B — Pre-Creation `SET ROLE` Feasibility & PG 16+ Non-Automatic `SET ROLE` Semantics:** Stage 1.7.1.6 did not explicitly warn in `OQ-02D` that `eff_schema_create_with_grant_option` proves **only** `current_user`'s schema grant authority and **never** `SET ROLE` capability, nor did `OQ-08C` explain how `SET ROLE` to a newly created role is established on PostgreSQL 16+. Specifically, when a non-superuser `CREATEROLE` admin creates `tokocrypto_phase_a_writer` with `SET LOCAL createrole_self_grant = ''` (`scripts/add_tokocrypto_phase_a_ownership.sql` `L2525`), PostgreSQL 16+ creates an `ADMIN OPTION` edge with **`inherit_option = false, set_option = false`** — so creating a role or granting schema privileges to it **never automatically enables `SET ROLE`**. The planned migration relies on a subsequent transient `GRANT tokocrypto_phase_a_writer TO <current_user> WITH INHERIT TRUE, SET TRUE` (`L2706`), which **cannot** be proven free of platform hook restrictions from pre-creation `SELECT` queries alone and therefore **must remain `NOT VERIFIED`** prior to role creation for non-superusers. | Corrected in `OQ-01`, `OQ-02D`, `OQ-08C`, Sec. 1.2–1.4 & Sec. 7 (`NO SQL change`). |
| **`A1718-02`** | **`P1`** | `OQ-02C` (`L1273–L1278`), `OQ-08C` (`L1414–L1415`), Sec. 7 (`L1742`) | **Scenarios B & C — `PUBLIC` `CREATE` on Schema `public` & Pre-Transfer Revocation Ordering:** Stage 1.7.1.6 omitted the `PUBLIC` `CREATE` path (`OQ-02C` `acl_grantee_name = 'PUBLIC', acl_privilege_type = 'CREATE'`) when `tokocrypto_phase_a_writer` does not yet exist, implying `eff_schema_create_with_grant_option = true` is always needed when `role_exists = false`; conversely, any interpretation of `PUBLIC` `CREATE` must also explicitly account for whether `CREATE` on `PUBLIC` is revoked **before** `ALTER ... OWNER TO` executes (as `scripts/add_tokocrypto_phase_a_ownership.sql` Section 10.2 `L2639` revokes `CREATE` from `PUBLIC` before Section 10.3 `L2732–L2746` transfers function ownership), and must never equate `PUBLIC` `CREATE` with `CREATE WITH GRANT OPTION` or with `current_user`'s own `CREATE`. | Corrected in `OQ-02C`, `OQ-02D`, `OQ-08C`, Sec. 1.2–1.4 & Sec. 7 (`NO SQL change`). |
| **`A1718-03`** | **`P2`** | `OQ-08C` (`L1408–L1410`) | **Scenario A — Existing Writer Role Immediate `SET ROLE` vs At-Rest `set_option = false` State:** When `tokocrypto_phase_a_writer` already exists (`role_exists = true`), Stage 1.7.1.6 did not distinguish (a) immediate `SET ROLE` proven by `effective_edge_can_set_role = true` on every hop in `OQ-08C` (which, if present at rest, actually violates Phase A's `set_option = false` boundary in Section 1 of `add_tokocrypto_phase_a_ownership.sql`) from (b) Phase A's valid at-rest bootstrap edge (`admin_option = true, pg16_inherit_option = false, pg16_set_option = false`), where immediate `SET ROLE` is `false` and rerun migration relies on transient `GRANT ... WITH INHERIT TRUE, SET TRUE` (`NOT VERIFIED` against non-catalog platform hooks from `SELECT` alone). | Corrected in `OQ-08C` & Sec. 1.2 (`NO SQL change`). |
| **`A1718-04`** | **`P2`** | `OQ-08C` (`L1404–L1416`) | **Explicit `ALTER TABLE ... OWNER TO tokocrypto_phase_a_writer` Kernel Decomposition vs Phase A Object Scope:** Stage 1.7.1.6 referred to `ALTER ... OWNER TO` generically without explicitly laying out the 5-part PostgreSQL kernel verification for `ALTER TABLE ... OWNER TO tokocrypto_phase_a_writer` alongside the JustTrades Phase A security guardrail that `public."Toko_Crypto_Spot"` itself must **never** be transferred to `tokocrypto_phase_a_writer` (only the 4 mutating Phase A `SECURITY DEFINER` RPCs are transferred via `ALTER FUNCTION ... OWNER TO`, which enforces identical PostgreSQL kernel rules). | Corrected in `OQ-08C` & Sec. 1.3 (`NO SQL change`). |

### 1.2 Audit Status of Scenarios A, B, and C

| Scenario | Audit Status in `1.7.1.8` | How the SQL Pack & Revised Interpretation Prove / Bound Each Sub-Requirement |
|---|---|---|
| **Scenario A — Writer role sudah ada (`role_exists = true`)** | **`VERIFIED (FAIL-CLOSED)`** | 1. **Explicit writer `CREATE` check:** `OQ-02D` (`object_kind = 'SCHEMA'`, `object_name = 'public'`, `role_name = 'tokocrypto_phase_a_writer'`, `role_exists = true`) measures `eff_schema_create` directly via `has_schema_privilege(writer_oid, public_oid, 'CREATE')`.<br>2. **No executor substitution:** `OQ-08C` & `OQ-02D` explicitly forbid substituting `current_user`'s `eff_schema_create` for `tokocrypto_phase_a_writer`'s `eff_schema_create`.<br>3. **Separate `SET ROLE` check:** `OQ-08C` checks `effective_edge_can_set_role = true` along every hop to `tokocrypto_phase_a_writer` strictly separately from schema privileges, and distinguishes immediate `SET ROLE` (`effective_edge_can_set_role = true`, which violates Phase A at-rest `set_option = false` if left active) from Phase A's at-rest `admin_option = true, set_option = false` state (where immediate `SET ROLE` is `false` and transient `GRANT ... WITH SET TRUE` remains `NOT VERIFIED` against non-catalog platform hooks). |
| **Scenario B — Writer role belum ada (`role_exists = false`)** | **`VERIFIED (PRE-CREATION SET ROLE = NOT VERIFIED FOR NON-SUPERUSER)`** | 1. **`NULL` (never `false`) for absent writer:** `OQ-02D` emits `role_exists = false`, `role_oid = NULL`, and `NULL` across all 12 `eff_*` columns — never `false`, and strictly forbidden from being treated as `PASS`.<br>2. **`PUBLIC` `CREATE` visibility:** `OQ-02C` exposes `acl_grantee_name = 'PUBLIC'`, `acl_privilege_type = 'CREATE'`, and `acl_is_grantable`.<br>3. **Strict scope of `eff_schema_create_with_grant_option`:** Proven to measure **only** `current_user`'s schema grant authority without `SET ROLE`; `OQ-02D` and `OQ-08C` explicitly forbid inferring `SET ROLE` feasibility from `CREATE WITH GRANT OPTION`, `CREATEROLE`, or privilege grants.<br>4. **Planned migration `SET ROLE` mechanics & `NOT VERIFIED` rule:** `OQ-08C` explains that on PG 16+ `CREATE ROLE` with `createrole_self_grant = ''` yields `admin_option = true, inherit_option = false, set_option = false` (NOT `SET ROLE`-capable), requiring a subsequent transient `GRANT tokocrypto_phase_a_writer TO <current_user> WITH INHERIT TRUE, SET TRUE`. Because no `pg_auth_members` row exists yet and catalog `SELECT` queries cannot rule out platform restrictions (`supautils` / event triggers) on `CREATE ROLE` or `GRANT ... WITH SET TRUE`, pre-creation non-superuser `SET ROLE` feasibility **must be reported as `NOT VERIFIED`**. |
| **Scenario C — `PUBLIC` `CREATE` on Schema `public`** | **`VERIFIED (WITH REVOCATION-ORDER GUARD)`** | 1. **Applies to subsequently created roles:** `OQ-02C` & `OQ-08C` confirm PostgreSQL `PUBLIC` (`0::OID`) `CREATE` grants apply to all roles, including `NOINHERIT` roles created later.<br>2. **Pre-transfer revocation guard:** Explicitly requires checking whether `PUBLIC` `CREATE` remains in place when `ALTER ... OWNER TO` executes; if a migration revokes `CREATE` from `PUBLIC` **before** `ALTER ... OWNER TO` (as `scripts/add_tokocrypto_phase_a_ownership.sql` Section 10.2 does before Section 10.3), `PUBLIC` no longer supplies `CREATE` at transfer time and `eff_schema_create_with_grant_option = true` (`OQ-02D`) is required.<br>3. **No conflation:** Explicitly separates `PUBLIC` `CREATE` (`acl_is_grantable = false` gives zero grant/revoke authority) from `CREATE WITH GRANT OPTION` (`OQ-02D.eff_schema_create_with_grant_option`), and separates executor `CREATE` from new-owner `CREATE`. |

### 1.3 PostgreSQL `ALTER TABLE ... OWNER TO tokocrypto_phase_a_writer` (and `ALTER FUNCTION ... OWNER TO`) Evidence Mapping

> [!NOTE]
> **Kernel Rule vs Phase A Target-Object Invariant (`A1718-04`):** PostgreSQL enforces identical ownership-transfer prerequisites in `ATExecChangeOwner` (`ALTER TABLE ... OWNER TO`) and `AlterFunctionOwner_internal` (`ALTER FUNCTION ... OWNER TO`). Under the JustTrades Phase A security contract (`scripts/add_tokocrypto_phase_a_ownership.sql` `L232–L234`, `L2554–L2555`), `public."Toko_Crypto_Spot"` itself must **never** be transferred to `tokocrypto_phase_a_writer` (only the 4 mutating Phase A `SECURITY DEFINER` RPCs in `public` are transferred). Both the general PostgreSQL `ALTER TABLE ... OWNER TO tokocrypto_phase_a_writer` requirements and the Phase A function-transfer flow are mapped below.

| Ownership-Transfer Requirement | Supporting Query IDs & Exact Columns | What Catalog Output Can Prove | When Result Must Be `NOT VERIFIED` (or `FAIL`) |
|---|---|---|---|
| **0. Superuser Bypass Path** *(Separate Branch)* | `OQ-01.cur_user_is_super`, `OQ-02D.role_is_super` (`role_name = current_user`), `OQ-08A.rolsuper` | `cur_user_is_super = true` proves PostgreSQL kernel bypasses non-superuser checks 1–4 below. | Even for superuser, absence of external platform hooks (`supautils` / `pg_event_trigger`) is `NOT VERIFIED` from catalog `SELECT` alone. |
| **1. Executor Authority Over Current Object Owner** | `OQ-02B.owner_name` (table), `OQ-09.owner_name` (existing functions), `OQ-01.public_schema_owner_name`, `OQ-08C` (`granted_role`, `effective_edge_inherit`, `effective_edge_can_set_role`) | Proves direct ownership (`owner_name = current_user`), active inherited ownership without `SET ROLE` (`effective_edge_inherit = true` on all hops to `owner_name`), or explicit `SET ROLE <owner_name>` eligibility (`effective_edge_can_set_role = true` on all hops, which shifts checks 2–4 to `<owner_name>`). | If `owner_name <> current_user` and no valid chain exists in `OQ-08C` (or `OQ-02B`/`OQ-08C` errors) → `FAIL` / `NOT VERIFIED`. |
| **2. Executor Ability to `SET ROLE` to `tokocrypto_phase_a_writer`** | `OQ-08A` (`rolname`), `OQ-02D.role_exists`, `OQ-08C` (`granted_role = 'tokocrypto_phase_a_writer'`, `effective_edge_can_set_role`, `admin_option`, `pg16_set_option`), `OQ-01` (`supports_pg16_role_options`, `cur_user_createrole`, `createrole_self_grant_guc`) | **Only** when `role_exists = true` AND `OQ-08C` shows a complete chain with `effective_edge_can_set_role = true` on every hop is immediate `SET ROLE` directly proven by catalog state. If `role_exists = true` with `admin_option = true, pg16_set_option = false`, only bootstrap `ADMIN OPTION` is proven (immediate `SET ROLE` is `false`). | **Whenever `role_exists = false` (writer not yet created) and `cur_user_is_super = false`: `SET ROLE` feasibility MUST remain `NOT VERIFIED`** (even if `cur_user_createrole = true` and `eff_schema_create_with_grant_option = true`), because `CREATE ROLE` with `createrole_self_grant = ''` sets `set_option = false` and transient `GRANT ... WITH SET TRUE` is unproven until role creation / staging rehearsal. |
| **3. New Owner (`tokocrypto_phase_a_writer`) `CREATE` Privilege on Schema `public`** | `OQ-02D` (`object_kind = 'SCHEMA'`, `object_name = 'public'`, `role_name = 'tokocrypto_phase_a_writer'`, `role_exists`, `eff_schema_create`) + `OQ-02C` (`acl_grantee_name = 'PUBLIC'`, `acl_privilege_type = 'CREATE'`) | If `role_exists = true` and `eff_schema_create = true` (and unrevoked before transfer), proven directly. If `role_exists = false` (`eff_schema_create IS NULL`), `OQ-02C` proves whether `PUBLIC` currently holds `CREATE` (which applies to the new role **only if** `PUBLIC` `CREATE` is not revoked before `ALTER ... OWNER TO`). *(Never inferred from `current_user`'s `eff_schema_create`.)* | If `role_exists = false` and `PUBLIC` lacks `CREATE` (or migration revokes `PUBLIC` `CREATE` prior to `ALTER ... OWNER TO`, as Section 10.2 of `add_tokocrypto_phase_a_ownership.sql` does), direct new-owner `CREATE` is not pre-satisfied and depends on Requirement 4; if Requirement 4 is also unproven → `NOT VERIFIED`. |
| **4. Executor Grant Authority on Schema `public`** *(When `CREATE` Must Be Granted to New Owner)* | `OQ-02D` (`object_kind = 'SCHEMA'`, `object_name = 'public'`, `role_name = current_user`, `eff_schema_create_with_grant_option`), `OQ-01.public_schema_owner_name` | `eff_schema_create_with_grant_option = true` proves `current_user` holds grantable `CREATE` authority on `public` without `SET ROLE` (distinct from ordinary `eff_schema_create` and distinct from `PUBLIC` `CREATE`). | If `eff_schema_create_with_grant_option` is `false` or `NULL`/error when an explicit `GRANT CREATE` (or `REVOKE CREATE ... FROM PUBLIC` + temporary `GRANT CREATE`) is required → `FAIL` / `NOT VERIFIED`. |

### 1.4 Explicit List of Prerequisites Remaining `NOT VERIFIED`

1. **All Live Supabase Production Catalog States Prior to Operator Execution (`PF-02`, `PF-03`):** Because zero database connections or SQL executions occurred in Stage 1.7.1.8, every runtime output of `OQ-01` through `OQ-12B` on Production remains **`NOT VERIFIED`** until executed by the operator.
2. **Non-Superuser `SET ROLE` Feasibility When `tokocrypto_phase_a_writer` Does Not Yet Exist (`role_exists = false`):** Even after running `OQ-01`..`OQ-12B`, if `OQ-01.cur_user_is_super = false` and `OQ-02D` shows `role_exists = false`, `SET ROLE` capability to `tokocrypto_phase_a_writer` **remains `NOT VERIFIED`** from read-only catalog queries alone. Additional evidence required: controlled transactional execution of `SET LOCAL createrole_self_grant = ''; CREATE ROLE tokocrypto_phase_a_writer ...; GRANT tokocrypto_phase_a_writer TO <executor> WITH INHERIT TRUE, SET TRUE; SET LOCAL ROLE tokocrypto_phase_a_writer;` in a matching staging environment, or post-creation re-verification via `OQ-08A`/`OQ-08B`/`OQ-08C`.
3. **Transient `GRANT ... WITH SET TRUE` Execution When Writer Exists at Rest (`role_exists = true`, `admin_option = true`, `pg16_set_option = false`):** While `OQ-08C` proves catalog `ADMIN OPTION`, non-catalog managed-platform hooks (`supautils`, `pg_event_trigger`, SQL Editor wrappers) cannot be ruled out by `SELECT` queries alone and remain **`NOT VERIFIED`** until staging rehearsal / execution.
4. **Supabase Project Identity (`OQ171-05`) & Runtime Lock Contention:** `current_database()` cannot verify Supabase project ref (`gctv...rybp`), which requires independent visual Dashboard URL/selector verification by the operator.

### 1.5 Regression Check Verification Matrix (All 12 Prior Invariants Preserved)

| # | Regression Requirement | Status in `1.7.1.8` | Verification Location |
|---|---|---|---|
| 1 | `OQ-02C` distinguishes direct/default ACL (`nspacl`/`acldefault`) from effective privileges | **`PRESERVED (PASS)`** | `OQ-02C` SQL (`L190–L214`) & Spec (`L1335–L1348`) |
| 2 | `OQ-02D` distinguishes executor (`current_user`) and writer (`tokocrypto_phase_a_writer`) privileges | **`PRESERVED (PASS)`** | `OQ-02D` SQL (`L216–L378`) & Spec (`L1350–L1367`) |
| 3 | `OQ-02D` returns `NULL` (never `false`) for privilege columns when writer does not yet exist | **`PRESERVED (PASS)`** | `OQ-02D` `CASE WHEN sr.role_exists THEN ... ELSE NULL END` (`L302–L374`) |
| 4 | `OQ-07` uses catalog identity (`classid`/`refclassid`) plus OID (`objid`/`refobjid`) for dependency direction | **`PRESERVED (PASS)`** | `OQ-07` SQL (`L596–L660`) & Spec (`L1417–L1423`) |
| 5 | `OQ-07` distinguishes `DROP ... RESTRICT` vs `ALTER ... RENAME` | **`PRESERVED (PASS)`** | `OQ-07` Spec (`L1424–L1436`) |
| 6 | `OQ-08B` / `OQ-08C` use unqualified `COALESCE(...)` (zero `pg_catalog.coalesce`) | **`PRESERVED (PASS)`** | `OQ-08B` (`L772–L773`), `OQ-08C` (`L831–L832`) |
| 7 | PG 12–15 membership compatibility never interprets `NULL` (`pg16_*_option`) as `false` | **`PRESERVED (PASS)`** | `OQ-08B` (`L1460`), `OQ-08C` (`L1473`) |
| 8 | Phase A security contract remains strictly restricted to PostgreSQL `16+` (`>= 160000`) | **`PRESERVED (PASS)`** | `OQ-01` (`L97`), Sec. 4.1 (`L1599–L1608`) |
| 9 | `OQ-12A` remains mandatory column/type/privilege gate for `OQ-12B` (`oq_12b_gate_passed = true`) | **`PRESERVED (PASS)`** | `OQ-12A` (`L1085–L1198`), Gate 4 (`L1634–L1637`) |
| 10 | `OQ-12B` uses neither `::NUMERIC` cast nor fixed-width `lpad` risking overflow/truncation | **`PRESERVED (PASS)`** | `OQ-12B` (`L1200–L1236`) & Spec (`L1577–L1595`) |
| 11 | Independent Dashboard project identity verification (`OQ171-05`, `gctv...rybp`) remains mandatory | **`PRESERVED (PASS)`** | Pre-Execution Gate 1 (`L14`, `L1620–L1623`) |
| 12 | `PF-01` preserved: do NOT run `scripts/migrate_trades_tokocrypto.sql` on Production before resolving table-name conflict | **`PRESERVED (PASS)`** | Header (`L17`), Sec. 2 (`L83–L85`), Gate 2 (`L1627`) |

---

## 2. COMPLETE REVISED READ-ONLY QUERY PACK (`OQ-01` THROUGH `OQ-12B`)

> [!WARNING]
> **INVARIANT `PF-01` (P0 — UNCHANGED):**  
> **DO NOT** run `scripts/migrate_trades_tokocrypto.sql` against Production without resolving the table-name conflict first through a separately reviewed migration plan. No table renames, drops, copies, or data modifications are proposed or permitted in this document.

Seluruh **20 query** di bawah ini masing-masing adalah tepat satu statement `SELECT` / `WITH ... SELECT` read-only dan **100% identik byte-for-byte dengan Stage 1.7.1.6**. Query `OQ-01` s.d. `OQ-12A` (19 query) bersifat *unconditional*, sedangkan **`OQ-12B` bersifat *conditional*** dan hanya boleh dijalankan apabila `OQ-12A` mengembalikan `oq_12b_gate_passed = true`.

### `OQ-01` — PostgreSQL Engine Version, Session/Runner Role Attributes, Database Owner & `public` Schema Owner

```sql
-- OQ-01: PostgreSQL Engine Version, Session/Runner Role Attributes, Database Owner & `public` Schema Owner
SELECT
    pg_catalog.version() AS pg_version_banner,
    pg_catalog.current_setting('server_version') AS server_version,
    pg_catalog.current_setting('server_version_num')::INT AS server_version_num,
    (pg_catalog.current_setting('server_version_num')::INT >= 160000) AS supports_pg16_role_options,
    (pg_catalog.current_setting('server_version_num')::INT >= 170000) AS is_pg17_or_newer,
    pg_catalog.current_setting('createrole_self_grant', true) AS createrole_self_grant_guc,
    pg_catalog.current_database() AS current_db,
    d.datdba AS db_owner_oid,
    pg_catalog.pg_get_userbyid(d.datdba) AS db_owner_name,
    current_user AS cur_user,
    cu.oid AS cur_user_oid,
    cu.rolsuper AS cur_user_is_super,
    cu.rolcreaterole AS cur_user_createrole,
    cu.rolbypassrls AS cur_user_bypassrls,
    session_user AS sess_user,
    su.oid AS sess_user_oid,
    su.rolsuper AS sess_user_is_super,
    pg_catalog.current_schema() AS cur_schema,
    n.oid AS public_schema_oid,
    n.nspowner AS public_schema_owner_oid,
    pg_catalog.pg_get_userbyid(n.nspowner) AS public_schema_owner_name
FROM pg_catalog.pg_database d
LEFT JOIN pg_catalog.pg_roles cu ON cu.rolname = current_user
LEFT JOIN pg_catalog.pg_roles su ON su.rolname = session_user
LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = 'public'
WHERE d.datname = pg_catalog.current_database();
```

### `OQ-02A` — Existence & Catalog OIDs of Target Tables, Sequences, and `(entry_order_id)` Indexes

```sql
-- OQ-02A: Existence & Catalog OIDs of Target Tables, Sequences, and `(entry_order_id)` Indexes
SELECT
    pg_catalog.to_regclass('public."Toko_Crypto_Spot"')::OID AS canon_table_oid,
    (pg_catalog.to_regclass('public."Toko_Crypto_Spot"') IS NOT NULL) AS canon_table_exists,
    pg_catalog.to_regclass('public.trades_tokocrypto')::OID AS legacy_table_oid,
    (pg_catalog.to_regclass('public.trades_tokocrypto') IS NOT NULL) AS legacy_table_exists,
    pg_catalog.to_regclass('public."Toko_Crypto_Spot_id_seq"')::OID AS canon_seq_oid,
    pg_catalog.to_regclass('public.trades_tokocrypto_id_seq')::OID AS legacy_seq_oid,
    pg_catalog.to_regclass('public.idx_toko_spot_entry_order_unique')::OID AS canon_entry_idx_oid,
    pg_catalog.to_regclass('public.idx_toko_entry_order')::OID AS legacy_entry_idx_oid;
```

### `OQ-02B` — Relation Metadata, Owner, RLS Flags & Direct/Default Catalog ACL Entries (`relacl` via `aclexplode`)

```sql
-- OQ-02B: Relation Metadata, Owner, RLS Flags & Direct/Default Catalog ACL Entries (`relacl` via `aclexplode`)
SELECT
    n.nspname AS schema_name,
    c.oid AS rel_oid,
    c.relname,
    c.relkind,
    c.relpersistence,
    c.relispartition,
    c.relreplident,
    c.relrowsecurity,
    c.relforcerowsecurity,
    c.relowner AS owner_oid,
    pg_catalog.pg_get_userbyid(c.relowner) AS owner_name,
    (c.relacl IS NULL) AS relacl_uses_acldefault,
    CASE WHEN acl.grantor IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantor)
    END AS acl_grantor_name,
    CASE WHEN acl.grantee = 0::OID THEN 'PUBLIC'
         WHEN acl.grantee IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantee)
    END AS acl_grantee_name,
    acl.privilege_type AS acl_privilege_type,
    acl.is_grantable AS acl_is_grantable
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN LATERAL pg_catalog.aclexplode(
    COALESCE(
        c.relacl,
        pg_catalog.acldefault(
            CASE WHEN c.relkind = 'S' THEN 's'::"char" ELSE 'r'::"char" END,
            c.relowner
        )
    )
) AS acl ON TRUE
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
  AND (
      (
          n.nspname = 'public'
          AND c.relname IN (
              'Toko_Crypto_Spot',
              'trades_tokocrypto',
              'Toko_Crypto_Spot_id_seq',
              'trades_tokocrypto_id_seq'
          )
      )
      OR c.relname ILIKE '%toko%'
  )
ORDER BY n.nspname, c.relkind, c.relname, acl_grantee_name, acl.privilege_type;
```

### `OQ-02C` — Schema `public` Direct/Default Catalog ACL Entries (`nspacl` via `aclexplode`)

```sql
-- OQ-02C: Schema `public` Direct/Default Catalog ACL Entries (`nspacl` via `aclexplode`)
SELECT
    n.oid AS schema_oid,
    n.nspname AS schema_name,
    pg_catalog.pg_get_userbyid(n.nspowner) AS schema_owner,
    (n.nspacl IS NULL) AS nspacl_uses_acldefault,
    CASE WHEN acl.grantor IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantor)
    END AS acl_grantor_name,
    CASE WHEN acl.grantee = 0::OID THEN 'PUBLIC'
         WHEN acl.grantee IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantee)
    END AS acl_grantee_name,
    acl.privilege_type AS acl_privilege_type,
    acl.is_grantable AS acl_is_grantable
FROM pg_catalog.pg_namespace n
LEFT JOIN LATERAL pg_catalog.aclexplode(
    COALESCE(n.nspacl, pg_catalog.acldefault('n'::"char", n.nspowner))
) AS acl ON TRUE
WHERE n.nspname = 'public'
ORDER BY acl_grantee_name, acl.privilege_type;
```

### `OQ-02D` — Effective Privileges (`has_schema_privilege` / `has_table_privilege` / `has_sequence_privilege`) & Executor Schema Grant Authority

```sql
-- OQ-02D: Effective Privileges (`has_schema_privilege` / `has_table_privilege` / `has_sequence_privilege`) & Executor Schema Grant Authority
WITH scoped_roles AS (
    SELECT
        r.oid AS role_oid,
        r.rolname AS role_name,
        TRUE AS role_exists,
        r.rolsuper,
        r.rolinherit,
        r.rolbypassrls
    FROM pg_catalog.pg_roles r
    WHERE r.rolname IN (
        'anon',
        'authenticated',
        'service_role',
        'authenticator',
        'pgrst_authenticator',
        'public_reader',
        'tokocrypto_phase_a_writer',
        current_user,
        session_user
    )

    UNION ALL

    SELECT
        NULL::OID AS role_oid,
        'tokocrypto_phase_a_writer'::NAME AS role_name,
        FALSE AS role_exists,
        NULL::BOOLEAN AS rolsuper,
        NULL::BOOLEAN AS rolinherit,
        NULL::BOOLEAN AS rolbypassrls
    WHERE NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_roles r2
        WHERE r2.rolname = 'tokocrypto_phase_a_writer'
    )
),
target_tables AS (
    SELECT c.oid AS tbl_oid, n.nspname AS tbl_schema, c.relname AS tbl_name
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public'
      AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
      AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
),
target_sequences AS (
    SELECT DISTINCT c.oid AS seq_oid, n.nspname AS seq_schema, c.relname AS seq_name
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind = 'S'
      AND (
          (n.nspname = 'public' AND c.relname IN ('Toko_Crypto_Spot_id_seq', 'trades_tokocrypto_id_seq'))
          OR EXISTS (
              SELECT 1
              FROM pg_catalog.pg_depend dep
              JOIN target_tables tt ON tt.tbl_oid = dep.refobjid
              WHERE dep.classid = 'pg_catalog.pg_class'::REGCLASS
                AND dep.objid = c.oid
                AND dep.refclassid = 'pg_catalog.pg_class'::REGCLASS
                AND dep.deptype IN ('a', 'i')
          )
          OR EXISTS (
              SELECT 1
              FROM pg_catalog.pg_depend dep
              JOIN pg_catalog.pg_attrdef ad ON ad.oid = dep.objid
              JOIN target_tables tt ON tt.tbl_oid = ad.adrelid
              WHERE dep.classid = 'pg_catalog.pg_attrdef'::REGCLASS
                AND dep.refclassid = 'pg_catalog.pg_class'::REGCLASS
                AND dep.refobjid = c.oid
          )
      )
)
SELECT
    'SCHEMA' AS object_kind,
    n.nspname AS object_schema,
    n.nspname AS object_name,
    n.oid AS object_oid,
    sr.role_name,
    sr.role_exists,
    sr.role_oid,
    sr.rolsuper AS role_is_super,
    sr.rolinherit AS role_rolinherit,
    sr.rolbypassrls AS role_bypassrls,
    CASE WHEN sr.role_exists THEN pg_catalog.has_schema_privilege(sr.role_oid, n.oid, 'USAGE') ELSE NULL END AS eff_schema_usage,
    CASE WHEN sr.role_exists THEN pg_catalog.has_schema_privilege(sr.role_oid, n.oid, 'CREATE') ELSE NULL END AS eff_schema_create,
    CASE
        WHEN sr.role_exists AND sr.role_name = current_user
        THEN pg_catalog.has_schema_privilege(sr.role_oid, n.oid, 'CREATE WITH GRANT OPTION')
        ELSE NULL
    END AS eff_schema_create_with_grant_option,
    NULL::BOOLEAN AS eff_select,
    NULL::BOOLEAN AS eff_insert,
    NULL::BOOLEAN AS eff_update,
    NULL::BOOLEAN AS eff_delete,
    NULL::BOOLEAN AS eff_truncate,
    NULL::BOOLEAN AS eff_trigger,
    NULL::BOOLEAN AS eff_seq_usage,
    NULL::BOOLEAN AS eff_seq_select,
    NULL::BOOLEAN AS eff_seq_update
FROM pg_catalog.pg_namespace n
CROSS JOIN scoped_roles sr
WHERE n.nspname = 'public'

UNION ALL

SELECT
    'TABLE' AS object_kind,
    tt.tbl_schema AS object_schema,
    tt.tbl_name AS object_name,
    tt.tbl_oid AS object_oid,
    sr.role_name,
    sr.role_exists,
    sr.role_oid,
    sr.rolsuper AS role_is_super,
    sr.rolinherit AS role_rolinherit,
    sr.rolbypassrls AS role_bypassrls,
    NULL::BOOLEAN AS eff_schema_usage,
    NULL::BOOLEAN AS eff_schema_create,
    NULL::BOOLEAN AS eff_schema_create_with_grant_option,
    CASE WHEN sr.role_exists THEN pg_catalog.has_table_privilege(sr.role_oid, tt.tbl_oid, 'SELECT') ELSE NULL END AS eff_select,
    CASE WHEN sr.role_exists THEN pg_catalog.has_table_privilege(sr.role_oid, tt.tbl_oid, 'INSERT') ELSE NULL END AS eff_insert,
    CASE WHEN sr.role_exists THEN pg_catalog.has_table_privilege(sr.role_oid, tt.tbl_oid, 'UPDATE') ELSE NULL END AS eff_update,
    CASE WHEN sr.role_exists THEN pg_catalog.has_table_privilege(sr.role_oid, tt.tbl_oid, 'DELETE') ELSE NULL END AS eff_delete,
    CASE WHEN sr.role_exists THEN pg_catalog.has_table_privilege(sr.role_oid, tt.tbl_oid, 'TRUNCATE') ELSE NULL END AS eff_truncate,
    CASE WHEN sr.role_exists THEN pg_catalog.has_table_privilege(sr.role_oid, tt.tbl_oid, 'TRIGGER') ELSE NULL END AS eff_trigger,
    NULL::BOOLEAN AS eff_seq_usage,
    NULL::BOOLEAN AS eff_seq_select,
    NULL::BOOLEAN AS eff_seq_update
FROM target_tables tt
CROSS JOIN scoped_roles sr

UNION ALL

SELECT
    'SEQUENCE' AS object_kind,
    ts.seq_schema AS object_schema,
    ts.seq_name AS object_name,
    ts.seq_oid AS object_oid,
    sr.role_name,
    sr.role_exists,
    sr.role_oid,
    sr.rolsuper AS role_is_super,
    sr.rolinherit AS role_rolinherit,
    sr.rolbypassrls AS role_bypassrls,
    NULL::BOOLEAN AS eff_schema_usage,
    NULL::BOOLEAN AS eff_schema_create,
    NULL::BOOLEAN AS eff_schema_create_with_grant_option,
    NULL::BOOLEAN AS eff_select,
    NULL::BOOLEAN AS eff_insert,
    NULL::BOOLEAN AS eff_update,
    NULL::BOOLEAN AS eff_delete,
    NULL::BOOLEAN AS eff_truncate,
    NULL::BOOLEAN AS eff_trigger,
    CASE WHEN sr.role_exists THEN pg_catalog.has_sequence_privilege(sr.role_oid, ts.seq_oid, 'USAGE') ELSE NULL END AS eff_seq_usage,
    CASE WHEN sr.role_exists THEN pg_catalog.has_sequence_privilege(sr.role_oid, ts.seq_oid, 'SELECT') ELSE NULL END AS eff_seq_select,
    CASE WHEN sr.role_exists THEN pg_catalog.has_sequence_privilege(sr.role_oid, ts.seq_oid, 'UPDATE') ELSE NULL END AS eff_seq_update
FROM target_sequences ts
CROSS JOIN scoped_roles sr
ORDER BY object_kind, object_schema, object_name, role_name;
```

### `OQ-03` — Complete Column Definitions for Both `public."Toko_Crypto_Spot"` and `public.trades_tokocrypto`

```sql
-- OQ-03: Complete Column Definitions for Both `public."Toko_Crypto_Spot"` and `public.trades_tokocrypto`
SELECT
    n.nspname AS table_schema,
    c.oid AS table_oid,
    c.relname AS table_name,
    a.attnum AS ordinal_position,
    a.attname AS column_name,
    pg_catalog.format_type(a.atttypid, a.atttypmod) AS sql_data_type,
    t.typname AS udt_name,
    (NOT a.attnotnull) AS is_nullable,
    a.attnotnull,
    d.oid AS attrdef_oid,
    pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS default_expression,
    a.attidentity AS identity_generation,
    a.attgenerated AS generated_kind,
    pg_catalog.pg_get_serial_sequence(
        pg_catalog.format('%I.%I', n.nspname, c.relname),
        a.attname
    ) AS linked_serial_or_identity_seq
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE n.nspname = 'public'
  AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY c.relname, a.attnum;
```

### `OQ-04` — Complete Index Inventory, Validity, Uniqueness, Partial Predicates & Replica Identity

```sql
-- OQ-04: Complete Index Inventory, Validity, Uniqueness, Partial Predicates & Replica Identity
SELECT
    n.nspname AS table_schema,
    t_rel.oid AS table_oid,
    t_rel.relname AS table_name,
    i_rel.oid AS index_oid,
    i_rel.relname AS index_name,
    am.amname AS index_am,
    i.indisunique,
    i.indisprimary,
    i.indisvalid,
    i.indisready,
    i.indisreplident,
    i.indnatts,
    i.indnkeyatts,
    ARRAY(
        SELECT a.attname
        FROM pg_catalog.unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
        LEFT JOIN pg_catalog.pg_attribute a
          ON a.attrelid = i.indrelid AND a.attnum = k.attnum
        ORDER BY k.ord
    ) AS indexed_columns,
    pg_catalog.pg_get_expr(i.indpred, i.indrelid) AS partial_predicate,
    pg_catalog.pg_get_expr(i.indexprs, i.indrelid) AS index_expressions,
    pg_catalog.pg_get_indexdef(i_rel.oid) AS index_definition
FROM pg_catalog.pg_index i
JOIN pg_catalog.pg_class t_rel ON t_rel.oid = i.indrelid
JOIN pg_catalog.pg_namespace n ON n.oid = t_rel.relnamespace
JOIN pg_catalog.pg_class i_rel ON i_rel.oid = i.indexrelid
LEFT JOIN pg_catalog.pg_am am ON am.oid = i_rel.relam
WHERE n.nspname = 'public'
  AND t_rel.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
ORDER BY t_rel.relname, i_rel.relname;
```

### `OQ-05` — Constraints (`PK`, `UNIQUE`, `CHECK`, `EXCLUDE`) & Outbound/Inbound Foreign Keys

```sql
-- OQ-05: Constraints (`PK`, `UNIQUE`, `CHECK`, `EXCLUDE`) & Outbound/Inbound Foreign Keys
SELECT
    CASE
        WHEN con.conrelid IN (
            COALESCE(pg_catalog.to_regclass('public."Toko_Crypto_Spot"'), 0::OID),
            COALESCE(pg_catalog.to_regclass('public.trades_tokocrypto'), 0::OID)
        ) THEN 'ON_TARGET_TABLE'
        ELSE 'INBOUND_REFERENCE_TO_TARGET'
    END AS constraint_direction,
    con.oid AS constraint_oid,
    con.conname AS constraint_name,
    con.contype AS constraint_type,
    con.convalidated AS is_validated,
    con.conrelid::REGCLASS::TEXT AS owning_table,
    CASE WHEN con.confrelid <> 0::OID THEN con.confrelid::REGCLASS::TEXT ELSE NULL END AS referenced_table,
    con.conindid AS backing_index_oid,
    CASE WHEN con.conindid <> 0::OID THEN con.conindid::REGCLASS::TEXT ELSE NULL END AS backing_index_name,
    pg_catalog.pg_get_constraintdef(con.oid) AS constraint_definition
FROM pg_catalog.pg_constraint con
WHERE con.conrelid IN (
          COALESCE(pg_catalog.to_regclass('public."Toko_Crypto_Spot"'), 0::OID),
          COALESCE(pg_catalog.to_regclass('public.trades_tokocrypto'), 0::OID)
      )
   OR con.confrelid IN (
          COALESCE(pg_catalog.to_regclass('public."Toko_Crypto_Spot"'), 0::OID),
          COALESCE(pg_catalog.to_regclass('public.trades_tokocrypto'), 0::OID)
      )
ORDER BY constraint_direction DESC, owning_table, con.contype, con.conname;
```

### `OQ-06` — Sequence Inventory, Ownership Edges (`'a'`/`'i'`) & `pg_attrdef` Default Dependencies (`'n'`) by OID

```sql
-- OQ-06: Sequence Inventory, Ownership Edges (`'a'`/`'i'`) & `pg_attrdef` Default Dependencies (`'n'`) by OID
WITH target_tables AS (
    SELECT c.oid AS tbl_oid, n.nspname AS tbl_schema, c.relname AS tbl_name
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public'
      AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
),
candidate_sequences AS (
    SELECT c.oid AS seq_oid, n.nspname AS seq_schema, c.relname AS seq_name, c.relowner
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind = 'S'
      AND (
          n.nspname = 'public'
          OR EXISTS (
              SELECT 1
              FROM pg_catalog.pg_depend d_own
              JOIN target_tables tt ON tt.tbl_oid = d_own.refobjid
              WHERE d_own.classid = 'pg_catalog.pg_class'::REGCLASS
                AND d_own.objid = c.oid
                AND d_own.refclassid = 'pg_catalog.pg_class'::REGCLASS
                AND d_own.deptype IN ('a', 'i')
          )
      )
),
target_attrdefs AS (
    SELECT
        d.oid AS ad_oid,
        tt.tbl_oid,
        tt.tbl_schema,
        tt.tbl_name,
        a.attnum,
        a.attname
    FROM target_tables tt
    JOIN pg_catalog.pg_attribute a
      ON a.attrelid = tt.tbl_oid AND a.attnum > 0 AND NOT a.attisdropped
    JOIN pg_catalog.pg_attrdef d
      ON d.adrelid = a.attrelid AND d.adnum = a.attnum
)
SELECT
    'SEQUENCE_OWNERSHIP' AS record_kind,
    dep.deptype AS deptype,
    cs.seq_oid AS sequence_oid,
    cs.seq_schema AS sequence_schema,
    cs.seq_name AS sequence_name,
    pg_catalog.format_type(s.seqtypid, NULL) AS sequence_data_type,
    pg_catalog.pg_get_userbyid(cs.relowner) AS sequence_owner_role,
    dep.refobjid AS owning_table_oid,
    own_ns.nspname AS owning_table_schema,
    own_tbl.relname AS owning_table_name,
    CASE WHEN dep.refobjsubid > 0 THEN dep.refobjsubid::SMALLINT ELSE NULL END AS owning_column_attnum,
    own_att.attname AS owning_column_name,
    NULL::OID AS attrdef_oid,
    NULL::OID AS attrdef_table_oid,
    NULL::TEXT AS attrdef_table_schema,
    NULL::TEXT AS attrdef_table_name,
    NULL::SMALLINT AS attrdef_column_attnum,
    NULL::TEXT AS attrdef_column_name,
    pg_catalog.pg_describe_object(dep.classid, dep.objid, dep.objsubid) AS dep_obj_description,
    pg_catalog.pg_describe_object(dep.refclassid, dep.refobjid, dep.refobjsubid) AS dep_ref_description
FROM candidate_sequences cs
LEFT JOIN pg_catalog.pg_sequence s ON s.seqrelid = cs.seq_oid
LEFT JOIN pg_catalog.pg_depend dep
  ON dep.classid = 'pg_catalog.pg_class'::REGCLASS
 AND dep.objid = cs.seq_oid
 AND dep.refclassid = 'pg_catalog.pg_class'::REGCLASS
 AND dep.deptype IN ('a', 'i')
LEFT JOIN pg_catalog.pg_class own_tbl ON own_tbl.oid = dep.refobjid
LEFT JOIN pg_catalog.pg_namespace own_ns ON own_ns.oid = own_tbl.relnamespace
LEFT JOIN pg_catalog.pg_attribute own_att
  ON own_att.attrelid = dep.refobjid AND own_att.attnum = dep.refobjsubid

UNION ALL

SELECT
    'ATTRDEF_DEFAULT_REFERENCE' AS record_kind,
    dep.deptype AS deptype,
    ref_seq.oid AS sequence_oid,
    ref_ns.nspname AS sequence_schema,
    ref_seq.relname AS sequence_name,
    pg_catalog.format_type(s2.seqtypid, NULL) AS sequence_data_type,
    pg_catalog.pg_get_userbyid(ref_seq.relowner) AS sequence_owner_role,
    NULL::OID AS owning_table_oid,
    NULL::TEXT AS owning_table_schema,
    NULL::TEXT AS owning_table_name,
    NULL::SMALLINT AS owning_column_attnum,
    NULL::TEXT AS owning_column_name,
    ta.ad_oid AS attrdef_oid,
    ta.tbl_oid AS attrdef_table_oid,
    ta.tbl_schema AS attrdef_table_schema,
    ta.tbl_name AS attrdef_table_name,
    ta.attnum AS attrdef_column_attnum,
    ta.attname AS attrdef_column_name,
    pg_catalog.pg_describe_object(dep.classid, dep.objid, dep.objsubid) AS dep_obj_description,
    pg_catalog.pg_describe_object(dep.refclassid, dep.refobjid, dep.refobjsubid) AS dep_ref_description
FROM target_attrdefs ta
JOIN pg_catalog.pg_depend dep
  ON dep.classid = 'pg_catalog.pg_attrdef'::REGCLASS
 AND dep.objid = ta.ad_oid
 AND dep.refclassid = 'pg_catalog.pg_class'::REGCLASS
JOIN pg_catalog.pg_class ref_seq ON ref_seq.oid = dep.refobjid
JOIN pg_catalog.pg_namespace ref_ns ON ref_ns.oid = ref_seq.relnamespace
LEFT JOIN pg_catalog.pg_sequence s2 ON s2.seqrelid = ref_seq.oid
WHERE ref_seq.relkind = 'S'
ORDER BY record_kind DESC, sequence_schema, sequence_name, attrdef_table_name, attrdef_column_name;
```

### `OQ-07` — Extension (`deptype IN ('e','x')`), Partition (`pg_inherits` / `'P'` / `'S'`) & Index `pg_depend` Edges

```sql
-- OQ-07: Extension (`deptype IN ('e','x')`), Partition (`pg_inherits` / `'P'` / `'S'`) & Index `pg_depend` Edges
WITH target_objects AS (
    SELECT c.oid AS obj_oid, c.relname AS obj_name, c.relkind
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public'
      AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
    UNION
    SELECT i_rel.oid AS obj_oid, i_rel.relname AS obj_name, i_rel.relkind
    FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_class t_rel ON t_rel.oid = i.indrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = t_rel.relnamespace
    JOIN pg_catalog.pg_class i_rel ON i_rel.oid = i.indexrelid
    WHERE n.nspname = 'public'
      AND t_rel.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
)
SELECT
    t.obj_oid AS target_oid,
    t.obj_name AS target_name,
    t.relkind AS target_relkind,
    CASE
        WHEN dep.classid = 'pg_catalog.pg_class'::REGCLASS
         AND dep.objid = t.obj_oid
         AND dep.refclassid = 'pg_catalog.pg_class'::REGCLASS
         AND dep.refobjid = t.obj_oid
        THEN 'SELF_ON_TARGET'
        WHEN dep.classid = 'pg_catalog.pg_class'::REGCLASS
         AND dep.objid = t.obj_oid
        THEN 'OUTBOUND_FROM_TARGET'
        WHEN dep.refclassid = 'pg_catalog.pg_class'::REGCLASS
         AND dep.refobjid = t.obj_oid
        THEN 'INBOUND_TO_TARGET'
        ELSE 'UNCLASSIFIED'
    END AS dep_direction,
    dep.deptype,
    dep.classid::REGCLASS::TEXT AS class_name,
    dep.objid,
    dep.objsubid,
    pg_catalog.pg_describe_object(dep.classid, dep.objid, dep.objsubid) AS obj_description,
    dep.refclassid::REGCLASS::TEXT AS ref_class_name,
    dep.refobjid,
    dep.refobjsubid,
    pg_catalog.pg_describe_object(dep.refclassid, dep.refobjid, dep.refobjsubid) AS ref_description,
    ext.extname AS extension_name,
    EXISTS (
        SELECT 1 FROM pg_catalog.pg_inherits inh
        WHERE inh.inhrelid = t.obj_oid OR inh.inhparent = t.obj_oid
    ) AS has_pg_inherits_link
FROM target_objects t
JOIN pg_catalog.pg_depend dep
  ON (dep.classid = 'pg_catalog.pg_class'::REGCLASS AND dep.objid = t.obj_oid)
  OR (dep.refclassid = 'pg_catalog.pg_class'::REGCLASS AND dep.refobjid = t.obj_oid)
LEFT JOIN pg_catalog.pg_extension ext
  ON (dep.refclassid = 'pg_catalog.pg_extension'::REGCLASS AND ext.oid = dep.refobjid)
  OR (dep.classid = 'pg_catalog.pg_extension'::REGCLASS AND ext.oid = dep.objid)
WHERE NOT (
    t.obj_name NOT IN ('idx_toko_entry_order', 'idx_toko_spot_entry_order_unique')
    AND dep.refclassid IN ('pg_catalog.pg_namespace'::REGCLASS, 'pg_catalog.pg_type'::REGCLASS)
    AND dep.deptype = 'n'
)
ORDER BY t.relkind, t.obj_name, dep_direction, dep.deptype;
```

### `OQ-08A` — Role Existence & Security Attributes (`pg_roles` — Without Sensitive `rolconfig`)

```sql
-- OQ-08A: Role Existence & Security Attributes (`pg_roles` — Without Sensitive `rolconfig`)
SELECT
    r.oid AS role_oid,
    r.rolname,
    r.rolsuper,
    r.rolcreaterole,
    r.rolcreatedb,
    r.rolcanlogin,
    r.rolinherit,
    r.rolbypassrls,
    r.rolconnlimit
FROM pg_catalog.pg_roles r
WHERE r.rolname IN (
          'postgres',
          'supabase_admin',
          'dashboard_user',
          'service_role',
          'anon',
          'authenticated',
          'authenticator',
          'pgrst_authenticator',
          'public_reader',
          'tokocrypto_phase_a_writer',
          current_user,
          session_user
      )
   OR r.rolsuper IS TRUE
   OR r.rolcreaterole IS TRUE
   OR r.oid IN (
          SELECT d.datdba FROM pg_catalog.pg_database d WHERE d.datname = pg_catalog.current_database()
          UNION
          SELECT n.nspowner FROM pg_catalog.pg_namespace n WHERE n.nspname = 'public'
          UNION
          SELECT c.relowner FROM pg_catalog.pg_class c
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = 'public' AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
      )
ORDER BY r.rolsuper DESC, r.rolcreaterole DESC, r.rolname;
```

### `OQ-08B` — Inbound Role Membership Graph (`granted_role -> member_role`) for Writer & Admin/Owner Roots

```sql
-- OQ-08B: Inbound Role Membership Graph (`granted_role -> member_role`) for Writer & Admin/Owner Roots
WITH RECURSIVE seed_roles AS (
    SELECT r.oid AS root_oid, r.rolname AS root_name,
           CASE WHEN r.rolname = 'tokocrypto_phase_a_writer' THEN 'WRITER_ROLE'
                ELSE 'ADMIN_OR_OWNER_ROLE'
           END AS root_kind
    FROM pg_catalog.pg_roles r
    WHERE r.rolname IN ('tokocrypto_phase_a_writer', current_user, session_user)
       OR r.oid IN (
              SELECT d.datdba FROM pg_catalog.pg_database d WHERE d.datname = pg_catalog.current_database()
              UNION
              SELECT n.nspowner FROM pg_catalog.pg_namespace n WHERE n.nspname = 'public'
              UNION
              SELECT c.relowner FROM pg_catalog.pg_class c
              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = 'public' AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
          )
),
membership_graph AS (
    SELECT
        sr.root_kind,
        sr.root_name,
        1 AS depth,
        am.roleid,
        am.member,
        am.grantor,
        (pg_catalog.to_jsonb(am) ->> 'admin_option')::BOOLEAN AS admin_option,
        (pg_catalog.to_jsonb(am) ->> 'inherit_option')::BOOLEAN AS pg16_inherit_option,
        (pg_catalog.to_jsonb(am) ->> 'set_option')::BOOLEAN AS pg16_set_option,
        ARRAY[am.roleid, am.member] AS role_path
    FROM seed_roles sr
    JOIN pg_catalog.pg_auth_members am ON am.roleid = sr.root_oid

    UNION ALL

    SELECT
        g.root_kind,
        g.root_name,
        g.depth + 1 AS depth,
        am.roleid,
        am.member,
        am.grantor,
        (pg_catalog.to_jsonb(am) ->> 'admin_option')::BOOLEAN AS admin_option,
        (pg_catalog.to_jsonb(am) ->> 'inherit_option')::BOOLEAN AS pg16_inherit_option,
        (pg_catalog.to_jsonb(am) ->> 'set_option')::BOOLEAN AS pg16_set_option,
        g.role_path || am.member
    FROM membership_graph g
    JOIN pg_catalog.pg_auth_members am ON am.roleid = g.member
    WHERE NOT (am.member = ANY(g.role_path))
)
SELECT
    g.root_kind,
    g.root_name,
    g.depth,
    pg_catalog.pg_get_userbyid(g.roleid) AS granted_role,
    m.rolname AS member_role,
    m.rolsuper AS member_is_super,
    m.rolcreaterole AS member_createrole,
    m.rolcanlogin AS member_canlogin,
    m.rolinherit AS member_rolinherit,
    pg_catalog.pg_get_userbyid(g.grantor) AS grantor_role,
    g.admin_option,
    g.pg16_inherit_option,
    g.pg16_set_option,
    COALESCE(g.pg16_inherit_option, m.rolinherit) AS effective_edge_inherit,
    COALESCE(g.pg16_set_option, TRUE) AS effective_edge_can_set_role,
    ARRAY(SELECT pg_catalog.pg_get_userbyid(p) FROM pg_catalog.unnest(g.role_path) AS p) AS membership_chain
FROM membership_graph g
JOIN pg_catalog.pg_roles m ON m.oid = g.member
ORDER BY g.root_kind DESC, g.root_name, g.depth, m.rolname;
```

### `OQ-08C` — Administrator Outbound Role Memberships (`member_role -> granted_role`) for Migration Feasibility

```sql
-- OQ-08C: Administrator Outbound Role Memberships (`member_role -> granted_role`) for Migration Feasibility
WITH RECURSIVE runner_seeds AS (
    SELECT r.oid AS runner_oid, r.rolname AS runner_name
    FROM pg_catalog.pg_roles r
    WHERE r.rolname IN (current_user, session_user)
),
outbound_graph AS (
    SELECT
        rs.runner_name,
        1 AS depth,
        am.member,
        am.roleid,
        am.grantor,
        (pg_catalog.to_jsonb(am) ->> 'admin_option')::BOOLEAN AS admin_option,
        (pg_catalog.to_jsonb(am) ->> 'inherit_option')::BOOLEAN AS pg16_inherit_option,
        (pg_catalog.to_jsonb(am) ->> 'set_option')::BOOLEAN AS pg16_set_option,
        ARRAY[am.member, am.roleid] AS role_path
    FROM runner_seeds rs
    JOIN pg_catalog.pg_auth_members am ON am.member = rs.runner_oid

    UNION ALL

    SELECT
        g.runner_name,
        g.depth + 1 AS depth,
        am.member,
        am.roleid,
        am.grantor,
        (pg_catalog.to_jsonb(am) ->> 'admin_option')::BOOLEAN AS admin_option,
        (pg_catalog.to_jsonb(am) ->> 'inherit_option')::BOOLEAN AS pg16_inherit_option,
        (pg_catalog.to_jsonb(am) ->> 'set_option')::BOOLEAN AS pg16_set_option,
        g.role_path || am.roleid
    FROM outbound_graph g
    JOIN pg_catalog.pg_auth_members am ON am.member = g.roleid
    WHERE NOT (am.roleid = ANY(g.role_path))
)
SELECT
    g.runner_name,
    g.depth,
    member_r.rolname AS member_role,
    member_r.rolinherit AS member_rolinherit,
    target_r.rolname AS granted_role,
    target_r.rolsuper AS granted_role_is_super,
    target_r.rolcreaterole AS granted_role_createrole,
    pg_catalog.pg_get_userbyid(g.grantor) AS grantor_role,
    g.admin_option,
    g.pg16_inherit_option,
    g.pg16_set_option,
    COALESCE(g.pg16_inherit_option, member_r.rolinherit) AS effective_edge_inherit,
    COALESCE(g.pg16_set_option, TRUE) AS effective_edge_can_set_role,
    ARRAY(SELECT pg_catalog.pg_get_userbyid(p) FROM pg_catalog.unnest(g.role_path) AS p) AS upward_role_chain
FROM outbound_graph g
JOIN pg_catalog.pg_roles member_r ON member_r.oid = g.member
JOIN pg_catalog.pg_roles target_r ON target_r.oid = g.roleid
ORDER BY g.runner_name, g.depth, target_r.rolname;
```

### `OQ-09` — Function Inventory, Owners, `SECURITY DEFINER`, `search_path` & Direct/Default Catalog ACL Entries (`proacl` via `aclexplode`)

```sql
-- OQ-09: Function Inventory, Owners, `SECURITY DEFINER`, `search_path` & Direct/Default Catalog ACL Entries (`proacl` via `aclexplode`)
SELECT
    n.nspname AS schema_name,
    p.oid AS func_oid,
    p.proname AS func_name,
    pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args,
    pg_catalog.pg_get_function_result(p.oid) AS return_type,
    p.proowner AS owner_oid,
    pg_catalog.pg_get_userbyid(p.proowner) AS owner_name,
    p.prosecdef AS is_security_definer,
    (
        SELECT cfg
        FROM pg_catalog.unnest(p.proconfig) AS cfg
        WHERE cfg LIKE 'search_path=%'
        LIMIT 1
    ) AS search_path_config,
    ARRAY(
        SELECT pg_catalog.split_part(cfg, '=', 1)
        FROM pg_catalog.unnest(p.proconfig) AS cfg
    ) AS configured_guc_names,
    (p.proacl IS NULL) AS proacl_uses_acldefault,
    CASE WHEN acl.grantor IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantor)
    END AS acl_grantor_name,
    CASE WHEN acl.grantee = 0::OID THEN 'PUBLIC'
         WHEN acl.grantee IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantee)
    END AS acl_grantee_name,
    acl.privilege_type AS acl_privilege_type,
    acl.is_grantable AS acl_is_grantable
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
LEFT JOIN LATERAL pg_catalog.aclexplode(
    COALESCE(p.proacl, pg_catalog.acldefault('f'::"char", p.proowner))
) AS acl ON TRUE
WHERE (
    n.nspname = 'public'
    AND (
        p.proname IN (
            'transition_tokocrypto_phase_a_entry',
            'claim_tokocrypto_stale_entry_cancel',
            'verify_tokocrypto_stale_entry_cancel',
            'reclaim_tokocrypto_stale_entry_cancel',
            'finalize_tokocrypto_stale_entry_cancel',
            'enforce_tokocrypto_phase_a_ownership_immutability',
            'claim_tokocrypto_oco_submission',
            'verify_tokocrypto_oco_claim',
            'finalize_tokocrypto_oco_claim',
            'backfill_tokocrypto_discovered_oco'
        )
        OR p.proname ILIKE '%tokocrypto%'
        OR p.proname ILIKE '%toko_spot%'
    )
)
OR (
    pg_catalog.to_regrole('tokocrypto_phase_a_writer') IS NOT NULL
    AND p.proowner = pg_catalog.to_regrole('tokocrypto_phase_a_writer')
)
ORDER BY n.nspname, p.proname, identity_args, acl_grantee_name;
```

### `OQ-09B` — Effective Function `EXECUTE` Privileges (`has_function_privilege`) for Scoped Roles

```sql
-- OQ-09B: Effective Function `EXECUTE` Privileges (`has_function_privilege`) for Scoped Roles
WITH scoped_roles AS (
    SELECT
        r.oid AS role_oid,
        r.rolname,
        r.rolsuper,
        r.rolinherit
    FROM pg_catalog.pg_roles r
    WHERE r.rolname IN (
        'anon',
        'authenticated',
        'service_role',
        'authenticator',
        'pgrst_authenticator',
        'public_reader',
        'tokocrypto_phase_a_writer',
        current_user,
        session_user
    )
),
target_functions AS (
    SELECT
        n.nspname AS schema_name,
        p.oid AS func_oid,
        p.proname AS func_name,
        pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args,
        pg_catalog.pg_get_userbyid(p.proowner) AS owner_name,
        p.prosecdef AS is_security_definer
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    WHERE (
        n.nspname = 'public'
        AND (
            p.proname IN (
                'transition_tokocrypto_phase_a_entry',
                'claim_tokocrypto_stale_entry_cancel',
                'verify_tokocrypto_stale_entry_cancel',
                'reclaim_tokocrypto_stale_entry_cancel',
                'finalize_tokocrypto_stale_entry_cancel',
                'enforce_tokocrypto_phase_a_ownership_immutability',
                'claim_tokocrypto_oco_submission',
                'verify_tokocrypto_oco_claim',
                'finalize_tokocrypto_oco_claim',
                'backfill_tokocrypto_discovered_oco'
            )
            OR p.proname ILIKE '%tokocrypto%'
            OR p.proname ILIKE '%toko_spot%'
        )
    )
    OR (
        pg_catalog.to_regrole('tokocrypto_phase_a_writer') IS NOT NULL
        AND p.proowner = pg_catalog.to_regrole('tokocrypto_phase_a_writer')
    )
)
SELECT
    tf.schema_name,
    tf.func_oid,
    tf.func_name,
    tf.identity_args,
    tf.owner_name,
    tf.is_security_definer,
    sr.rolname AS role_name,
    sr.rolsuper AS role_is_super,
    sr.rolinherit AS role_rolinherit,
    pg_catalog.has_function_privilege(sr.role_oid, tf.func_oid, 'EXECUTE') AS eff_fn_execute
FROM target_functions tf
CROSS JOIN scoped_roles sr
ORDER BY tf.schema_name, tf.func_name, tf.identity_args, sr.rolname;
```

### `OQ-10A` — Row-Level Security (`pg_policy`) Inventory on Target Relations

```sql
-- OQ-10A: Row-Level Security (`pg_policy`) Inventory on Target Relations
SELECT
    n.nspname AS table_schema,
    c.oid AS table_oid,
    c.relname AS table_name,
    pol.oid AS policy_oid,
    pol.polname AS policy_name,
    pol.polcmd AS policy_cmd,
    pol.polpermissive AS is_permissive,
    ARRAY(
        SELECT CASE WHEN u = 0::OID THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(u) END
        FROM pg_catalog.unnest(pol.polroles) AS u
    ) AS policy_roles,
    pg_catalog.pg_get_expr(pol.polqual, pol.polrelid) AS using_expression,
    pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid) AS with_check_expression
FROM pg_catalog.pg_policy pol
JOIN pg_catalog.pg_class c ON c.oid = pol.polrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
ORDER BY c.relname, pol.polname;
```

### `OQ-10B` — Trigger & Trigger-Function Security Inventory (`pg_trigger` + `pg_proc` — Sanitized Config & Direct/Default Fn ACLs)

```sql
-- OQ-10B: Trigger & Trigger-Function Security Inventory (`pg_trigger` + `pg_proc` — Sanitized Config & Direct/Default Fn ACLs)
SELECT
    n.nspname AS table_schema,
    c.oid AS table_oid,
    c.relname AS table_name,
    t.oid AS trigger_oid,
    t.tgname AS trigger_name,
    t.tgenabled AS trigger_enabled_mode,
    fn_ns.nspname AS trigger_fn_schema,
    p.oid AS trigger_fn_oid,
    p.proname AS trigger_fn_name,
    pg_catalog.pg_get_userbyid(p.proowner) AS trigger_fn_owner,
    p.prosecdef AS trigger_fn_is_secdef,
    (
        SELECT cfg
        FROM pg_catalog.unnest(p.proconfig) AS cfg
        WHERE cfg LIKE 'search_path=%'
        LIMIT 1
    ) AS trigger_fn_search_path,
    ARRAY(
        SELECT pg_catalog.split_part(cfg, '=', 1)
        FROM pg_catalog.unnest(p.proconfig) AS cfg
    ) AS trigger_fn_guc_names,
    CASE WHEN acl.grantee = 0::OID THEN 'PUBLIC'
         WHEN acl.grantee IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantee)
    END AS fn_direct_acl_grantee,
    acl.privilege_type AS fn_direct_acl_privilege,
    acl.is_grantable AS fn_direct_acl_grantable,
    pg_catalog.pg_get_triggerdef(t.oid) AS trigger_definition
FROM pg_catalog.pg_trigger t
JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
JOIN pg_catalog.pg_namespace fn_ns ON fn_ns.oid = p.pronamespace
LEFT JOIN LATERAL pg_catalog.aclexplode(
    COALESCE(p.proacl, pg_catalog.acldefault('f'::"char", p.proowner))
) AS acl ON TRUE
WHERE n.nspname = 'public'
  AND c.relname IN ('Toko_Crypto_Spot', 'trades_tokocrypto')
  AND NOT t.tgisinternal
ORDER BY c.relname, t.tgname, fn_direct_acl_grantee;
```

### `OQ-11` — Default Privilege Templates (`pg_default_acl` Expanded via `aclexplode`) for `public` & Global Scope

```sql
-- OQ-11: Default Privilege Templates (`pg_default_acl` Expanded via `aclexplode`) for `public` & Global Scope
SELECT
    d.oid AS defacl_oid,
    d.defaclrole AS target_creator_role_oid,
    pg_catalog.pg_get_userbyid(d.defaclrole) AS target_creator_role,
    CASE WHEN d.defaclnamespace = 0::OID THEN '<GLOBAL>' ELSE n.nspname END AS target_schema,
    d.defaclobjtype AS obj_type_code,
    CASE d.defaclobjtype
        WHEN 'r' THEN 'TABLE_OR_VIEW'
        WHEN 'S' THEN 'SEQUENCE'
        WHEN 'f' THEN 'FUNCTION_OR_ROUTINE'
        WHEN 'T' THEN 'TYPE'
        WHEN 'n' THEN 'SCHEMA'
        ELSE d.defaclobjtype::TEXT
    END AS obj_type_label,
    CASE WHEN acl.grantor IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantor)
    END AS defacl_grantor_name,
    CASE WHEN acl.grantee = 0::OID THEN 'PUBLIC'
         WHEN acl.grantee IS NULL THEN NULL
         ELSE pg_catalog.pg_get_userbyid(acl.grantee)
    END AS defacl_grantee_name,
    acl.privilege_type AS defacl_privilege_type,
    acl.is_grantable AS defacl_is_grantable
FROM pg_catalog.pg_default_acl d
LEFT JOIN pg_catalog.pg_namespace n ON n.oid = d.defaclnamespace
LEFT JOIN LATERAL pg_catalog.aclexplode(d.defaclacl) AS acl ON TRUE
WHERE d.defaclnamespace = 0::OID
   OR n.nspname = 'public'
ORDER BY target_schema, target_creator_role, d.defaclobjtype, defacl_grantee_name;
```

### `OQ-12A` — Migration History Table Discovery, Privilege Check & Column/Type Schema Gate (`A1711-02`)

```sql
-- OQ-12A: Migration History Table Discovery, Privilege Check & Column/Type Schema Gate (`A1711-02`)
SELECT
    n.nspname AS schema_name,
    c.oid AS rel_oid,
    c.relname AS table_name,
    c.relkind,
    pg_catalog.pg_get_userbyid(c.relowner) AS owner_name,
    pg_catalog.has_schema_privilege(current_user, n.oid, 'USAGE') AS can_use_schema,
    pg_catalog.has_table_privilege(current_user, c.oid, 'SELECT') AS can_select_table,
    (
        SELECT pg_catalog.format_type(a.atttypid, a.atttypmod)
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = c.oid
          AND a.attnum > 0
          AND NOT a.attisdropped
          AND a.attname = 'version'
        LIMIT 1
    ) AS version_col_type,
    (
        SELECT pg_catalog.format_type(a.atttypid, NULL)
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = c.oid
          AND a.attnum > 0
          AND NOT a.attisdropped
          AND a.attname = 'version'
        LIMIT 1
    ) AS version_base_type,
    (
        SELECT pg_catalog.format_type(a.atttypid, a.atttypmod)
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = c.oid
          AND a.attnum > 0
          AND NOT a.attisdropped
          AND a.attname = 'name'
        LIMIT 1
    ) AS name_col_type,
    (
        SELECT pg_catalog.format_type(a.atttypid, NULL)
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = c.oid
          AND a.attnum > 0
          AND NOT a.attisdropped
          AND a.attname = 'name'
        LIMIT 1
    ) AS name_base_type,
    ARRAY(
        SELECT a.attname || ':' || pg_catalog.format_type(a.atttypid, a.atttypmod)
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = c.oid
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY a.attnum
    ) AS confirmed_columns,
    (
        n.nspname = 'supabase_migrations'
        AND c.relname = 'schema_migrations'
        AND c.relkind IN ('r', 'p', 'v')
        AND EXISTS (
            SELECT 1
            FROM pg_catalog.pg_attribute a
            WHERE a.attrelid = c.oid
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attname = 'version'
              AND pg_catalog.format_type(a.atttypid, NULL) IN ('text', 'character varying')
        )
        AND EXISTS (
            SELECT 1
            FROM pg_catalog.pg_attribute a
            WHERE a.attrelid = c.oid
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attname = 'name'
              AND pg_catalog.format_type(a.atttypid, NULL) IN ('text', 'character varying')
        )
    ) AS oq_12b_schema_type_compatible,
    (
        n.nspname = 'supabase_migrations'
        AND c.relname = 'schema_migrations'
        AND c.relkind IN ('r', 'p', 'v')
        AND pg_catalog.has_schema_privilege(current_user, n.oid, 'USAGE')
        AND pg_catalog.has_table_privilege(current_user, c.oid, 'SELECT')
        AND EXISTS (
            SELECT 1
            FROM pg_catalog.pg_attribute a
            WHERE a.attrelid = c.oid
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attname = 'version'
              AND pg_catalog.format_type(a.atttypid, NULL) IN ('text', 'character varying')
        )
        AND EXISTS (
            SELECT 1
            FROM pg_catalog.pg_attribute a
            WHERE a.attrelid = c.oid
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attname = 'name'
              AND pg_catalog.format_type(a.atttypid, NULL) IN ('text', 'character varying')
        )
    ) AS oq_12b_gate_passed
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE (n.nspname = 'supabase_migrations')
   OR (
       c.relkind IN ('r', 'p', 'v')
       AND c.relname ILIKE '%migration%'
       AND n.nspname NOT IN ('pg_catalog', 'information_schema')
   )
ORDER BY n.nspname, c.relname;
```

### `OQ-12B` — CONDITIONAL — Chronological Read of `supabase_migrations.schema_migrations` by Overflow-Free Digit-String Order (`A1713-01`) *(CONDITIONAL ON `OQ-12A` SCHEMA & TYPE GATE)*

```sql
-- OQ-12B: CONDITIONAL — Chronological Read of `supabase_migrations.schema_migrations` by Overflow-Free Digit-String Order (`A1713-01`)
-- CONDITIONAL QUERY (A1711-02 / A1713-01): Execute ONLY AFTER inspecting OQ-12A output and confirming
-- that OQ-12A returned row (schema_name = 'supabase_migrations', table_name = 'schema_migrations') with ALL FOUR:
--   1. can_use_schema = true AND can_select_table = true,
--   2. version_base_type IN ('text', 'character varying')  -- required by regex (~) and ltrim/length string ops below,
--   3. name_base_type IN ('text', 'character varying'), AND
--   4. oq_12b_gate_passed = true.
-- If table is absent -> SKIPPED_TABLE_ABSENT.
-- If version/name column is missing, has an incompatible type, or cannot be established -> SKIPPED_SCHEMA_MISMATCH.
-- If schema/type is compatible but can_use_schema/can_select_table is false -> SKIPPED_NO_PRIVILEGE.
SELECT
    sm.version,
    sm.name
FROM supabase_migrations.schema_migrations sm
CROSS JOIN LATERAL (
    SELECT
        (sm.version IS NOT NULL AND sm.version ~ '^[0-9]+$') AS is_digit_only,
        CASE
            WHEN sm.version IS NOT NULL AND sm.version ~ '^[0-9]+$'
            THEN COALESCE(NULLIF(pg_catalog.ltrim(sm.version, '0'), ''), '0')
            ELSE NULL
        END AS norm_digits
) AS v
ORDER BY
    CASE
        WHEN v.is_digit_only THEN 0
        WHEN sm.version IS NOT NULL THEN 1
        ELSE 2
    END ASC,
    pg_catalog.length(v.norm_digits) DESC NULLS LAST,
    v.norm_digits COLLATE "C" DESC NULLS LAST,
    sm.version COLLATE "C" DESC NULLS LAST
LIMIT 100;
```

---

## 3. VALIDATION, `OQ-02D` BRANCH AUDIT & THREE-LEVEL VERIFICATION BOUNDARY

### 3.1 Explicit Distinction Between Verification Levels

**Actual PostgreSQL execution has NOT been performed and is NOT authorized in this stage.**

| Verification Level | Status in Stage 1.7.1.8 | What Was Checked | Boundary / What Is NOT Claimed |
|---|---|---|---|
| **1. Static Validation** *(Automated Script Checks)* | **`PERFORMED (20/20 PASS)`** | Byte-for-byte comparison of all 20 SQL statements against `stage_1_7_1_6_operator_catalog_queries.md` (`20/20` identical); single-statement `SELECT`/`WITH ... SELECT` shape check; zero DDL/DML/`SET ROLE`/`GRANT`/`REVOKE`/RPC tokens; `OQ-02D` `scoped_roles` (`2` branches × `6` columns) and outer `UNION ALL` (`3` branches × `22` columns) exact alias/order alignment; `OQ-12B` comparator unit vectors; `.env` secret non-exposure check. | Does not invoke a live PostgreSQL parser/executor or claim runtime DB verification. |
| **2. Manual SQL Syntax & Semantic Inspection** *(Static Review)* | **`PERFORMED (20/20 INSPECTED)`** | Manual verification of PostgreSQL 12–17+ catalog types, `OQ-02D` role/privilege scoping (`sr.role_exists` guards returning `NULL` when absent, `sr.role_name = current_user` guard on `'CREATE WITH GRANT OPTION'`), `OQ-02C` `PUBLIC` (`0::OID`) `CREATE` exposure, `OQ-08C` four-prerequisite + superuser decomposition, and Scenarios A/B/C fail-closed `NOT VERIFIED` rules. | Static manual inspection does not replace actual execution on the target PostgreSQL instance. |
| **3. Actual PostgreSQL Execution** *(Database Runtime)* | **`NOT PERFORMED (NOT AUTHORIZED)`** | Zero connections to Supabase Production or any local/remote database; zero SQL statements executed. | Zero runtime database execution or live migration readiness is claimed. |

### 3.2 `OQ-02D` `UNION ALL` Column Consistency & Role/Privilege Reference Audit

- **CTE `scoped_roles` (`2` `UNION ALL` branches × `6` columns):**
  - Branch 1 (`pg_catalog.pg_roles r`): `(role_oid OID, role_name NAME, role_exists BOOLEAN [TRUE], rolsuper BOOLEAN, rolinherit BOOLEAN, rolbypassrls BOOLEAN)` — naturally deduplicated by unique catalog index on `pg_roles.rolname` even when `current_user = session_user`.
  - Branch 2 (`WHERE NOT EXISTS (... r2.rolname = 'tokocrypto_phase_a_writer')`): `(NULL::OID AS role_oid, 'tokocrypto_phase_a_writer'::NAME AS role_name, FALSE AS role_exists, NULL::BOOLEAN AS rolsuper, NULL::BOOLEAN AS rolinherit, NULL::BOOLEAN AS rolbypassrls)` — mutually exclusive with Branch 1 for `'tokocrypto_phase_a_writer'`, guaranteeing exactly one `'tokocrypto_phase_a_writer'` row per inspected object without fabricating an OID.
- **Outer Query (`3` `UNION ALL` branches × `22` columns, `12` guarded `has_*_privilege` calls):**

| Ord | Column Name | PostgreSQL Type | Branch 1 (`SCHEMA`: `public`) | Branch 2 (`TABLE`: `target_tables`) | Branch 3 (`SEQUENCE`: `target_sequences`) |
|---|---|---|---|---|---|
| 1–4 | `object_kind`, `object_schema`, `object_name`, `object_oid` | `TEXT`, `NAME`, `NAME`, `OID` | `'SCHEMA'`, `n.nspname`, `n.nspname`, `n.oid` | `'TABLE'`, `tt.tbl_schema`, `tt.tbl_name`, `tt.tbl_oid` | `'SEQUENCE'`, `ts.seq_schema`, `ts.seq_name`, `ts.seq_oid` |
| 5–10 | `role_name`, `role_exists`, `role_oid`, `role_is_super`, `role_rolinherit`, `role_bypassrls` | `NAME`, `BOOL`, `OID`, `BOOL`×3 | `sr.*` (`NULL` attrs when `role_exists = false`) | `sr.*` (`NULL` attrs when `role_exists = false`) | `sr.*` (`NULL` attrs when `role_exists = false`) |
| 11–12 | `eff_schema_usage`, `eff_schema_create` | `BOOLEAN` | `CASE WHEN sr.role_exists THEN has_schema_privilege(sr.role_oid, n.oid, ...) ELSE NULL END` | `NULL::BOOLEAN` | `NULL::BOOLEAN` |
| 13 | `eff_schema_create_with_grant_option` | `BOOLEAN` | `CASE WHEN sr.role_exists AND sr.role_name = current_user THEN has_schema_privilege(sr.role_oid, n.oid, 'CREATE WITH GRANT OPTION') ELSE NULL END` | `NULL::BOOLEAN` | `NULL::BOOLEAN` |
| 14–19 | `eff_select`, `eff_insert`, `eff_update`, `eff_delete`, `eff_truncate`, `eff_trigger` | `BOOLEAN`×6 | `NULL::BOOLEAN`×6 | `CASE WHEN sr.role_exists THEN has_table_privilege(sr.role_oid, tt.tbl_oid, ...) ELSE NULL END` | `NULL::BOOLEAN`×6 |
| 20–22 | `eff_seq_usage`, `eff_seq_select`, `eff_seq_update` | `BOOLEAN`×3 | `NULL::BOOLEAN`×3 | `NULL::BOOLEAN`×3 | `CASE WHEN sr.role_exists THEN has_sequence_privilege(sr.role_oid, ts.seq_oid, ...) ELSE NULL END` |

### 3.3 Full 20-Query Validation Matrix (`OQ-01` – `OQ-12B`)

| Query ID | Byte-for-Byte Identical to `1.7.1.6`? | Conditional Gate | Static Validation | Manual SQL Syntax Inspection | Actual PostgreSQL Execution | PG Compatibility Range |
|---|---|---|---|---|---|---|
| `OQ-01` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | Query: PG `12–17+`; Phase A Gate: PG `16+` (`>= 160000`) |
| `OQ-02A` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-02B` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-02C` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-02D` | `YES (100% identical)` | `NO` | `PASS (WITH, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-03` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-04` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-05` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-06` | `YES (100% identical)` | `NO` | `PASS (WITH, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-07` | `YES (100% identical)` | `NO` | `PASS (WITH, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ (note: `deptype = 'x'` introduced in PG 13) |
| `OQ-08A` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-08B` | `YES (100% identical)` | `NO` | `PASS (WITH, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | Query: PG `12–17+` (`to_jsonb(am)` + `rolinherit` fallback); Phase A Contract: PG `16+` |
| `OQ-08C` | `YES (100% identical)` | `NO` | `PASS (WITH, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | Query: PG `12–17+` (`to_jsonb(am)` + `rolinherit` fallback); Phase A Contract: PG `16+` |
| `OQ-09` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-09B` | `YES (100% identical)` | `NO` | `PASS (WITH, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-10A` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-10B` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-11` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-12A` | `YES (100% identical)` | `NO` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ |
| `OQ-12B` | `YES (100% identical)` | `YES (OQ-12A gate)` | `PASS (SELECT, 1 stmt)` | `INSPECTED — VALID` | `NOT EXECUTED` | PostgreSQL 12–17+ (Conditional on `OQ-12A` `oq_12b_gate_passed = true`) |

### 3.4 Detailed Query-by-Query Specifications & Semantic Interpretation

#### `OQ-01` — PostgreSQL Engine Version, Session/Runner Role Attributes, Database Owner & `public` Schema Owner
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** Query: PG `12–17+`; Phase A Gate: PG `16+` (`>= 160000`)
- **Purpose:** Menentukan versi aktual engine PostgreSQL (`server_version_num`, khususnya apakah `>= 160000` yang menjadi **prasyarat mutlak kontrak keamanan Phase A** untuk `pg_auth_members.inherit_option`/`set_option` dan `createrole_self_grant`), nilai GUC non-sensitif `createrole_self_grant` (`missing_ok = true` sehingga aman mengembalikan `NULL` di PG 12–15), nama database sesi saat ini, identitas `current_user`/`session_user` beserta atribut keamanannya, owner database (`datdba`), dan owner skema `public` (`nspowner`).
- **Expected Output Fields:** `pg_version_banner`, `server_version`, `server_version_num`, `supports_pg16_role_options`, `is_pg17_or_newer`, `createrole_self_grant_guc`, `current_db`, `db_owner_oid`, `db_owner_name`, `cur_user`, `cur_user_oid`, `cur_user_is_super`, `cur_user_createrole`, `cur_user_bypassrls`, `sess_user`, `sess_user_oid`, `sess_user_is_super`, `cur_schema`, `public_schema_oid`, `public_schema_owner_oid`, `public_schema_owner_name`.
- **Interpretation:**
  - **PENTING (`OQ171-05`):** `current_db` (`pg_catalog.current_database()`, yang pada seluruh proyek Supabase Cloud umumnya bernilai `'postgres'`) **TIDAK membuktikan project reference Supabase** dan tidak membedakan production dari staging/dev. Operator **WAJIB** memverifikasi project ref pada URL browser Dashboard dan project selector secara independen sebelum menjalankan query apa pun; jika identitas proyek meragukan, **STOP**.
  - **Prasyarat Versi Phase A (`A1711-05`):** Walaupun paket diagnostik `OQ-01` s.d. `OQ-12B` aman dieksekusi pada PostgreSQL 12–17+, kontrak keamanan `scripts/add_tokocrypto_phase_a_ownership.sql` **secara tegas mewajibkan PostgreSQL 16+ (`supports_pg16_role_options = true`, `server_version_num >= 160000`)**. Jika bernilai `false` (PostgreSQL 12–15), arsitektur isolasi role Phase A (`WITH SET FALSE`) tidak didukung oleh engine.
  - **Pemisahan Jalur Superuser vs Non-Superuser (`A1714-01`, Stage 1.7.1.8):**
    - Jika `cur_user_is_super = true`, `current_user` adalah `SUPERUSER` yang di level kernel PostgreSQL mem-bypass pemeriksaan kepemilikan objek lama, `check_can_set_role`, dan `ACL_CREATE` pada `ALTER TABLE / FUNCTION ... OWNER TO` (namun tetap tunduk pada pembatas non-katalog platform seperti `supautils` / event trigger).
    - Jika `cur_user_is_super = false`, kelayakan transfer kepemilikan ke `tokocrypto_phase_a_writer` wajib memenuhi **seluruh** prasyarat independen pada **`OQ-08C`**, **`OQ-02B`/`OQ-09`**, **`OQ-02C`**, dan **`OQ-02D`**. Atribut `cur_user_createrole = true` dan nilai `createrole_self_grant_guc` pada `OQ-01` juga menjelaskan mengapa pada PostgreSQL 16+ pembuatan role baru dengan `SET LOCAL createrole_self_grant = ''` hanya memberi `ADMIN OPTION` (`set_option = false`) dan **tidak otomatis** memberi kemampuan `SET ROLE` tanpa `GRANT ... WITH SET TRUE` eksplisit; setiap prasyarat yang belum terbukti dari katalog saat ini wajib berstatus **`NOT VERIFIED`**.
- **Zero-Row Meaning:** Tidak terjadi pada sesi PostgreSQL normal karena `d.datname = pg_catalog.current_database()` selalu cocok tepat 1 baris.
- **Permission Error Meaning:** Menunjukkan role sesi dibatasi dari membaca `pg_database` / `pg_roles`; catat `NOT VERIFIED`.
- **Conclusiveness:** **Konklusif untuk versi engine PostgreSQL & atribut sesi SQL; TIDAK konklusif secara mandiri untuk identitas project ref Supabase** (wajib dipasangkan dengan verifikasi URL/selector Dashboard).

#### `OQ-02A` — Existence & Catalog OIDs of Target Tables, Sequences, and `(entry_order_id)` Indexes
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Membuktikan secara konklusif melalui resolusi katalog (`to_regclass`) apakah `public."Toko_Crypto_Spot"`, `public.trades_tokocrypto`, kedua sequence kandidat, dan kedua index kandidat ada beserta OID masing-masing.
- **Expected Output Fields:** `canon_table_oid`, `canon_table_exists`, `legacy_table_oid`, `legacy_table_exists`, `canon_seq_oid`, `legacy_seq_oid`, `canon_entry_idx_oid`, `legacy_entry_idx_oid`.
- **Interpretation:**
  - `canon_table_exists = true` dan `legacy_table_exists = false` membuktikan secara konklusif bahwa `public.trades_tokocrypto` benar-benar tidak ada di `pg_class` (bukan sekadar tersembunyi dari PostgREST).
  - Jika keduanya `true`, terdapat konflik dua tabel aktual (`MIGRATION_TABLE_CONFLICT`).
  - Jika `canon_seq_oid` dan `legacy_seq_oid` keduanya `NOT NULL`, terdapat konflik dua sequence (`MIGRATION_SEQUENCE_CONFLICT`).
- **Zero-Row Meaning:** Tidak pernah 0 baris (query skalar tanpa `FROM`, selalu menghasilkan tepat 1 baris).
- **Permission Error Meaning:** Pembatasan non-standar terhadap `pg_catalog`; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk keberadaan dan OID kedelapan objek bernama tersebut di skema `public`.

#### `OQ-02B` — Relation Metadata, Owner, RLS Flags & Direct/Default Catalog ACL Entries (`relacl` via `aclexplode`)
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Mengambil metadata katalog (`relkind`, `relpersistence`, `relispartition`, `relreplident`, `relrowsecurity`, `relforcerowsecurity`, owner) serta **entri ACL langsung/default katalog** hasil ekspansi `pg_catalog.aclexplode()` atas `c.relacl` (atau `pg_catalog.acldefault()` bila `c.relacl IS NULL`) pada relasi target, sequence terkait, dan relasi tabel/view/sequence bernama `*toko*` (`A1711-01`). **Catatan:** Query ini hanya menginspeksi entri ACL langsung/default pada katalog objek, **bukan** hak efektif yang diwariskan melalui role membership, predefined roles (`pg_read_all_data`/`pg_write_all_data`), atau `rolsuper` (hak efektif dievaluasi terpisah pada `OQ-02D`).
- **Expected Output Fields:** `schema_name`, `rel_oid`, `relname`, `relkind`, `relpersistence`, `relispartition`, `relreplident`, `relrowsecurity`, `relforcerowsecurity`, `owner_oid`, `owner_name`, `relacl_uses_acldefault`, `acl_grantor_name`, `acl_grantee_name`, `acl_privilege_type`, `acl_is_grantable`.
- **Interpretation:**
  - Memverifikasi `Toko_Crypto_Spot` memiliki `relkind = 'r'`, `relpersistence = 'p'`, `relispartition = false`, `relforcerowsecurity = false`, dan `owner_name` berada dalam TCB.
  - **Semantik ACL (`A1711-01`):** `acl_grantee_name` dan `acl_privilege_type` hanya merepresentasikan **direct grants** yang tercatat di `c.relacl` (atau default ACL tipe objek dari `acldefault()` ketika `relacl_uses_acldefault = true`). Ketiadaan sebuah role pada output `OQ-02B` **TIDAK** membuktikan role tersebut tidak memiliki hak efektif — sebuah role tetap dapat memegang hak efektif melalui grant kepada `'PUBLIC'`, pewarisan role membership (`rolinherit` / `inherit_option`), predefined roles (`pg_read_all_data`/`pg_write_all_data`), atau `rolsuper`. Gunakan **`OQ-02D`** untuk memeriksa hak efektif.
- **Zero-Row Meaning:** Berarti tidak satu pun dari keempat objek target maupun relasi tabel/view/sequence `*toko*` ditemukan pada database yang sedang dibuka — indikasi kuat salah proyek/database; **STOP** dan verifikasi ulang identitas proyek Dashboard.
- **Permission Error Meaning:** Akses `pg_class` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Konklusif untuk metadata relasi, status RLS level tabel, owner, dan entri ACL langsung/default (`relacl`); TIDAK mencakup hak efektif terwariskan secara mandiri** (dipasangkan dengan `OQ-02D`).

#### `OQ-02C` — Schema `public` Direct/Default Catalog ACL Entries (`nspacl` via `aclexplode`)
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Memeriksa entri **ACL langsung/default katalog** (`CREATE` dan `USAGE`) yang tercatat pada `pg_namespace.nspacl` (atau `acldefault('n', nspowner)` bila `nspacl IS NULL`) untuk skema `public` (`A1711-01`). Digunakan untuk melihat grant langsung (termasuk kepada `'PUBLIC'`, `anon`, `authenticated`, `service_role`), sedangkan hak efektif skema `public` per role dievaluasi secara terpisah pada **`OQ-02D`**.
- **Expected Output Fields:** `schema_oid`, `schema_name`, `schema_owner`, `nspacl_uses_acldefault`, `acl_grantor_name`, `acl_grantee_name`, `acl_privilege_type`, `acl_is_grantable`.
- **Interpretation:**
  - **Semantik Direct/Default ACL vs Effective Privileges (`A1711-01`, Stage 1.7.1.8):** `OQ-02C` menampilkan entri ACL langsung/default katalog pada `pg_namespace.nspacl` (atau `acldefault('n', nspowner)` bila `nspacl IS NULL`), termasuk `acl_grantee_name = 'PUBLIC'` (`acl.grantee = 0::OID`), `acl_privilege_type = 'CREATE'`, `acl_is_grantable`, dan `schema_owner`. `OQ-02C` **bukan** perhitungan hak efektif pewarisan antar-role bernama (yang dievaluasi pada **`OQ-02D`**).
  - **Aturan `PUBLIC` `CREATE` untuk `tokocrypto_phase_a_writer` (Scenario B & Scenario C — `A1718-02`):**
    1. **Berlaku bagi Role yang Dibuat Kemudian:** Di PostgreSQL, privilege yang diberikan kepada pseudo-role `PUBLIC` (`0::OID`) berlaku otomatis bagi seluruh role di database — termasuk role `NOINHERIT` seperti `tokocrypto_phase_a_writer` segera setelah role tersebut dibuat.
    2. **Syarat Kritis Urutan pencabutan (`REVOKE ... FROM PUBLIC`) sebelum `ALTER ... OWNER TO`:** `PUBLIC` `CREATE` pada `OQ-02C` hanya memenuhi syarat `CREATE` pemilik baru pada `ALTER TABLE / FUNCTION ... OWNER TO tokocrypto_phase_a_writer` **apabila `PUBLIC` masih memegang `CREATE` pada saat `ALTER ... OWNER TO` dieksekusi**. Apabila skrip migrasi mencabut `CREATE` dari `PUBLIC` **sebelum** menjalankan `ALTER ... OWNER TO` (sebagaimana `scripts/add_tokocrypto_phase_a_ownership.sql` Section 10.2 mengeksekusi `REVOKE CREATE ON SCHEMA public FROM PUBLIC, ...` sebelum `ALTER FUNCTION ... OWNER TO tokocrypto_phase_a_writer` di Section 10.3), maka `PUBLIC` **tidak lagi** menyediakan `CREATE` saat transfer berlangsung, sehingga eksekutor non-superuser tetap wajib memegang otoritas grant/revoke skema (`OQ-02D.eff_schema_create_with_grant_option = true`) untuk menerbitkan `GRANT CREATE ON SCHEMA public TO tokocrypto_phase_a_writer` sementara.
    3. **Jangan Menyamakan `PUBLIC` `CREATE` dengan `CREATE WITH GRANT OPTION` maupun Hak `CREATE` Eksekutor:** Entri `PUBLIC` `CREATE` biasa (`acl_is_grantable = false`) **bukan** `CREATE WITH GRANT OPTION` (tidak memberi wewenang me-grant/me-revoke ACL skema), dan tetap terpisah dari hak `CREATE` milik `current_user`.
- **Zero-Row Meaning:** Skema `public` tidak ditemukan di database saat ini.
- **Permission Error Meaning:** Akses `pg_namespace` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Konklusif untuk entri ACL langsung/default (`nspacl`) pada skema `public` — termasuk apakah `'PUBLIC'` saat ini memegang `CREATE` (`acl_grantee_name = 'PUBLIC'`, `acl_privilege_type = 'CREATE'`) dan flag `acl_is_grantable` per entri; bukan perhitungan hak efektif pewarisan antar-role bernama** (dipasangkan dengan `OQ-02D`).

#### `OQ-02D` — Effective Privileges (`has_schema_privilege` / `has_table_privilege` / `has_sequence_privilege`) & Executor Schema Grant Authority
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Mengevaluasi secara read-only **hak efektif aktual** tanpa `SET ROLE` pada skema `public`, tabel target, dan sequence target bagi `current_user`, `session_user`, role runtime PostgREST yang ada, serta secara **eksplisit merepresentasikan `tokocrypto_phase_a_writer` baik saat sudah ada (`role_exists = true`) maupun sebelum dibuat (`role_exists = false`, `role_oid = NULL`, hasil privilege `NULL`)**; sekaligus menambahkan kolom terpisah yang terlingkup sempit khusus `current_user` pada skema `public` (`eff_schema_create_with_grant_option` via `'CREATE WITH GRANT OPTION'`) untuk membedakan hak `CREATE` biasa dari otoritas me-grant `CREATE` (`A1711-01`, Stage 1.7.1.6).
- **Expected Output Fields:** `object_kind`, `object_schema`, `object_name`, `object_oid`, `role_name`, `role_exists`, `role_oid`, `role_is_super`, `role_rolinherit`, `role_bypassrls`, `eff_schema_usage`, `eff_schema_create`, `eff_schema_create_with_grant_option`, `eff_select`, `eff_insert`, `eff_update`, `eff_delete`, `eff_truncate`, `eff_trigger`, `eff_seq_usage`, `eff_seq_select`, `eff_seq_update`.
- **Interpretation:**
  - **Representasi Eksplisit `tokocrypto_phase_a_writer` Sebelum maupun Sesudah Dibuat (Stage 1.7.1.6, Stage 1.7.1.8):**
  - **`role_exists = false` (`role_oid IS NULL` — Scenario B):** Role `tokocrypto_phase_a_writer` **belum dibuat** di `pg_roles`; tidak ada OID yang dikarang, dan seluruh kolom privilege (`eff_schema_create`, `eff_schema_usage`, `eff_*`) dikembalikan sebagai **`NULL`** (**bukan `false` dan dilarang keras ditafsirkan sebagai `PASS`**). Nilai `NULL` menandakan hak efektif role tersebut belum dapat diamati langsung sebagai role yang ada.
  - **`role_exists = true` (`role_oid IS NOT NULL` — Scenario A):** Mengukur secara eksplisit hak efektif aktual `tokocrypto_phase_a_writer` tanpa `SET ROLE` pada skema `public` (`eff_schema_create`, `eff_schema_usage`), tabel target, dan sequence target.
  - **Pemisahan Tegas Empat Konsep Privilege & Batas `eff_schema_create_with_grant_option` (`A1718-01`, `A1718-02`):**
    1. **Hak `CREATE` milik pemilik baru (`role_name = 'tokocrypto_phase_a_writer'`, kolom `eff_schema_create`):** Mengukur syarat pemilik baru untuk `ALTER ... OWNER TO` saat `role_exists = true` (`NULL` saat `role_exists = false`; periksa juga `OQ-02C` untuk `PUBLIC` `CREATE` beserta urutan pencabutannya).
    2. **Otoritas grant skema milik eksekutor (`role_name = current_user`, kolom `eff_schema_create_with_grant_option`):** Dievaluasi melalui `pg_catalog.has_schema_privilege(sr.role_oid, n.oid, 'CREATE WITH GRANT OPTION')` khusus baris `current_user` pada skema `public` (`NULL` pada role lain dan objek non-skema). **PENTING:** Kolom ini **hanya** membuktikan apakah `current_user` (tanpa `SET ROLE`) memiliki otoritas me-grant `CREATE` pada skema `public`; kolom ini **TIDAK membuktikan kemampuan `SET ROLE` ke `tokocrypto_phase_a_writer`** (baik yang sudah ada maupun yang belum dibuat) dan **tidak** identik dengan `PUBLIC` `CREATE`.
    3. **Hak `CREATE` biasa milik eksekutor (`role_name = current_user`, kolom `eff_schema_create`):** Hanya membuktikan apakah `current_user` dapat membuat/mengganti objek di skema `public`; `eff_schema_create = true` **tidak pernah** menggantikan hak `CREATE` milik `tokocrypto_phase_a_writer` dan **tidak** berarti `eff_schema_create_with_grant_option = true`.
    4. **Jalur `SUPERUSER` (`role_is_super = true` pada `current_user` / `OQ-01.cur_user_is_super = true`):** Didokumentasikan terpisah.
  - **Catatan Batas `has_*_privilege`:** Seluruh fungsi `has_*_privilege` menghitung hak efektif aktif **tanpa `SET ROLE`**. Jika `current_user` hanya dapat memperoleh hak melalui `SET ROLE <owner>` (mis. edge `INHERIT FALSE, SET TRUE`), `OQ-02D` melaporkan `false` pada `current_user`; kemampuan `SET ROLE` dievaluasi secara terpisah di `OQ-08B` dan `OQ-08C`.
- **Zero-Row Meaning:** Skema `public` tidak ditemukan dan seluruh tabel/sequence target tidak ada.
- **Permission Error Meaning:** Akses `pg_roles` / `pg_class` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk hak efektif aktif tanpa `SET ROLE` bagi seluruh role yang ada (`role_exists = true`), otoritas `CREATE WITH GRANT OPTION` milik `current_user` pada skema `public`, serta status keberadaan eksplisit (`role_exists = false` dengan privilege `NULL`) apabila `tokocrypto_phase_a_writer` belum dibuat.

#### `OQ-03` — Complete Column Definitions for Both `public."Toko_Crypto_Spot"` and `public.trades_tokocrypto`
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Mengambil definisi kolom lengkap (posisi ordinal, tipe SQL lengkap termasuk `NUMERIC(p,s)`, nama UDT `typname`, `is_nullable`, `attrdef_oid`, ekspresi `DEFAULT`, `attidentity`, `attgenerated`, dan sequence terkait) untuk **kedua** relasi (`Toko_Crypto_Spot` dan `trades_tokocrypto`, mana pun yang ada).
- **Expected Output Fields:** `table_schema`, `table_oid`, `table_name`, `ordinal_position`, `column_name`, `sql_data_type`, `udt_name`, `is_nullable`, `attnotnull`, `attrdef_oid`, `default_expression`, `identity_generation`, `generated_kind`, `linked_serial_or_identity_seq`.
- **Interpretation:**
  - Memverifikasi presisi/skala aktual kolom `numeric` serta nullability dan default seluruh kolom.
  - Pada kolom `id`, membedakan `IDENTITY` (`identity_generation IN ('a','d')`, `attrdef_oid IS NULL`) dari `SERIAL`/default biasa (`identity_generation = ''`, `attrdef_oid IS NOT NULL`).
- **Zero-Row Meaning:** Baik `public."Toko_Crypto_Spot"` maupun `public.trades_tokocrypto` tidak ada di skema `public`.
- **Permission Error Meaning:** Akses `pg_attribute` / `pg_attrdef` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk definisi seluruh kolom pada kedua relasi target.

#### `OQ-04` — Complete Index Inventory, Validity, Uniqueness, Partial Predicates & Replica Identity
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Menginventarisasi seluruh index pada `public."Toko_Crypto_Spot"` dan `public.trades_tokocrypto`, termasuk metode akses (`amname`), `indisunique`, `indisprimary`, `indisvalid`, `indisready`, `indisreplident`, kolom terindeks, `partial_predicate`, `index_expressions`, dan DDL lengkap (`pg_get_indexdef`).
- **Expected Output Fields:** `table_schema`, `table_oid`, `table_name`, `index_oid`, `index_name`, `index_am`, `indisunique`, `indisprimary`, `indisvalid`, `indisready`, `indisreplident`, `indnatts`, `indnkeyatts`, `indexed_columns`, `partial_predicate`, `index_expressions`, `index_definition`.
- **Interpretation:**
  - Memastikan apakah index pada `(entry_order_id)` saat ini bernama `idx_toko_entry_order`, `idx_toko_spot_entry_order_unique`, keduanya, atau nama lain yang memicu `INDEX_RECONCILIATION_FAILED`.
  - Memastikan `indisreplident = false` pada `idx_toko_entry_order` (karena `indisreplident = true` di PostgreSQL memblokir `DROP INDEX`, dan juga ditolak secara eksplisit oleh guard preflight skrip migrasi JustTrades).
- **Zero-Row Meaning:** Tidak ada index sama sekali pada kedua tabel target (atau kedua tabel tidak ada).
- **Permission Error Meaning:** Akses `pg_index` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk seluruh index dan status replica identity index.

#### `OQ-05` — Constraints (`PK`, `UNIQUE`, `CHECK`, `EXCLUDE`) & Outbound/Inbound Foreign Keys
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Menginventarisasi seluruh constraint pada `public."Toko_Crypto_Spot"` dan `public.trades_tokocrypto`, termasuk inbound `FOREIGN KEY` (`confrelid`) dari tabel lain yang mungkin merujuk ke index target (`conindid`).
- **Expected Output Fields:** `constraint_direction`, `constraint_oid`, `constraint_name`, `constraint_type`, `is_validated`, `owning_table`, `referenced_table`, `backing_index_oid`, `backing_index_name`, `constraint_definition`.
- **Interpretation:**
  - Memeriksa nama PK constraint (`trades_tokocrypto_pkey` vs `Toko_Crypto_Spot_pkey`) dan memastikan `idx_toko_entry_order` tidak dipakai sebagai `backing_index_oid` oleh constraint atau inbound FK mana pun.
- **Zero-Row Meaning:** Tidak ada constraint keluar maupun masuk pada relasi target.
- **Permission Error Meaning:** Akses `pg_constraint` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk seluruh constraint dan foreign key terkait relasi target.

#### `OQ-06` — Sequence Inventory, Ownership Edges (`'a'`/`'i'`) & `pg_attrdef` Default Dependencies (`'n'`) by OID
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Memverifikasi seluruh sequence terkait dan rantai dependensi OID-nya tanpa mencampuradukkan label kolom (`OQ171-03`): memisahkan secara tegas (1) kepemilikan sequence `pg_class(sequence) -> pg_class(owning_table)` (`deptype IN ('a','i')` atau `NULL` untuk orphan sequence) pada kolom `owning_table_*`, dari (2) dependensi ekspresi default `pg_attrdef -> pg_class(referenced_sequence)` (`deptype = 'n'`) pada kolom `attrdef_*` dan `sequence_*`. Tidak memanggil `nextval`/`setval`/`currval` dan tidak menyimpulkan berdasarkan nama.
- **Expected Output Fields:** `record_kind`, `deptype`, `sequence_oid`, `sequence_schema`, `sequence_name`, `sequence_data_type`, `sequence_owner_role`, `owning_table_oid`, `owning_table_schema`, `owning_table_name`, `owning_column_attnum`, `owning_column_name`, `attrdef_oid`, `attrdef_table_oid`, `attrdef_table_schema`, `attrdef_table_name`, `attrdef_column_attnum`, `attrdef_column_name`, `dep_obj_description`, `dep_ref_description`.
- **Interpretation:**
  - **`record_kind = 'SEQUENCE_OWNERSHIP'`:** Setiap baris merepresentasikan sebuah sequence (`sequence_oid`, `sequence_schema`, `sequence_name`) beserta tabel/kolom pemiliknya di `pg_depend` (`owning_table_oid`, `owning_table_name`, `owning_column_name`) dengan `deptype = 'a'` (`SERIAL`/`OWNED BY`), `deptype = 'i'` (`IDENTITY`), atau `deptype IS NULL` (orphan sequence tanpa pemilik). Seluruh kolom `attrdef_*` bernilai `NULL`.
  - **`record_kind = 'ATTRDEF_DEFAULT_REFERENCE'`:** Setiap baris merepresentasikan dependensi ekspresi `DEFAULT` (`attrdef_oid` pada `attrdef_table_oid`/`attrdef_column_name`) terhadap sequence yang dirujuknya (`sequence_oid`, `sequence_schema`, `sequence_name`, umumnya `deptype = 'n'`). Seluruh kolom `owning_*` bernilai `NULL`.
  - Untuk kolom `SERIAL` yang sehat dan tidak ambigu, `sequence_oid` pada baris `ATTRDEF_DEFAULT_REFERENCE` (`attrdef_column_name = 'id'`) harus tunggal dan sama persis dengan `sequence_oid` yang memiliki `owning_table_oid = attrdef_table_oid` dan `owning_column_name = 'id'` pada baris `SEQUENCE_OWNERSHIP`. Untuk kolom `IDENTITY` murni, hanya baris `SEQUENCE_OWNERSHIP` dengan `deptype = 'i'` yang muncul (`0` baris `ATTRDEF`).
- **Zero-Row Meaning:** Berarti tidak ada satu pun sequence di skema `public`, tidak ada sequence lintas-skema yang dimiliki oleh tabel target, dan tidak ada `pg_attrdef` pada tabel target yang merujuk ke sequence mana pun.
- **Permission Error Meaning:** Akses `pg_sequence` / `pg_depend` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk verifikasi OID sequence, ownership `'a'`/`'i'`, referensi `pg_attrdef` `'n'`, dan deteksi orphan/custom/ambiguous sequence.

#### `OQ-07` — Extension (`deptype IN ('e','x')`), Partition (`pg_inherits` / `'P'` / `'S'`) & Index `pg_depend` Edges
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+ (note: `deptype = 'x'` introduced in PG 13)
- **Purpose:** Memeriksa secara berbasis pasangan **(identitas katalog + OID objek)** (`dep.classid = 'pg_catalog.pg_class'::REGCLASS AND dep.objid = t.obj_oid` vs `dep.refclassid = 'pg_catalog.pg_class'::REGCLASS AND dep.refobjid = t.obj_oid`, `A1713-02`, `A1714-02`) apakah `public."Toko_Crypto_Spot"`, `public.trades_tokocrypto`, atau salah satu index-nya memiliki dependensi keluar (`OUTBOUND_FROM_TARGET`), masuk (`INBOUND_TO_TARGET`), mandiri pada OID relasi yang sama (`SELF_ON_TARGET`), keanggotaan `pg_extension`, atau relasi pewarisan/partisi `pg_inherits` (`A1711-03`).
- **Expected Output Fields:** `target_oid`, `target_name`, `target_relkind`, `dep_direction`, `deptype`, `class_name`, `objid`, `objsubid`, `obj_description`, `ref_class_name`, `refobjid`, `refobjsubid`, `ref_description`, `extension_name`, `has_pg_inherits_link`.
- **Interpretation:**
  - **Klasifikasi Arah Berbasis Katalog + OID (`A1713-02`, `A1714-02`):** `dep_direction` menguji pasangan `(dep.classid, dep.objid)` dan `(dep.refclassid, dep.refobjid)` terhadap `'pg_catalog.pg_class'::REGCLASS` dan `t.obj_oid` sehingga mencakup seluruh kombinasi logis tanpa salah pelabelan diam-diam: `'OUTBOUND_FROM_TARGET'` bila hanya sisi dependen `(classid, objid)` yang cocok, `'INBOUND_TO_TARGET'` bila hanya sisi acuan `(refclassid, refobjid)` yang cocok, `'SELF_ON_TARGET'` sebagai cabang kelengkapan defensif apabila suatu baris `pg_depend` memiliki kedua sisi `(classid, objid)` sekaligus `(refclassid, refobjid)` yang sama-sama merujuk ke `('pg_catalog.pg_class'::REGCLASS, t.obj_oid)`, dan `'UNCLASSIFIED'` sebagai penjaga fallback. *(Catatan akurasi katalog PostgreSQL `A1714-02`: ekspresi kolom `DEFAULT` maupun `GENERATED ALWAYS AS (...) STORED` disimpan di katalog `pg_catalog.pg_attrdef`, sehingga dependensinya tercatat dengan `classid = 'pg_catalog.pg_attrdef'::REGCLASS` dan `refclassid = 'pg_catalog.pg_class'::REGCLASS` — yakni terklasifikasi sebagai `'INBOUND_TO_TARGET'`, bukan `'SELF_ON_TARGET'`.)*
  - **Pemisahan `DROP ... RESTRICT` vs `ALTER ... RENAME` (`A1711-03`):** **TIDAK** setiap dependensi masuk (`INBOUND_TO_TARGET`) memblokir `DROP` sekaligus `RENAME`. Di kernel PostgreSQL:
  1. **Operasi `ALTER TABLE / ALTER INDEX ... RENAME TO ...`:** Hanya memperbarui kolom `pg_class.relname` secara *in-place* tanpa mengubah OID objek. Karena referensi katalog internal PostgreSQL (`pg_depend`, `pg_constraint`, view, FK, trigger) disimpan berbasis OID, dependensi katalog biasa (`'n'`, `'a'`, `'i'`, `'P'`, `'S'`, `'x'`) **TIDAK** memblokir `RENAME` di level kernel PostgreSQL (bahkan me-rename index pembentuk constraint `'i'` diizinkan dan ikut me-rename `pg_constraint.conname`; risiko `RENAME` terletak pada benturan nama di skema tujuan atau kode/SQL dinamis yang merujuk string nama lama).
  2. **Operasi `DROP ... RESTRICT` (default `DROP TABLE` / `DROP INDEX`):** Diblokir atau diizinkan bergantung pada kombinasi `dep_direction` dan kode `deptype`:
     - **`'n'` (`DEPENDENCY_NORMAL`):** Objek dependen (`objid`) bergantung normal pada objek acuan (`refobjid`). Edge `INBOUND_TO_TARGET` `'n'` (mis. `FOREIGN KEY` tabel lain yang merujuk ke unique index/tabel target, atau view yang merujuk tabel target) **MEMBLOKIR** `DROP ... RESTRICT` (`SQLSTATE 2BP01`). Sebaliknya, edge `OUTBOUND_FROM_TARGET` `'n'` (mis. tabel bergantung pada skema/tipe kolomnya) **tidak** memblokir drop objek target itu sendiri. **Tidak** memblokir `RENAME`.
     - **`'a'` (`DEPENDENCY_AUTO`):** Sub-objek (`objid`) dihapus otomatis saat pemiliknya (`refobjid`) di-drop (bahkan pada `DROP ... RESTRICT`), namun sub-objek tetap boleh di-drop sendiri. Contoh normal: index memiliki edge `OUTBOUND_FROM_TARGET` `'a'` ke tabel/kolom induknya (tidak memblokir `DROP INDEX`); tabel memiliki edge `INBOUND_TO_TARGET` `'a'` dari index, constraint, sequence `SERIAL`, dan tipe kompositnya sendiri (tidak memblokir `DROP TABLE ... RESTRICT` kecuali sub-objek tersebut punya inbound `'n'` dari objek eksternal). **Tidak** memblokir `RENAME`.
     - **`'i'` (`DEPENDENCY_INTERNAL`):** `objid` adalah bagian internal tak terpisahkan dari `refobjid`. Contoh: index pembentuk constraint `PRIMARY KEY`/`UNIQUE`/`EXCLUDE` memiliki edge `OUTBOUND_FROM_TARGET` `'i'` ke `pg_constraint` — **MEMBLOKIR** `DROP INDEX` langsung (harus melalui `ALTER TABLE ... DROP CONSTRAINT`), tetapi **tidak** memblokir `ALTER INDEX ... RENAME`.
     - **`'P'` (`DEPENDENCY_PARTITION_PRI`) & `'S'` (`DEPENDENCY_PARTITION_SEC`):** Menghubungkan index/constraint partisi anak ke induk partisi (`'P'`) dan tabel partisi anak (`'S'`). Edge `OUTBOUND_FROM_TARGET` `'P'`/`'S'` pada index partisi anak **MEMBLOKIR** `DROP INDEX` langsung pada partisi anak (harus dikelola dari index induk), namun `ALTER INDEX ... RENAME` tetap diizinkan oleh PostgreSQL.
     - **`'e'` (`DEPENDENCY_EXTENSION`):** `objid` dimiliki oleh ekstensi (`pg_extension`). Edge `OUTBOUND_FROM_TARGET` `'e'` **MEMBLOKIR** `DROP TABLE` / `DROP INDEX` langsung di luar `DROP EXTENSION`. Me-rename objek `'e'` tidak disarankan karena merusak ekspektasi skrip upgrade ekstensi.
     - **`'x'` (`DEPENDENCY_AUTO_EXTENSION`, PG 13+):** `objid` ikut terhapus otomatis bila ekstensi di-drop, **TETAPI berbeda dari `'e'`**, objek dengan `'x'` **BOLEH** di-drop langsung oleh `DROP INDEX` / `DROP TABLE ... RESTRICT` tanpa blokir, dan **tidak** memblokir `RENAME`.
  3. **Kebijakan Guard Preflight Skrip Migrasi JustTrades (Lebih Ketat dari Kernel `RENAME`):** Baik `reconcile_tokocrypto_table_name.sql` (Section 4) maupun `add_tokocrypto_phase_a_ownership.sql` (Section 2) secara sengaja menerapkan kebijakan *fail-closed* sebelum me-rename **maupun** men-drop `idx_toko_entry_order`: skrip akan menolak eksekusi (`INDEX_RECONCILIATION_FAILED`) apabila pada `idx_toko_entry_order` ditemukan `conindid` constraint, `indisreplident = true`, sembarang edge `INBOUND_TO_TARGET` dengan `deptype IN ('n','a','i','e','P','S')`, atau edge `OUTBOUND_FROM_TARGET` dengan `deptype IN ('i','e','P','S')`, ataupun bila `has_pg_inherits_link = true` pada tabel.
- **Zero-Row Meaning:** Baik `public."Toko_Crypto_Spot"` maupun `public.trades_tokocrypto` tidak ada di skema `public`.
- **Permission Error Meaning:** Akses `pg_depend` / `pg_extension` / `pg_inherits` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk evaluasi terpisah dampak `DROP ... RESTRICT`, dampak `RENAME`, dan guard preflight skrip migrasi JustTrades.

#### `OQ-08A` — Role Existence & Security Attributes (`pg_roles` — Without Sensitive `rolconfig`)
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Memeriksa keberadaan dan atribut keamanan non-sensitif (`oid`, `rolname`, `rolsuper`, `rolcreaterole`, `rolcreatedb`, `rolcanlogin`, `rolinherit`, `rolbypassrls`, `rolconnlimit`) untuk seluruh role runtime Supabase, `tokocrypto_phase_a_writer`, role sesi aktif, owner DB/schema/tabel, dan seluruh role `SUPERUSER`/`CREATEROLE` — **tanpa menampilkan `rolconfig`** (`OQ171-01`).
- **Expected Output Fields:** `role_oid`, `rolname`, `rolsuper`, `rolcreaterole`, `rolcreatedb`, `rolcanlogin`, `rolinherit`, `rolbypassrls`, `rolconnlimit`.
- **Interpretation:**
  - Memverifikasi keberadaan `service_role`, `anon`, dan `authenticated` (prerequisite Section 1 skrip #5).
  - Memverifikasi apakah `tokocrypto_phase_a_writer` belum ada (normal pra-migrasi) atau sudah ada beserta keenam flag-nya (`false` semua).
  - Kolom `rolconfig` sengaja **dihapus** (`OQ171-01`) agar nilai GUC sensitif level role (seperti JWT secret) tidak terekspos.
- **Zero-Row Meaning:** Tidak terjadi pada sesi normal karena `current_user` selalu termasuk dalam klausa `WHERE`.
- **Permission Error Meaning:** Akses `pg_roles` ditolak; atribut role berstatus `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk keberadaan dan atribut keamanan seluruh role relevan.

#### `OQ-08B` — Inbound Role Membership Graph (`granted_role -> member_role`) for Writer & Admin/Owner Roots
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** Query: PG `12–17+` (`to_jsonb(am)` + `rolinherit` fallback); Phase A Contract: PG `16+`
- **Purpose:** Menelusuri secara rekursif arah **`granted_role (am.roleid) -> member_role (am.member)`** — siapa saja yang menjadi anggota langsung (`depth = 1`) maupun transitif (`depth >= 2`) dari setiap seed role (`tokocrypto_phase_a_writer` bila sudah ada, serta `current_user`, `session_user`, dan owner DB/skema/tabel). Menyertakan `m.rolinherit` dan fallback eksplisit untuk PostgreSQL 12–15 di mana `pg16_inherit_option` dan `pg16_set_option` bernilai `NULL` (`A1711-04`, `A1711-05`).
- **Expected Output Fields:** `root_kind`, `root_name`, `depth`, `granted_role`, `member_role`, `member_is_super`, `member_createrole`, `member_canlogin`, `member_rolinherit`, `grantor_role`, `admin_option`, `pg16_inherit_option`, `pg16_set_option`, `effective_edge_inherit`, `effective_edge_can_set_role`, `membership_chain`.
- **Interpretation:**
  - **Arah Graf & Syarat Jalur Aktual (`A1711-04`):** Menelusuri murni arah **`granted_role (am.roleid) -> member_role (am.member)`** (`GRANT <granted_role> TO <member_role>`).
  - **Kesimpulan tentang keanggotaan `tokocrypto_phase_a_writer` WAJIB didasarkan pada jalur keanggotaan aktual (`membership_chain`) yang berakar pada `root_kind = 'WRITER_ROLE'` (`root_name = 'tokocrypto_phase_a_writer'`) di dalam output query ini.**
  - Baris dengan `root_kind = 'ADMIN_OR_OWNER_ROLE'` **HANYA** menunjukkan role mana yang menjadi anggota dari role admin/owner tersebut (`GRANT <admin_or_owner_role> TO <member_role>`). Anggota dari suatu role admin/owner **TIDAK** otomatis menjadi anggota transitif dari `tokocrypto_phase_a_writer` (mis. bila superuser membuat writer role, tidak ada baris `pg_auth_members` yang menghubungkan writer role ke kreator maupun ke owner DB/skema/tabel). Keanggotaan transitif pada writer role hanya terjadi apabila terdapat edge nyata dari `tokocrypto_phase_a_writer` ke role perantara tersebut sehingga muncul langsung di bawah `root_kind = 'WRITER_ROLE'`.
  - **Semantik PostgreSQL 12–15 vs 16+ (`A1711-05`):** Pada PostgreSQL 12–15, kolom `inherit_option` dan `set_option` belum ada di `pg_auth_members`, sehingga ekstraksi JSON `pg16_inherit_option` dan `pg16_set_option` mengembalikan **`NULL`** — **JANGAN PERNAH menafsirkan `NULL` sebagai `false`!** Pada PG 12–15, pewarisan hak ditentukan oleh atribut role anggota `member_rolinherit` (ditampilkan oleh `effective_edge_inherit = COALESCE(pg16_inherit_option, member_rolinherit)`), dan setiap keanggotaan role secara otomatis mengizinkan `SET ROLE` (`effective_edge_can_set_role = COALESCE(pg16_set_option, TRUE)` bernilai `true`). Kontrak keamanan Phase A (`WITH SET FALSE`) sendiri **dibatasi khusus untuk PostgreSQL 16+** (`OQ-01`).
  - Arah sebaliknya (`member_role -> granted_role` milik administrator) tetap terpisah pada **`OQ-08C`**.
- **Zero-Row Meaning:** Spesifik hanya untuk arah `granted_role -> member_role`: membuktikan **HANYA** bahwa (a) `tokocrypto_phase_a_writer` belum ada (periksa `OQ-08A`) atau tidak memiliki member (`am.roleid = writer_oid` kosong), dan (b) tidak ada role lain yang menjadi member dari seed role di `ADMIN_OR_OWNER_ROLE` (`am.roleid = root_oid` kosong). **0 baris pada `OQ-08B` TIDAK membuktikan bahwa `current_user`/`session_user` bukan anggota dari role lain** — periksa `OQ-08C` untuk arah tersebut.
- **Permission Error Meaning:** Akses `pg_auth_members` ditolak; batas keanggotaan berstatus `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif khusus arah `granted_role -> member_role`)**; dipasangkan dengan `OQ-08A` (eksistensi role) dan `OQ-08C` (arah `member_role -> granted_role`).

#### `OQ-08C` — Administrator Outbound Role Memberships (`member_role -> granted_role`) for Migration Feasibility
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** Query: PG `12–17+` (`to_jsonb(am)` + `rolinherit` fallback); Phase A Contract: PG `16+`
- **Purpose:** Menelusuri arah **`member_role (am.member) -> granted_role (am.roleid)`** mulai dari `current_user` dan `session_user` (beserta `member_rolinherit`, `admin_option`, `pg16_inherit_option`, `pg16_set_option`, `effective_edge_inherit`, dan `effective_edge_can_set_role`) untuk mengevaluasi prasyarat keanggotaan & `SET ROLE` pada transfer kepemilikan PostgreSQL (`ALTER TABLE ... OWNER TO tokocrypto_phase_a_writer` / `ALTER FUNCTION ... OWNER TO tokocrypto_phase_a_writer`) secara terpisah namun terpadu dengan `OQ-01`, `OQ-02B`, `OQ-02C`, `OQ-02D`, `OQ-08A`, dan `OQ-09` (`OQ171-04`, `A1711-04`, `A1711-05`, `A1714-01`, `A1718-01`..`04`).
- **Expected Output Fields:** `runner_name`, `depth`, `member_role`, `member_rolinherit`, `granted_role`, `granted_role_is_super`, `granted_role_createrole`, `grantor_role`, `admin_option`, `pg16_inherit_option`, `pg16_set_option`, `effective_edge_inherit`, `effective_edge_can_set_role`, `upward_role_chain`.
- **Interpretation:**
  - **Arah Graf Spesifik (`A1711-04`):** Menelusuri murni arah **`member_role (am.member) -> granted_role (am.roleid)`** untuk `current_user` dan `session_user`.
  - **Semantik PostgreSQL 12–15 vs 16+ (`A1711-05`):** Pada PostgreSQL 12–15, `pg16_inherit_option` dan `pg16_set_option` mengembalikan **`NULL`** karena kolom tersebut belum ada di `pg_auth_members`; **jangan pernah memperlakukan `NULL` sebagai `false`**. Gunakan `effective_edge_inherit = COALESCE(g.pg16_inherit_option, member_r.rolinherit)` dan `effective_edge_can_set_role = COALESCE(g.pg16_set_option, TRUE)`.
  - **Catatan Cakupan Objek Phase A vs Aturan Umum Kernel `ALTER TABLE ... OWNER TO` (`A1718-04`):** Di kernel PostgreSQL, `ALTER TABLE public.<tbl> OWNER TO tokocrypto_phase_a_writer` (`ATExecChangeOwner`) dan `ALTER FUNCTION public.<fn>(...) OWNER TO tokocrypto_phase_a_writer` (`AlterFunctionOwner_internal`) menegakkan **persyaratan kepemilikan, `SET ROLE`, dan `ACL_CREATE` skema yang identik**. *(Catatan kontrak arsitektur JustTrades Phase A: pada `scripts/add_tokocrypto_phase_a_ownership.sql` baris 232–234 & 2554–2555, tabel `public."Toko_Crypto_Spot"` sendiri **dilarang keras** dimiliki oleh `tokocrypto_phase_a_writer` — hanya 4 fungsi RPC `SECURITY DEFINER` mutasi Phase A yang ditransfer ke `tokocrypto_phase_a_writer` — namun seluruh dekomposisi di bawah ini berlaku penuh baik untuk mengaudit `ALTER TABLE ... OWNER TO tokocrypto_phase_a_writer` maupun `ALTER FUNCTION ... OWNER TO tokocrypto_phase_a_writer`.)*
  - **Jalur `SUPERUSER` (Cabang Terpisah — `OQ-01.cur_user_is_super = true`):**
    - Jika `OQ-01.cur_user_is_super = true` (`OQ-02D.role_is_super = true` pada `current_user`), kernel PostgreSQL mengizinkan `ALTER TABLE / FUNCTION ... OWNER TO tokocrypto_phase_a_writer` dan `SET LOCAL ROLE tokocrypto_phase_a_writer` secara langsung tanpa bergantung pada keempat syarat non-superuser di bawah (pembatas operasional non-katalog platform tetap di luar jangkauan `SELECT` katalog).
  - **Empat Prasyarat Independen Non-Superuser (`OQ-01.cur_user_is_super = false`) — Wajib Dipisahkan Tegas (`A1714-01`, `A1718-01`..`04`):**
    1. **Otoritas Eksekutor atas Objek Saat Ini (*Current Object Ownership Authority*):**
       - Untuk `ALTER TABLE`: periksa `OQ-02B.owner_name` pada tabel target (`public."Toko_Crypto_Spot"` / `public.trades_tokocrypto`). Untuk `ALTER FUNCTION`: periksa `OQ-09.owner_name` (atau `current_user` untuk fungsi yang baru dibuat oleh eksekutor dalam transaksi migrasi).
       - Jika `owner_name <> current_user`, periksa di `OQ-08C` apakah ada rantai keluar dari `current_user` ke `granted_role = owner_name` **tanpa menyamakan *inheritance* dengan `SET ROLE`**: eksekusi tanpa `SET ROLE` mensyaratkan `effective_edge_inherit = true` di **setiap** hop, sedangkan rantai dengan `effective_edge_can_set_role = true` (tetapi `effective_edge_inherit = false`) mengharuskan `SET ROLE <owner_name>` eksplisit lebih dulu (yang bila dilakukan, menggeser evaluasi syarat 2–4 ke role `<owner_name>` tersebut). Bila tidak terpenuhi → **`FALSE` / `NOT VERIFIED`**.
    2. **Kemampuan Eksekutor untuk `SET ROLE` ke Pemilik Baru (`tokocrypto_phase_a_writer`):**
       - Pada PostgreSQL 16+, `ALTER TABLE / FUNCTION ... OWNER TO tokocrypto_phase_a_writer` memanggil `check_can_set_role(GetUserId(), newOwnerId)`, yang mewajibkan keanggotaan aktif menuju `tokocrypto_phase_a_writer` dengan **`set_option = true` di setiap hop** (`effective_edge_can_set_role = true`). **DILARANG menyimpulkan kemampuan `SET ROLE` dari `OQ-02D.eff_schema_create_with_grant_option`, `OQ-02C` (`PUBLIC` `CREATE`), kepemilikan objek lama, atau sekadar kemampuan `CREATEROLE` / membuat role baru!**
       - **`Scenario A` (`tokocrypto_phase_a_writer` sudah ada — `OQ-02D` `role_exists = true`):**
         - *Kemampuan `SET ROLE` langsung saat ini:* Terbukti dari katalog **hanya jika** `OQ-08C` menampilkan jalur dari `current_user` ke `granted_role = 'tokocrypto_phase_a_writer'` dengan `effective_edge_can_set_role = true` di setiap edge. *(Catatan keamanan Phase A: pada kondisi istirahat/at-rest kontrak Phase A mewajibkan `set_option = false`, sehingga adanya `set_option = true` saat preflight justru akan memicu `PHASE_A_WRITER_MEMBERSHIP_VIOLATION` di Section 1 skrip #5.)*
         - *Kondisi istirahat Phase A yang valid (`admin_option = true`, `pg16_inherit_option = false`, `pg16_set_option = false` di `OQ-08C`):* Kemampuan `SET ROLE` langsung bernilai **`false`** (`effective_edge_can_set_role = false`). Baris `admin_option = true` hanya membuktikan prasyarat katalog bagi skrip migrasi (Section 1 / Section 10.3) untuk menerbitkan `GRANT tokocrypto_phase_a_writer TO current_user WITH INHERIT TRUE, SET TRUE` sementara di dalam transaksi; keberhasilan aktual DCL sementara tersebut terhadap hook non-katalog tetap **`NOT VERIFIED`** dari `SELECT` semata.
         - *Tidak ada jalur `effective_edge_can_set_role = true` maupun `admin_option = true`:* Non-superuser **tidak** dapat `SET ROLE` → **`FALSE` / `NOT VERIFIED`**.
       - **`Scenario B` (`tokocrypto_phase_a_writer` belum ada — `OQ-02D` `role_exists = false`):**
         - **Jangan pernah mengasumsikan role baru otomatis dapat di-`SET ROLE` hanya karena eksekutor dapat membuat role atau meng-grant privilege kepadanya!** Pada PostgreSQL 16+, eksekusi `CREATE ROLE tokocrypto_phase_a_writer` oleh admin `CREATEROLE` non-superuser dengan `SET LOCAL createrole_self_grant = ''` (sebagaimana dijalankan oleh `scripts/add_tokocrypto_phase_a_ownership.sql` Section 10.1 baris 2525) **hanya** menciptakan baris bootstrap `pg_auth_members` dengan `admin_option = true, inherit_option = false, set_option = false` (`effective_edge_can_set_role = false`).
         - Dalam konteks migrasi yang direncanakan, kemampuan `SET ROLE` ke role baru baru terbentuk setelah dua langkah transaksional berhasil: (i) pembuatan role via `CREATE ROLE` (mensyaratkan prasyarat katalog `OQ-01.supports_pg16_role_options = true` dan `OQ-01.cur_user_createrole = true` atau pewarisan `CREATEROLE` aktif di `OQ-08C`) yang memberi `ADMIN OPTION`, **diikuti oleh** (ii) grant diri sementara `GRANT tokocrypto_phase_a_writer TO <current_user> WITH INHERIT TRUE, SET TRUE` di Section 10.3 sebelum `ALTER ... OWNER TO` dan `SET LOCAL ROLE`, yang kemudian dicabut kembali sebelum `COMMIT`.
         - **Status Pra-Pembuatan Wajib `NOT VERIFIED`:** Karena sebelum `tokocrypto_phase_a_writer` dibuat belum ada baris `pg_auth_members` untuk role tersebut di `OQ-08C` dan query katalog `SELECT` tidak dapat membuktikan ketiadaan pembatas platform (`supautils` / event trigger) atas `CREATE ROLE` maupun `GRANT ... WITH SET TRUE`, maka untuk eksekutor non-superuser kemampuan `SET ROLE` ke `tokocrypto_phase_a_writer` sebelum role dibuat **WAJIB dilaporkan sebagai `NOT VERIFIED`** (atau `FAIL` bila `supports_pg16_role_options = false` / tanpa `CREATEROLE`). Bukti tambahan untuk menutup `NOT VERIFIED`: uji coba transaksional terkontrol pada environment staging PG 16+ yang setara, atau inspeksi ulang `OQ-08A`/`OQ-08B`/`OQ-08C` setelah role dibuat.
    3. **Hak `CREATE` Milik Pemilik Baru (`tokocrypto_phase_a_writer`) pada Skema Objek (`public`):**
       - Kernel PostgreSQL memeriksa `ACL_CREATE` milik **`tokocrypto_phase_a_writer`** (bukan `current_user`!) pada skema `public` **tepat saat `ALTER ... OWNER TO` dieksekusi**:
         - **`Scenario A` (`role_exists = true`):** Periksa eksplisit `OQ-02D` `(object_kind = 'SCHEMA', object_name = 'public', role_name = 'tokocrypto_phase_a_writer')` kolom `eff_schema_create`. Jika `true` (dan tidak dicabut sebelum transfer), syarat 3 terpenuhi; jika `false`, wajib dipenuhi melalui syarat 4.
         - **`Scenario B` & `Scenario C` (`role_exists = false` → `OQ-02D.eff_schema_create IS NULL`):** Nilai `NULL` **bukan `PASS` dan bukan `false`**. Periksa `OQ-02C` apakah `acl_grantee_name = 'PUBLIC'` memegang `acl_privilege_type = 'CREATE'` pada `public`: bila `PUBLIC` memegang `CREATE` **dan tetap dipertahankan saat `ALTER ... OWNER TO` dieksekusi**, role baru memperoleh `CREATE` melalui `PUBLIC` tanpa memerlukan `CREATE WITH GRANT OPTION`; **NAMUN** bila migrasi mencabut `CREATE` dari `PUBLIC` sebelum `ALTER ... OWNER TO` (seperti Section 10.2 skrip #5 sebelum Section 10.3), maka `PUBLIC` `CREATE` tidak lagi berlaku saat transfer dan syarat 4 wajib dipenuhi.
       - **Hak `CREATE` biasa milik eksekutor (`OQ-02D` `role_name = current_user`, `eff_schema_create`) tetap terpisah** (hanya untuk membuat/mengganti objek di `public`, tidak pernah memenuhi syarat pemilik baru).
    4. **Otoritas Grant Eksekutor pada Skema `public` (Apabila `CREATE` Perlu Diberikan kepada Pemilik Baru):**
       - Apabila pada saat `ALTER ... OWNER TO` akan dijalankan pemilik baru belum memegang `CREATE` (termasuk ketika `PUBLIC` tidak memegang `CREATE` di `OQ-02C`, **atau** ketika migrasi mencabut `CREATE` dari `PUBLIC` sebelum `ALTER ... OWNER TO` seperti Section 10.2 → 10.3 skrip #5), eksekutor non-superuser wajib memiliki otoritas grant skema yang memadai, dibuktikan oleh **`OQ-02D.eff_schema_create_with_grant_option = true`** pada baris `(object_kind = 'SCHEMA', object_name = 'public', role_name = current_user)`. Jika tidak terbukti → **`NOT VERIFIED`**.
  - **Prinsip Akhir *Fail-Closed* (`NOT VERIFIED`):** Jangan pernah mengubah privilege `NULL` atau prasyarat yang belum terbukti menjadi `PASS`. Jika satu saja dari syarat 1–4 (bagi non-superuser) berstatus `NOT VERIFIED`, kelayakan akhir migrasi kepemilikan wajib dilaporkan **`NOT VERIFIED`**.
- **Zero-Row Meaning:** Spesifik hanya untuk arah `member_role -> granted_role`: membuktikan bahwa `current_user` dan `session_user` tidak menjadi anggota dari role lain mana pun (`am.member` tidak cocok). Pada kondisi `0` baris dan `cur_user_is_super = false`, kemampuan `SET ROLE` ke `tokocrypto_phase_a_writer` **tidak terbukti (`NOT VERIFIED`)**, dan otoritas kepemilikan hanya ada bila `current_user` sendiri adalah pemilik langsung objek (`OQ-02B`/`OQ-09`). Tidak menyatakan apa pun tentang arah sebaliknya (`OQ-08B`).
- **Permission Error Meaning:** Akses `pg_auth_members` ditolak; catat `NOT VERIFIED`.
- **Conclusiveness:** **Konklusif khusus untuk daftar edge keanggotaan arah `member_role -> granted_role` milik `current_user`/`session_user`; TIDAK konklusif secara mandiri untuk kelayakan penuh migrasi kepemilikan** (wajib digabungkan dengan pemeriksaan independen `OQ-01`, `OQ-02B`, `OQ-02C`, `OQ-02D`, `OQ-08A`, dan `OQ-09`, serta tidak membuktikan ketiadaan pembatas operasional non-katalog).

#### `OQ-09` — Function Inventory, Owners, `SECURITY DEFINER`, `search_path` & Direct/Default Catalog ACL Entries (`proacl` via `aclexplode`)
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Memeriksa seluruh fungsi terkait Phase A (5 RPC + 1 fungsi trigger), Stage 2 OCO (4 RPC), fungsi bernama `*tokocrypto*` / `*toko_spot*`, serta fungsi apa pun milik `tokocrypto_phase_a_writer` beserta owner, `prosecdef`, `search_path` tersanitasi (`OQ171-01`), dan **entri ACL langsung/default katalog** hasil ekspansi `pg_catalog.aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner)))` (`A1711-01`). Hak `EXECUTE` efektif per role dievaluasi secara terpisah pada **`OQ-09B`**.
- **Expected Output Fields:** `schema_name`, `func_oid`, `func_name`, `identity_args`, `return_type`, `owner_oid`, `owner_name`, `is_security_definer`, `search_path_config`, `configured_guc_names`, `proacl_uses_acldefault`, `acl_grantor_name`, `acl_grantee_name`, `acl_privilege_type`, `acl_is_grantable`.
- **Interpretation:**
  - `0` baris membuktikan belum ada fungsi Stage 2 OCO maupun Phase A (termasuk fungsi trigger pra-eksisting `S161-R-01`) di `pg_proc`.
  - **Semantik ACL (`A1711-01`):** `acl_grantee_name` hanya mencerminkan **direct/default ACL entries** pada `pg_proc.proacl` (mis. `'PUBLIC'` muncul bila `proacl_uses_acldefault = true` dan belum di-`REVOKE`). Apabila `service_role` diberi direct `EXECUTE`, setiap role lain yang mewarisi `service_role` (atau memiliki `rolsuper = true`) juga akan memiliki hak `EXECUTE` efektif walaupun namanya tidak tertulis di `proacl`. Oleh karena itu, evaluasi hak `EXECUTE` efektif disediakan terpisah pada **`OQ-09B`**.
- **Zero-Row Meaning:** Konklusif membuktikan tidak ada satu pun fungsi Tokocrypto / Stage 2 / Phase A maupun fungsi milik `tokocrypto_phase_a_writer`.
- **Permission Error Meaning:** Akses `pg_proc` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Konklusif untuk eksistensi fungsi, owner, `SECURITY DEFINER`, `search_path`, dan entri ACL langsung/default (`proacl`); dipasangkan dengan `OQ-09B` untuk hak `EXECUTE` efektif.**

#### `OQ-09B` — Effective Function `EXECUTE` Privileges (`has_function_privilege`) for Scoped Roles
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Mengevaluasi secara read-only **hak `EXECUTE` efektif aktual** (`pg_catalog.has_function_privilege(role_oid, func_oid, 'EXECUTE')`) pada himpunan fungsi target yang sama dengan `OQ-09` untuk role runtime PostgREST, `tokocrypto_phase_a_writer` (bila sudah ada), dan role sesi (`A1711-01`), terpisah jelas dari entri ACL langsung `OQ-09`.
- **Expected Output Fields:** `schema_name`, `func_oid`, `func_name`, `identity_args`, `owner_name`, `is_security_definer`, `role_name`, `role_is_super`, `role_rolinherit`, `eff_fn_execute`.
- **Interpretation:**
  - **Pemisahan Direct ACL vs Effective `EXECUTE` (`A1711-01`):** Menguji apakah masing-masing role terlingkup secara efektif dapat memanggil fungsi target (memperhitungkan grant `PUBLIC`, pewarisan role membership via `rolinherit` / `inherit_option = true`, dan `rolsuper`).
  - Pada kondisi pasca-Phase A yang sehat, `anon` dan `authenticated` harus menunjukkan `eff_fn_execute = false` pada seluruh RPC mutasi Phase A, sementara `service_role` menunjukkan `eff_fn_execute = true`.
- **Zero-Row Meaning:** Jika `OQ-09` juga menghasilkan `0` baris, `0` baris di `OQ-09B` membuktikan secara konklusif bahwa belum ada fungsi target Tokocrypto / Stage 2 / Phase A di katalog.
- **Permission Error Meaning:** Akses `pg_proc` / `pg_roles` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk hak `EXECUTE` efektif tanpa `SET ROLE` bagi seluruh role terlingkup pada fungsi target yang ada.

#### `OQ-10A` — Row-Level Security (`pg_policy`) Inventory on Target Relations
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Menginventarisasi seluruh policy RLS pada `public."Toko_Crypto_Spot"` dan `public.trades_tokocrypto` (menutup blocker `PF-03`).
- **Expected Output Fields:** `table_schema`, `table_oid`, `table_name`, `policy_oid`, `policy_name`, `policy_cmd`, `is_permissive`, `policy_roles`, `using_expression`, `with_check_expression`.
- **Interpretation:**
  - `0` baris berarti tidak ada policy RLS pra-eksisting yang akan memicu `PHASE_A_RLS_POLICY_UNEXPECTED` pada Section 10.2 skrip #5.
- **Zero-Row Meaning:** Konklusif membuktikan tidak ada policy RLS pada `Toko_Crypto_Spot` maupun `trades_tokocrypto`.
- **Permission Error Meaning:** Akses `pg_policy` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk seluruh policy RLS pada tabel target.

#### `OQ-10B` — Trigger & Trigger-Function Security Inventory (`pg_trigger` + `pg_proc` — Sanitized Config & Direct/Default Fn ACLs)
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Menginventarisasi seluruh user trigger non-internal pada `public."Toko_Crypto_Spot"` dan `public.trades_tokocrypto`, termasuk owner fungsi trigger, `prosecdef`, `search_path` tersanitasi (tanpa mendump nilai GUC sensitif lain di `proconfig`, `OQ171-01`), entri ACL langsung/default (`aclexplode`) fungsi trigger, dan `pg_get_triggerdef`.
- **Expected Output Fields:** `table_schema`, `table_oid`, `table_name`, `trigger_oid`, `trigger_name`, `trigger_enabled_mode`, `trigger_fn_schema`, `trigger_fn_oid`, `trigger_fn_name`, `trigger_fn_owner`, `trigger_fn_is_secdef`, `trigger_fn_search_path`, `trigger_fn_guc_names`, `fn_direct_acl_grantee`, `fn_direct_acl_privilege`, `fn_direct_acl_grantable`, `trigger_definition`.
- **Interpretation:**
  - Memeriksa apakah sudah ada user trigger pada tabel target dan apakah konteks eksekusinya (`SECURITY INVOKER` vs `SECURITY DEFINER`) kompatibel ketika RPC Phase A meng-`UPDATE` tabel sebagai `tokocrypto_phase_a_writer`.
  - Kolom `fn_direct_acl_*` menampilkan entri ACL langsung/default pada `proacl` fungsi trigger (`A1711-01`).
- **Zero-Row Meaning:** Konklusif membuktikan tidak ada user trigger non-internal pada kedua relasi target.
- **Permission Error Meaning:** Akses `pg_trigger` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk inventaris user trigger dan metadata keamanan fungsi trigger pada tabel target.

#### `OQ-11` — Default Privilege Templates (`pg_default_acl` Expanded via `aclexplode`) for `public` & Global Scope
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Memeriksa template aturan `ALTER DEFAULT PRIVILEGES` pada skema `public` maupun global (`defaclnamespace = 0`), khususnya pada fungsi (`defaclobjtype = 'f'`), untuk memastikan apakah pembuatan objek baru oleh `target_creator_role` di masa depan akan menyuntikkan entri ACL langsung otomatis di luar `{owner, PUBLIC, anon, authenticated, service_role}`.
- **Expected Output Fields:** `defacl_oid`, `target_creator_role_oid`, `target_creator_role`, `target_schema`, `obj_type_code`, `obj_type_label`, `defacl_grantor_name`, `defacl_grantee_name`, `defacl_privilege_type`, `defacl_is_grantable`.
- **Interpretation:**
  - `pg_default_acl` adalah **template ACL langsung** untuk objek yang baru akan dibuat, bukan hak efektif atas objek yang sudah ada (`A1711-01`).
  - Jika untuk `target_creator_role = current_user` dan `obj_type_code = 'f'` terdapat `defacl_grantee_name` di luar `{target_creator_role, 'PUBLIC', 'anon', 'authenticated', 'service_role'}` (atau `service_role` dengan `defacl_is_grantable = true`), maka pembuatan fungsi di skrip #5 akan memicu `PHASE_A_UNEXPECTED_EXECUTE_GRANT` pada Section 10.4E/F.
- **Zero-Row Meaning:** Tidak ada aturan `ALTER DEFAULT PRIVILEGES` kustom pada skema `public` maupun global.
- **Permission Error Meaning:** Akses `pg_default_acl` dibatasi; catat `NOT VERIFIED`.
- **Conclusiveness:** **Ya (Konklusif)** untuk seluruh template default privileges pada cakupan global dan skema `public`.

#### `OQ-12A` — Migration History Table Discovery, Privilege Check & Column/Type Schema Gate (`A1711-02`)
- **Conditional Execution:** `NO (Unconditional)`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+
- **Purpose:** Memeriksa di `pg_class` + `pg_attribute` apakah `supabase_migrations.schema_migrations` (atau tabel pelacak migrasi lain) ada, apakah `current_user` memiliki hak efektif `USAGE` & `SELECT`, serta memvalidasi **nama dan tipe data aktual** kolom `version` dan `name` (`version_col_type`, `version_base_type`, `name_col_type`, `name_base_type`, `oq_12b_schema_type_compatible`, `oq_12b_gate_passed`) sebagai gerbang eksekusi ketat untuk `OQ-12B` (`OQ171-02`, `A1711-02`).
- **Expected Output Fields:** `schema_name`, `rel_oid`, `table_name`, `relkind`, `owner_name`, `can_use_schema`, `can_select_table`, `version_col_type`, `version_base_type`, `name_col_type`, `name_base_type`, `confirmed_columns`, `oq_12b_schema_type_compatible`, `oq_12b_gate_passed`.
- **Interpretation:**
  - **Gerbang Skema & Tipe untuk `OQ-12B` (`A1711-02`, `A1713-01`):** Karena `OQ-12B` menjalankan operasi string/regex `sm.version ~ '^[0-9]+$'`, `pg_catalog.ltrim(sm.version, '0')`, dan `pg_catalog.length(...)` serta memproyeksikan `sm.name`, operator **HANYA BOLEH** mengeksekusi `OQ-12B` apabila `OQ-12A` mengembalikan baris `schema_name = 'supabase_migrations'` dan `table_name = 'schema_migrations'` dengan **`oq_12b_gate_passed = true`** (yakni `can_use_schema = true`, `can_select_table = true`, `version_base_type IN ('text', 'character varying')`, dan `name_base_type IN ('text', 'character varying')`).
  - **Aturan Skip Eksak:**
    1. Jika baris `supabase_migrations.schema_migrations` **tidak ada** di output `OQ-12A`: lewati `OQ-12B` dan catat **`SKIPPED_TABLE_ABSENT`**.
    2. Jika `OQ-12A` mengalami error (sehingga tipe kolom tidak dapat dipastikan), **ATAU** baris `supabase_migrations.schema_migrations` ada tetapi `oq_12b_schema_type_compatible = false` (kolom `version` atau `name` tidak ada, atau `version_base_type` / `name_base_type` bukan `'text'` / `'character varying'`, mis. `bigint`): **JANGAN memodifikasi dan JANGAN menjalankan `OQ-12B`**; catat **`SKIPPED_SCHEMA_MISMATCH`**.
    3. Jika `oq_12b_schema_type_compatible = true` tetapi `can_use_schema = false` atau `can_select_table = false`: lewati `OQ-12B` dan catat **`SKIPPED_NO_PRIVILEGE`**.
- **Zero-Row Meaning:** Konklusif membuktikan tidak ada tabel histori migrasi (`supabase_migrations.schema_migrations` tidak ada); lewati `OQ-12B` dengan **`SKIPPED_TABLE_ABSENT`**.
- **Permission Error Meaning:** Akses `pg_class` / `pg_attribute` dibatasi sehingga skema/tipe kolom tidak dapat dipastikan; catat `OQ-12A = ERROR` dan lewati `OQ-12B` dengan **`SKIPPED_SCHEMA_MISMATCH`**.
- **Conclusiveness:** **Ya (Konklusif)** untuk eksistensi, izin baca efektif, dan kompatibilitas tipe kolom `version` & `name` sebelum `OQ-12B`.

#### `OQ-12B` — CONDITIONAL — Chronological Read of `supabase_migrations.schema_migrations` by Overflow-Free Digit-String Order (`A1713-01`)
- **Conditional Execution:** `YES — execute ONLY when OQ-12A returns row supabase_migrations.schema_migrations with oq_12b_gate_passed = true (can_use_schema = true, can_select_table = true, version_base_type IN ('text','character varying'), name_base_type IN ('text','character varying'))`
- **PostgreSQL Compatibility:** PostgreSQL 12–17+ (Conditional on `OQ-12A` `oq_12b_gate_passed = true`)
- **Purpose:** Membaca hingga 100 catatan migrasi dari `supabase_migrations.schema_migrations` menggunakan pengurutan bilangan bulat non-negatif berbasis panjang string ternormalisasi tanpa `::NUMERIC` cast (sehingga bebas batas 131.072 digit `NUMERIC` maupun pemotongan lebar tetap `lpad`), menangani aman string nol (`'0'`, `'00'`), menempatkan versi non-digit dan `NULL` setelah versi murni digit, mempertahankan `LIMIT 100`, serta hanya memilih `version` dan `name` tanpa mengekspos `statements` (`OQ171-02`, `A1711-02`, `A1712-02`, `A1713-01`).
- **Expected Output Fields:** `version`, `name` (`statements` sengaja dikecualikan).
- **Interpretation:**
  - Dieksekusi **hanya** setelah `OQ-12A` membuktikan `oq_12b_gate_passed = true` (`version_base_type` dan `name_base_type` masing-masing `'text'` atau `'character varying'`).
  - **Pengurutan Numerik Tanpa `NUMERIC` Cast & Tanpa Truncation (`A1713-01`):**
    1. **Partisi Kelas Baris:** Kunci pertama `CASE WHEN v.is_digit_only THEN 0 WHEN sm.version IS NOT NULL THEN 1 ELSE 2 END ASC` menempatkan seluruh string murni digit (`0`) di urutan teratas, diikuti string non-digit non-`NULL` (`1`), dan `NULL` paling akhir (`2`).
    2. **String Murni Digit (`sm.version ~ '^[0-9]+$'`):** Dinormalisasi melalui `COALESCE(NULLIF(pg_catalog.ltrim(sm.version, '0'), ''), '0')` tanpa pemotongan lebar tetap dan tanpa cast ke `NUMERIC` (bebas batas 131.072 digit `NUMERIC` dan bebas overflow `BIGINT`), lalu diurutkan berdasarkan: (a) panjang string tanpa leading zero `pg_catalog.length(v.norm_digits) DESC`, (b) nilai digit ternormalisasi `v.norm_digits COLLATE "C" DESC`, dan (c) string asli `sm.version COLLATE "C" DESC` sebagai pemecah seri deterministik (mis. `'10'` di atas `'0010'`).
    3. **String Seluruh-Nol (`'0'`, `'00'`, `'000'`):** `ltrim(..., '0')` menghasilkan `''`, diubah oleh `NULLIF(..., '')` dan `COALESCE(..., '0')` menjadi kanonik `'0'` berpanjang `1`, sehingga terurut tepat di bawah `'1'`/`'01'` dan dipecah secara deterministik oleh kunci ketiga (`'000'` > `'00'` > `'0'`).
    4. **String Non-Digit & `NULL`:** Seluruh versi non-digit berada di kelas `1` (setelah seluruh versi murni digit) dan diurutkan leksikografis menurun (`sm.version COLLATE "C" DESC NULLS LAST`); nilai `NULL` berada paling akhir di kelas `2`.
    5. **Keterbatasan Kronologi Format Campuran (*Mixed-Format Chronology Limitation*):** Apabila tabel riwayat migrasi mencampur versi murni digit (mis. `'20260101000000'`) dengan versi alfanumerik (mis. `'20261126_hotfix'` atau `'v2'`) tanpa kolom timestamp terpisah, pengurutan ini secara deterministik menempatkan semua versi murni digit sebelum semua versi non-digit (dan bila terdapat `>= 100` baris murni digit, `LIMIT 100` hanya mengembalikan 100 versi digit terbesar tanpa menampilkan baris non-digit), karena urutan waktu lintas-skema penamaan tidak dapat disimpulkan dari kolom `version` saja.
  - Catatan tambahan: DDL manual yang pernah dijalankan langsung di SQL Editor di luar Supabase CLI tidak tercatat di tabel ini.
- **Zero-Row Meaning:** Tabel `supabase_migrations.schema_migrations` ada dan lolos gate tipe/izin, tetapi kosong (`0` migrasi CLI tercatat).
- **Permission Error Meaning:** Role sesi kehilangan atau tidak memiliki izin `USAGE`/`SELECT` saat eksekusi; catat `ERROR` (`NOT VERIFIED`).
- **Conclusiveness:** **Konklusif untuk riwayat migrasi Supabase CLI (bila gate `OQ-12A` terpenuhi); parsial untuk riwayat DDL manual di luar CLI.**

---

## 4. POSTGRESQL COMPATIBILITY NOTES

### 4.1 Two-Tier Compatibility Boundary: Diagnostic SQL Pack vs Phase A Security Contract

| Compatibility Layer | Supported PostgreSQL Versions | Rationale & Enforcement |
|---|---|---|
| **Tier 1 — Operator Diagnostic SQL Pack (`OQ-01` .. `OQ-12B`)** | **PostgreSQL `12` – `17+`** | Every query uses standard SQL constructs (`COALESCE`, `NULLIF`, `CASE`, `COLLATE "C"`), catalog tables, and `pg_catalog` functions (including `has_schema_privilege(..., 'CREATE WITH GRANT OPTION')`) supported across PostgreSQL 12 through 17+. `OQ-12B` additionally enforces a runtime column-and-type gate via `OQ-12A`. |
| **Tier 2 — Phase A Ownership & Security Migration (`scripts/add_tokocrypto_phase_a_ownership.sql`)** | **PostgreSQL `16+` ONLY (`server_version_num >= 160000`, verified on `PG 17.11`)** | Phase A security isolation relies on PostgreSQL 16+ per-grant `WITH ADMIN TRUE, INHERIT FALSE, SET FALSE` (`pg_auth_members.inherit_option = false` and `set_option = false`), `check_can_set_role` enforcement on `ALTER ... OWNER TO`, and `createrole_self_grant` control. **Phase A security interpretation is explicitly limited to PostgreSQL 16+.** |

> [!IMPORTANT]
> **Hard Version Gate on `OQ-01`:** If `OQ-01` reports `server_version_num < 160000` (`supports_pg16_role_options = false`), Phase A migration (`scripts/add_tokocrypto_phase_a_ownership.sql`) is **BLOCKED / INCOMPATIBLE**.

### 4.2 Key Catalog & Privilege Mechanics (`PG 12–17+`)

1. **`CREATE ROLE`, `createrole_self_grant`, and `check_can_set_role` on PostgreSQL 16+ (`OQ-01`, `OQ-08C`):** On PostgreSQL 16+, `ALTER TABLE / FUNCTION ... OWNER TO new_owner` checks `check_can_set_role(GetUserId(), newOwnerId)` (`set_option = true` required on every membership hop), and `CREATE ROLE` by a non-superuser `CREATEROLE` role with `createrole_self_grant = ''` grants only `ADMIN OPTION` (`inherit_option = false, set_option = false`). Neither role creation nor `CREATE WITH GRANT OPTION` on schema `public` confers `SET ROLE` capability.
2. **`PUBLIC` `CREATE` vs `has_schema_privilege(..., 'CREATE WITH GRANT OPTION')` (`OQ-02C`, `OQ-02D`):** `PUBLIC` (`0::OID`) `CREATE` grants apply to all current and future roles (unless revoked prior to `ALTER ... OWNER TO`), whereas `'CREATE WITH GRANT OPTION'` in `OQ-02D` specifically measures whether `current_user` holds authority to grant/revoke `CREATE` on schema `public`.
3. **Unqualified `COALESCE(...)` & PG 12–15 `NULL` Fallback (`OQ-08B`, `OQ-08C`, `A1711-05`, `A1712-01`):** On PostgreSQL 12–15, `pg16_inherit_option` and `pg16_set_option` are `NULL` (**never** interpreted as `false`), with explicit fallback via `effective_edge_inherit` and `effective_edge_can_set_role`.
4. **Cast-Free Digit-String Ordering (`OQ-12B`, `A1713-01`) & Catalog+OID Dependency Classification (`OQ-07`, `A1713-02`, `A1714-02`):** Preserved 100% unchanged.

---

## 5. OPERATOR EXECUTION GATES & SAFETY INSTRUCTIONS

### Gate 1 — Mandatory Independent Supabase Project Identity Gate (`OQ171-05`)
- Before running any SQL statement, inspect the browser URL (`https://supabase.com/dashboard/project/<project-ref>/sql/...`) and top-left Dashboard project selector.
- Confirm `<project-ref>` matches the JustTrades production project (`gctv...rybp` verified in Stage 1.7 — **do NOT** paste the unmasked project ref, full URL, or any credential into the result document).
- `OQ-01.current_db` (`'postgres'`) **does NOT** establish project identity. **If project identity is ambiguous or mismatched, STOP immediately and run zero queries.**

### Gate 2 — Default Session & Read-Only Single-Statement Gate
- Do **NOT** execute `SET ROLE`, `RESET ROLE`, `BEGIN`, `COMMIT`, `GRANT`, `REVOKE`, DDL, DML, or any RPC.
- Do **NOT** execute any migration script from `scripts/` (preserving P0 invariant **`PF-01`**: **DO NOT** run `scripts/migrate_trades_tokocrypto.sql` against Production without resolving the table-name conflict first).
- Paste and run **one query at a time** in a clean SQL Editor tab after visually confirming the text contains only one `SELECT` or `WITH ... SELECT` statement.

### Gate 3 — Early Target Alignment Gate (`OQ-01` & `OQ-02A`)
- Execute `OQ-01` and `OQ-02A` first.
- Verify `OQ-02A.canon_table_exists = true` agrees with the verified Dashboard production project identity before continuing to `OQ-02B` .. `OQ-12A`. If `canon_table_exists = false`, **STOP** immediately.

### Gate 4 — Conditional Schema & Column-Type Gate for `OQ-12B` (`A1711-02` / `A1713-01`)
- Inspect `OQ-12A` before touching `OQ-12B`. Execute `OQ-12B` **as written** **ONLY IF** `OQ-12A` returns `schema_name = 'supabase_migrations'`, `table_name = 'schema_migrations'` with `can_use_schema = true`, `can_select_table = true`, `version_base_type IN ('text', 'character varying')`, `name_base_type IN ('text', 'character varying')`, and `oq_12b_gate_passed = true`.
- Otherwise skip `OQ-12B` and record `SKIPPED_TABLE_ABSENT`, `SKIPPED_NO_PRIVILEGE`, or `SKIPPED_SCHEMA_MISMATCH`.

### Gate 5 — Error Handling, Fail-Closed `NOT VERIFIED` Rule & Secret Redaction Gate
- Never treat `NULL` privileges (`role_exists = false` in `OQ-02D`), missing catalog rows, or permission errors as `PASS`; classify any unproven prerequisite as **`NOT VERIFIED`** and never attempt `GRANT` or privilege changes.
- Never include passwords, JWTs, API keys, service keys, connection strings, or unmasked project URLs in captured output.

---

## 6. UPDATED RESULT-CAPTURE TEMPLATE (`OQ-01` THROUGH `OQ-12B`)

````markdown
# STAGE 1.7.1.8 — OPERATOR CATALOG QUERY RESULTS
- Execution Timestamp (UTC / WIB):
- Gate 1 — Dashboard Project Selector & Masked Ref Independently Verified (`gctv...rybp`, NO full secret/URL pasted): YES / NO
- Gate 2 — Executed Strictly Read-Only Single SELECT Statements in Default Session (No SET ROLE / No DDL / No DML): YES / NO
- Gate 3 — Dashboard Identity Agrees with OQ-02A (`canon_table_exists = true`): YES / NO
- Gate 4 — OQ-12A `oq_12b_gate_passed` Value (`true` / `false` / `NO_ROW` / `ERROR`):

## OQ-01
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-02A
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-02B
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-02C
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-02D
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-03
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-04
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-05
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-06
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-07
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-08A
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-08B
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-08C
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-09
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-09B
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-10A
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-10B
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-11
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-12A
- Status: OK / ZERO_ROWS / ERROR
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

## OQ-12B
- OQ-12A Gate Check (`version_base_type` & `name_base_type` in `{'text','character varying'}` and `oq_12b_gate_passed = true`): PASSED / SKIPPED_TABLE_ABSENT / SKIPPED_NO_PRIVILEGE / SKIPPED_SCHEMA_MISMATCH
- Status: OK / ZERO_ROWS / ERROR / SKIPPED_TABLE_ABSENT / SKIPPED_NO_PRIVILEGE / SKIPPED_SCHEMA_MISMATCH
- Row Count:
- Raw Result (JSON / Table):
```json
[]
```

````

---

## 7. EXPLICIT REMAINING LIMITATIONS & UNCERTAINTIES

1. **No Actual PostgreSQL Execution Performed:** All 20 queries underwent static statement-shape validation and manual SQL syntax/semantic inspection only; zero queries were executed against Supabase Production or any local database. Production catalog items (`PF-02`, `PF-03`) remain `NOT VERIFIED` until operator execution.
2. **Pre-Creation `SET ROLE` Feasibility Remains `NOT VERIFIED` for Non-Superusers (`Scenario B`):** When `tokocrypto_phase_a_writer` does not yet exist (`OQ-02D` `role_exists = false`), its privilege columns are legitimately `NULL` (never `PASS`), and on PostgreSQL 16+ `CREATE ROLE` with `createrole_self_grant = ''` grants only `ADMIN OPTION` with `set_option = false`. Neither `CREATEROLE` nor `eff_schema_create_with_grant_option` proves that the planned transient `GRANT tokocrypto_phase_a_writer TO <executor> WITH INHERIT TRUE, SET TRUE` and `SET LOCAL ROLE` will succeed free of platform hooks; thus pre-creation non-superuser `SET ROLE` feasibility **must remain `NOT VERIFIED`** until role creation or staging rehearsal.
3. **`PUBLIC` `CREATE` Revocation Ordering During Migration (`Scenario C`):** `OQ-02C` proves whether `PUBLIC` currently holds `CREATE` on schema `public`, which applies to a newly created role **only while `PUBLIC` retains `CREATE`**. Because `scripts/add_tokocrypto_phase_a_ownership.sql` Section 10.2 revokes `CREATE ON SCHEMA public FROM PUBLIC` **before** Section 10.3 executes `ALTER FUNCTION ... OWNER TO tokocrypto_phase_a_writer`, a non-superuser executor running that script still requires `OQ-02D.eff_schema_create_with_grant_option = true`.
4. **Non-Catalog Operational Restrictions & Visual Project Gate (`OQ171-05`):** Managed platform hooks (`supautils`), database-wide event triggers (`pg_event_trigger`), SQL Editor session wrappers, runtime lock contention, and Supabase project-ref identity (`gctv...rybp`) cannot be established by catalog `SELECT` queries alone.

---

## 8. FINAL VERDICT & EXPLICIT SAFETY CONFIRMATIONS

**FINAL VERDICT:** `READY FOR INDEPENDENT MANUAL REVIEW`

*(This verdict prepares the audited operator SQL pack for independent manual review only; it does NOT declare Production migration readiness, and all unproven prerequisites remain strictly `NOT VERIFIED`.)*

### Explicit Safety & Scope Confirmations
- **Baseline `reports/stage_1_7_1_6_operator_catalog_queries.md` was NOT modified (`SHA-256: ebbc2ad5369d79c508ad53febc70a8ea7957d89970b92daed447af86b700da96`).**
- **All 20 SQL statements (`OQ-01` through `OQ-12B`) remain 100% byte-for-byte identical to Stage 1.7.1.6 (`0` SQL statements changed).**
- **No database access occurred (zero connections to Supabase Production or any local/remote database).**
- **No SQL execution or migration execution occurred.**
- **No live Tokocrypto or Binance API calls occurred.**
- **No Python source code, migration SQL files, tests, environment variables, or credentials were modified.**
- **No deployment, service restart, commit, push, merge, or branch change occurred.**
