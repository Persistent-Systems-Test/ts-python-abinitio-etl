# Analysis Notes

Assumptions, limitations, and open questions from the Ab Initio lineage analysis.

---

## Methodology

- **Code-only analysis:** All lineage was derived from source code (`.py`, `.ksh`, `.dml`, `.pset`) without access to runtime systems, Ab Initio GDE metadata exports, or production data.
- **Tracing approach:** Data flow was traced from orchestration scripts (`run_daily_orders.ksh`, `run_customer_cdc.ksh`) through referenced graphs and PSETs, mapped to DML record layouts, and correlated with sample data.
- **CDC logic:** The `CDCProcessor` class in `graphs/cdc_processor.py` was used as the canonical CDC implementation -- MD5 hash of non-key columns, key-based comparison yielding INSERT/UPDATE/DELETE classification.

---

## Assumptions

1. **Graph files (.mp) follow the Python simulation:**
   The actual Ab Initio `.mp` graph files are not in this repository. The Python classes (`ParallelLoader`, `CDCProcessor`) are documented as simulations of the Ab Initio components for CI/CD testing. We assume the production graphs implement equivalent logic (partition-based parallelism, hash-based CDC).

2. **PSET files represent canonical configuration:**
   Only `dev`-level PSETs are committed. Production/UAT values likely differ for `SOURCE_PATH`, `TARGET_TABLE`, `PARTITION_COUNT`, etc. Lineage structure (columns, transformations) is assumed consistent across environments.

3. **DML files map to source/target schemas:**
   DML files are treated as the canonical record layout for both source reads and target writes. In Ab Initio, separate DMLs may exist for input vs output of a component; here we assume a single DML per entity.

4. **Sample data represents source format:**
   `data/sample/*.dat` files are treated as representative of the source data format. Schema discrepancies with DML files (see below) are flagged.

5. **Customer CDC hash uses concatenation:**
   The `_row_hash` method joins column values with `||` separator before MD5. Any source column in `HASH_COLUMNS` that is NULL, renamed, or removed will change the hash output.

6. **Void fields are structural padding:**
   `void` fields in `account_status.dml` are treated as filler/skip fields with no semantic meaning. They affect byte-offset parsing in fixed-width formats but carry no business data.

---

## Limitations

1. **Missing production graph definitions:**
   The `.mp` files referenced in shell scripts (`extract_orders.mp`, `cdc_orders.mp`, `load_staging_orders.mp`, `prod_rollover_orders.mp`, `snapshot_customer.mp`, `cdc_detect_customer.mp`, `apply_customer_changes.mp`, `audit_customer_changes.mp`) are not present in this repository. Lineage for these stages is inferred from PSET parameters, DML schemas, and the Python simulation code.

2. **Incomplete PSET coverage:**
   Only 3 of the ~10+ PSETs referenced in scripts are committed:
   - `orders_pipeline.pset` (committed)
   - `orders_staging.pset` (committed)
   - `customer_cdc.pset` (committed)
   - `orders_extract.pset` (referenced, not committed)
   - `orders_cdc.pset` (referenced, not committed)
   - `orders_prod.pset` (referenced, not committed)
   - `customer_snapshot.pset` (referenced, not committed)
   - `customer_apply.pset` (referenced, not committed)
   - `customer_audit.pset` (referenced, not committed)

3. **Schema mismatch — orders:**
   `data/sample/orders.dat` has 7 pipe-delimited columns (order_id, customer_id, order_date, status, item_count, total_amount, currency) while `dml/order_items.dml` defines 5 comma-delimited columns (order_id, item_count, item_names[], item_quantities[], order_status). This suggests either:
   - A separate extract DML exists (not committed), or
   - The sample data represents a pre-transform layout and `order_items.dml` is the post-transform schema.

4. **`status` column in customer CDC:**
   The PSET `HASH_COLUMNS` includes `status` but no committed DML file for customer records defines a `status` field. The sample data (`customers.dat`) shows a trailing status value (ACTIVE/INACTIVE/PENDING). This is flagged as an unresolved dependency.

5. **No explicit lookup or reference data:**
   The codebase does not include lookup tables, reference data files, or cross-reference mappings. If production graphs use lookup components (e.g., merchant code → category mapping), these are not captured.

6. **Audit table schema unspecified:**
   `AUDIT.CUSTOMER_CHANGES` is referenced in the PSET but no DML or DDL defines its column layout. The audit schema is inferred from typical CDC audit patterns (change_type, timestamp, key, before_value, after_value).

7. **Transaction and account pipelines:**
   `transaction_detail.dml`, `account_balance.dml`, `account_status.dml`, and `packed_account.dml` have no orchestration scripts or graph references in this repo. Their lineage is documented at the schema level only.

---

## Open Questions

| # | Question | Impact |
|---|---|---|
| 1 | Where are the actual `.mp` graph files stored? Are they in a separate Ab Initio GDE project repo? | Cannot verify transform logic without them. |
| 2 | What is the extract DML for orders? The sample data doesn't match `order_items.dml`. | Column lineage for orders may be incomplete. |
| 3 | Does the `status` field exist in the source customer table? | CDC hash accuracy depends on this. |
| 4 | What is the exact schema of `AUDIT.CUSTOMER_CHANGES`? | Cannot provide column-level lineage for audit target. |
| 5 | Are there additional pipelines for `transaction_detail`, `account_balance`, `account_status`, and `packed_account`? | These schemas have no pipeline but may have consumers in other repos. |
| 6 | What environment-specific PSET overrides exist for UAT/Prod? | Connection strings, paths, and partition counts may differ. |
| 7 | Are there any lookup components (join with reference files) in the production graphs? | Untraced dependencies would affect impact analysis. |
| 8 | Is `prod_rollover_orders.mp` a simple table swap or does it apply additional transforms? | Production target schema may differ from staging. |

---

## Unresolved External Dependencies

| Dependency | Referenced By | Type |
|---|---|---|
| `air sandbox run` / `air_run` binary | All `.ksh` scripts, `parallel_loader.py` | Ab Initio runtime executable |
| Oracle connection `ORACLE_PROD` | `setenv.ksh` | Source database |
| Teradata connection `TERADATA_DW` | `setenv.ksh` | Target database |
| Oracle connection `ORACLE_STG` | `setenv.ksh` | Staging database |
| AutoSys job definitions | Script comments | External scheduler |
| Directories under `/data/` | PSETs, scripts | Filesystem (likely shared NFS) |
| `common_address.dml` include path | `customer_address.dml` | Relative file include |

---

## Confidence Levels

| Artifact | Confidence | Reason |
|---|---|---|
| Orders pipeline graph-level flow | **High** | Shell script explicitly sequences 4 phases with named graphs and PSETs. |
| Customer CDC graph-level flow | **High** | Shell script explicitly sequences 4 steps. |
| Orders column lineage | **Medium** | DML defines target schema; source schema inferred from sample data (mismatch noted). |
| Customer column lineage | **High** | DML + PSET hash columns + CDC logic provide clear mapping. |
| Impact analysis (key columns) | **High** | Structural dependencies (array sizing, CDC keys) are deterministic. |
| Impact analysis (non-key columns) | **Medium** | Depends on assumptions about hash behavior and target schema. |
| Transaction/account lineage | **Low** | Schema-only; no pipeline code to trace actual flow. |
