# Ab Initio Migration Assessment

Comprehensive migration assessment of the `ts-python-abinitio-etl` legacy Ab Initio estate, targeting Databricks (PySpark / Delta Lake / Unity Catalog). Derived from static analysis of `scripts/`, `psets/`, `graphs/`, `dml/`, `utils/`, `monitoring/`, `deployment/`, and `data/sample/`.

---

## 1. Artifact Inventory

### 1.1 Environment & Orchestration (KornShell)

| Artifact | Role | Migration Target |
|---|---|---|
| `scripts/setenv.ksh` | Global env: paths (`AI_PROJECT_DIR`, `AI_DATA_DIR`, `AI_STAGING_DIR`, `AI_ARCHIVE_DIR`), DB connections (`AI_SOURCE_DB=ORACLE_PROD`, `AI_TARGET_DB=TERADATA_DW`, `AI_STAGING_DB=ORACLE_STG`), partitioning defaults (4/16), error policy (`AI_MAX_ERRORS=100`, `AI_ERROR_ACTION=ABORT`), checkpointing (`AI_CHECKPOINT_ENABLED=true`) | Databricks cluster/job config, Unity Catalog external locations, workflow-level retry policy |
| `scripts/run_daily_orders.ksh` | 4-phase daily orders batch (AutoSys `JOB_DAILY_ORDERS_LOAD`) | Databricks Workflow with 4 sequential tasks |
| `scripts/run_customer_cdc.ksh` | 4-step customer CDC, every 4 hours (AutoSys `JOB_CUSTOMER_CDC`) | Databricks Workflow (scheduled) or DLT/Auto Loader + MERGE |

### 1.2 Graphs (referenced `.mp` files — **not committed**; logic inferred from Python simulations)

| Graph | Pipeline | Python analog |
|---|---|---|
| `extract_orders.mp` | Orders Phase 1 | — |
| `cdc_orders.mp` | Orders Phase 2 | `graphs/cdc_processor.py` |
| `load_staging_orders.mp` | Orders Phase 3 | — |
| `prod_rollover_orders.mp` | Orders Phase 4 | — |
| `snapshot_customer.mp` | Customer Step 1 | — |
| `cdc_detect_customer.mp` | Customer Step 2 | `graphs/cdc_processor.py` |
| `apply_customer_changes.mp` | Customer Step 3 | — |
| `audit_customer_changes.mp` | Customer Step 4 | — |

Supporting Python:

| File | Role |
|---|---|
| `graphs/parallel_loader.py` | `PartitionManager` + `ParallelLoader`: simulates `m_partition` — threads run `air_run -g <graph> -pset <pset> -partition=N -start_record/-end_record` |
| `graphs/cdc_processor.py` | `CDCProcessor`: MD5 row-hash compare-by-key → INSERT/UPDATE/DELETE (Ab Initio "Compare Records by Key") |
| `psets/pset_manager.py` | PSET load/parse/render/diff with env fallback (`{env}/{name}.pset` → `{name}.pset`) and `$VAR` expansion |
| `utils/dml_parser.py` | Regex DML → SQL `CREATE TABLE` (Snowflake dialect); **does not handle** delimited types, nested records, arrays, packed decimals |
| `monitoring/job_monitor.py`, `monitoring/sla_tracker.py` | AutoSys REST polling, Slack alerts, 90-day SLA state |
| `deployment/deploy_manager.py`, `deployment/change_validator.py` | ServiceNow CR gating + UrbanCode deploy; pre-deploy checks |

### 1.3 PSETs

Committed: `orders_pipeline.pset`, `orders_staging.pset`, `customer_cdc.pset`.
Referenced by scripts but **not committed**: `orders_extract.pset`, `orders_cdc.pset`, `orders_prod.pset`, `customer_snapshot.pset`, `customer_apply.pset`, `customer_audit.pset` (6 gaps).

### 1.4 DML Record Formats

8 files (see §3): `customer.dml`, `customer_address.dml`, `common_address.dml`, `order_items.dml`, `transaction_detail.dml`, `account_balance.dml`, `account_status.dml`, `packed_account.dml`.

### 1.5 Sample Data

| File | Format | Notes |
|---|---|---|
| `data/sample/customers.dat` | 9 comma-delimited cols (id, first, last, email, street, city, state, zip, status) | Superset of `customer.dml` (4 cols); matches `customer_address.dml` + status |
| `data/sample/orders.dat` | 7 pipe-delimited cols | **Mismatch** with `order_items.dml` (5 comma-delimited cols, variable arrays) |
| `data/sample/transactions.dat` | Pipe-delimited flattened | Matches `transaction_detail.dml` structure, but different delimiter |

---

## 2. Pipelines & Data Lineage

### 2.1 Daily Orders Pipeline (`run_daily_orders.ksh`)

Trigger: AutoSys `JOB_DAILY_ORDERS_LOAD`, daily. Param: `BATCH_DATE=$(date +%Y-%m-%d)`. Phase 1 checks `$RC` and aborts on failure; **Phases 2–4 do not check return codes explicitly** (relies on `set -e`, which `tee` pipelines can mask — a latent reliability defect).

```
Oracle ORDER_SYSTEM
   │
   ▼ Phase 1: extract_orders.mp        (orders_extract.pset†)
/data/dev/raw/orders (flat file)
   │
   ▼ Phase 2: cdc_orders.mp            (orders_cdc.pset†, -partition 4)   [hash CDC vs prev snapshot]
/data/cdc/orders/delta
   │
   ▼ Phase 3: load_staging_orders.mp   (orders_staging.pset, LOAD_MODE=MERGE, DML=order_items.dml)
STAGING.ORDERS (Teradata)      rejects → /data/rejects/orders
   │
   ▼ Phase 4: prod_rollover_orders.mp  (orders_prod.pset†)
Production ORDERS (Teradata DW)                       († = PSET not committed)
```

| # | Graph | Reads | Writes | DML | Constructs |
|---|---|---|---|---|---|
| 1 | `extract_orders.mp` | Oracle `ORDER_SYSTEM` | `/data/dev/raw/orders` | extract DML not committed (sample: 7 pipe-delim cols) | DB unload, reformat |
| 2 | `cdc_orders.mp` | current extract + previous snapshot | `/data/cdc/orders/delta` | `order_items.dml` (assumed) | partition-by-key (4), CDC compare-by-key, rollup |
| 3 | `load_staging_orders.mp` | `/data/cdc/orders/delta` | `STAGING.ORDERS`; rejects file | `order_items.dml` | reformat, MERGE load, reject handling |
| 4 | `prod_rollover_orders.mp` | `STAGING.ORDERS` | prod table | — | staging→prod rollover/swap |

### 2.2 Customer CDC Pipeline (`run_customer_cdc.ksh`)

Trigger: AutoSys `JOB_CUSTOMER_CDC`, every 4 hours. Param: `RUN_TIMESTAMP`. No per-step RC checks (relies solely on `set -e`).

```
Oracle customer source
   │
   ▼ Step 1: snapshot_customer.mp        (customer_snapshot.pset†)
/data/snapshots/customer/current
   │           + /data/snapshots/customer/previous
   ▼ Step 2: cdc_detect_customer.mp      (customer_cdc.pset, -partition 8)
/data/cdc/customer   [MD5 hash over customer_id,name,address,phone,email,status; key = customer_id]
   │
   ▼ Step 3: apply_customer_changes.mp   (customer_apply.pset†)
STAGING.CUSTOMER_MASTER
   │
   ▼ Step 4: audit_customer_changes.mp   (customer_audit.pset†)
AUDIT.CUSTOMER_CHANGES   (90-day retention)
```

| # | Graph | Reads | Writes | DML | Constructs |
|---|---|---|---|---|---|
| 1 | `snapshot_customer.mp` | Oracle customer tables; `/data/raw/customer` | `/data/snapshots/customer/current` | `customer.dml` / `customer_address.dml` | DB unload, reformat |
| 2 | `cdc_detect_customer.mp` | current vs previous snapshot | `/data/cdc/customer` | `customer_address.dml` (+ untraced `status` field) | partition-by-key (8), CDC compare-by-key (MD5 `||`-join) |
| 3 | `apply_customer_changes.mp` | `/data/cdc/customer` | `STAGING.CUSTOMER_MASTER` | — | apply I/U/D (MERGE + delete) |
| 4 | `audit_customer_changes.mp` | change log | `AUDIT.CUSTOMER_CHANGES` | none committed | reformat, audit fan-out |

### 2.3 Execution Dependency Chain

- Both scripts: strictly **sequential** stages, each stage consuming the previous stage's filesystem/table output — maps 1:1 to Databricks Workflow task dependencies.
- Cross-pipeline: none direct, but both share `setenv.ksh`, `/data/*` NFS paths, the Teradata `STAGING` schema, and AutoSys scheduling; customer CDC depends on **state carry-over** between runs (previous vs current snapshot), which becomes Delta table versioning/`MERGE` state in the target.
- `parallel_loader.py` shows partition fan-out *within* a stage (ThreadPoolExecutor over `air_run -partition=N` with record ranges) — replaced natively by Spark partitioning.

---

## 3. DML → Target Schema Mapping

Notation: Ab Initio `type("delim")` = delimiter-terminated field; `type(n)` = fixed width; `null("x")` = default when value equals sentinel.

### 3.1 `customer.dml` — comma-delimited, `\n` terminator — **Low complexity**

| DML field | Target (Delta/SQL) |
|---|---|
| `decimal(",") customer_id` | `customer_id DECIMAL(38,0)` (key) |
| `string(",") first_name` | `first_name STRING` |
| `string(",") last_name` | `last_name STRING` |
| `string("\n") email` | `email STRING` |

### 3.2 `common_address.dml` — reusable `type address_t` — **Low**

`street, city, state, zip` → 4 `STRING` cols (flatten) or a `STRUCT<street,city,state,zip>`. Included via `include "common_address.dml"` — the migration must resolve DML includes.

### 3.3 `customer_address.dml` — comma-delimited, nested include — **Medium**

| DML field | Target |
|---|---|
| `decimal(",") customer_id` | `DECIMAL(38,0)` (key) |
| `string(",") name` | `STRING` |
| `address_t address` | `STRUCT<street STRING, city STRING, state STRING, zip STRING>` or flattened `address_*` cols |
| `string("\n") phone` | `STRING` |

Note: PSET `HASH_COLUMNS` references a `status` column that no committed customer DML defines (present in sample data) — schema gap.

### 3.4 `order_items.dml` — comma-delimited, **variable-length arrays** — **High**

| DML field | Target |
|---|---|
| `decimal(",") order_id` | `DECIMAL(38,0)` (key) |
| `decimal(",") item_count` | `INT` (redundant post-migration: `size(item_names)`) |
| `string(",")[item_count] item_names` | `ARRAY<STRING>` |
| `decimal(",")[item_count] item_quantities` | `ARRAY<DECIMAL>` |
| `string("\n") order_status` | `STRING` |

Variable-length, count-prefixed arrays cannot be read by a naive delimited reader — need a custom parser (or explode into a child `order_items_lines` table, recommended for SQL-friendly modeling). Sample `orders.dat` uses a **different 7-column pipe-delimited layout**, so a separate extract schema exists upstream.

### 3.5 `transaction_detail.dml` — nested + repeating + **conditional** records, mixed null defaults — **Very High**

| DML field | Target |
|---|---|
| `decimal(",") txn_id` | `DECIMAL(38,0)` (key) |
| `datetime("YYYY-MM-DD HH24:MI:SS")(",") txn_timestamp` | `TIMESTAMP` (format `yyyy-MM-dd HH:mm:ss`) |
| `decimal(",") customer_id` | `DECIMAL(38,0)` (FK) |
| `decimal(",") txn_type` | `INT` (2 = refund) |
| `record merchant_info { merchant_name null(""), merchant_category, decimal("10.2") amount }` | `STRUCT<merchant_name STRING /* ""→NULL */, merchant_category STRING, amount DECIMAL(10,2)>` |
| `decimal(",") item_count` | `INT` |
| `record[item_count] line_items { sku, quantity, decimal("8.2") line_total }` | `ARRAY<STRUCT<sku STRING, quantity DECIMAL, line_total DECIMAL(8,2)>>` |
| `if (txn_type == 2) record refund_details { original_txn_id, refund_reason }` | nullable `STRUCT<original_txn_id DECIMAL, refund_reason STRING>` — **conditional presence**: fields exist in the byte stream only when `txn_type == 2` |
| `string("\n", null("UNKNOWN")) channel` | `STRING` with `"UNKNOWN" → NULL` (decide: preserve sentinel or map to NULL) |

### 3.6 `account_balance.dml` — **mixed delimiters** — **Medium**

Pipe-delimited except `opened_date` terminated by `;`: `account_id DECIMAL`, `account_holder STRING`, `balance DECIMAL(8,2)`, `opened_date DATE (YYYY-MM-DD)`, `branch STRING`. Mixed per-field delimiters (`|`, `;`, `\n`) rule out standard CSV readers — custom parse required.

### 3.7 `account_status.dml` — comma-delimited with **void padding** — **Low/Medium**

`id DECIMAL, void padding1, name STRING, void padding2, status STRING` → drop the two `void` filler fields; target: `id, name, status`. Parser must still consume their positions.

### 3.8 `packed_account.dml` — **fixed-width mainframe binary** — **High**

| DML field | Encoding | Target |
|---|---|---|
| `packed_decimal(5) account_num` | COMP-3 packed, 5 bytes | `DECIMAL(9,0)` |
| `packed_decimal("7.2") balance` | packed, precision 7 scale 2 | `DECIMAL(7,2)` |
| `zoned_decimal(4) status_code` | zoned (EBCDIC overpunch sign) | `DECIMAL(4,0)` |
| `string(20) account_name` | fixed 20 chars (likely EBCDIC) | `STRING` (codepage conversion + trim) |

Requires a binary/COBOL-copybook-style reader (e.g. Cobrix on Spark); byte-exact offsets; sign-nibble and codepage handling. `utils/dml_parser.py` cannot parse this file at all.

### 3.9 Cross-cutting DML risks

- **Delimiters:** comma, pipe, semicolon, newline — sometimes mixed within one record (`account_balance.dml`).
- **Packed/zoned decimals:** binary mainframe encodings (`packed_account.dml`).
- **Nested records:** `merchant_info`, `address_t` includes.
- **Variable-length arrays:** `[item_count]`-sized fields in `order_items.dml` and `transaction_detail.dml`.
- **Conditional records:** `if (txn_type == 2)` in `transaction_detail.dml`.
- **`null(...)` sentinel defaults:** `null("")`, `null("UNKNOWN")` — define a consistent sentinel→NULL policy.
- **`void` filler fields:** positional padding to skip but still parse.
- The existing `DMLParser` handles only `type(size) name;` fixed patterns — it silently drops delimited/nested/array fields, so it must be substantially extended (or replaced) before being trusted for schema generation.

---

## 4. PSET / Parameter Matrix

| Parameter | orders_pipeline | orders_staging | customer_cdc | Databricks equivalent |
|---|---|---|---|---|
| `SOURCE_PATH` | `/data/dev/raw/orders` | `/data/cdc/orders/delta` | `/data/raw/customer` | UC external location / Auto Loader path |
| `TARGET_TABLE` | `DEV.STAGING.ORDERS` | `STAGING.ORDERS` | `STAGING.CUSTOMER_MASTER` | UC 3-level table name |
| `TARGET_SCHEMA` | — | `STAGING` | — | UC schema |
| `PARTITION_COUNT` | 4 | 4 | 8 | Spark shuffle/cluster sizing (native) |
| `BATCH_SIZE` | 50000 | 50000 | 100000 | usually obsolete (Spark handles) |
| `MAX_ERRORS` | 100 | 100 | 50 | badRecordsPath / DLT expectations threshold |
| `LOAD_MODE` | — | `MERGE` | — | `MERGE INTO` Delta |
| `REJECT_PATH` | — | `/data/rejects/orders` | — | `badRecordsPath` / quarantine table |
| `CHECKPOINT_DIR` | `/tmp/abinitio/checkpoints/orders` | `/tmp/.../orders_staging` | — | stream checkpoint location |
| `DML_FILE` | — | `order_items.dml` | — | table schema (UC) |
| `RECORD_SOURCE` | `ORDER_SYSTEM_DEV` | `ORDER_SYSTEM` | — | audit/lineage column |
| `LOG_LEVEL` | `DEBUG` | — | — | cluster log conf |
| `SLA_MINUTES` | — | 30 | — | job timeout/alert |
| `HASH_COLUMNS` | — | — | `customer_id,name,address,phone,email,status` | CDC hash expr (`md5(concat_ws('||',...))`) |
| `KEY_COLUMNS` | — | — | `customer_id` | MERGE key |
| `PREVIOUS/CURRENT_SNAPSHOT_PATH` | — | — | `/data/snapshots/customer/{previous,current}` | Delta time travel / snapshot tables |
| `CDC_OUTPUT_PATH` | — | — | `/data/cdc/customer` | delta/CDF output |
| `AUDIT_TABLE` | — | — | `AUDIT.CUSTOMER_CHANGES` | audit Delta table |
| `RETENTION_DAYS` | — | — | 90 | `VACUUM` / retention policy |

Runtime params injected by scripts: `BATCH_DATE` (orders), `RUN_TIMESTAMP` (customer) → Databricks job parameters/widgets.
Environment layering: `PSETManager` resolves `{env}/{name}.pset` with fallback to base + `$VAR` expansion → map to per-env job parameter files / UC catalogs (`dev`/`uat`/`prod`). **Six referenced PSETs are missing from the repo** and must be recovered from the EME/production sandbox before migration.

`setenv.ksh` globals: `AI_MAX_ERRORS=100`, `AI_ERROR_ACTION=ABORT`, `AI_CHECKPOINT_ENABLED=true`, `AI_DEFAULT_PARTITIONS=4`, `AI_MAX_PARTITIONS=16`, plus DB connection aliases (`ORACLE_PROD`, `TERADATA_DW`, `ORACLE_STG`) → Databricks secrets + Lakehouse Federation/JDBC connections.

---

## 5. Complexity Scores

Scale 1 (trivial) – 5 (very high).

| Component | Score | Drivers |
|---|---|---|
| `extract_orders.mp` | 2 | Straight DB unload; but extract DML uncommitted |
| `cdc_orders.mp` | 4 | Partitioned hash CDC, snapshot state, uncommitted PSET |
| `load_staging_orders.mp` | 4 | MERGE + variable-length array DML + reject handling |
| `prod_rollover_orders.mp` | 3 | Rollover semantics unknown (swap vs transform) |
| `snapshot_customer.mp` | 2 | Snapshot unload |
| `cdc_detect_customer.mp` | 3 | Hash CDC, but keys/hash columns fully specified in PSET |
| `apply_customer_changes.mp` | 3 | I/U/D apply incl. physical deletes |
| `audit_customer_changes.mp` | 2 | Audit fan-out; schema undefined |
| `customer.dml`, `common_address.dml`, `account_status.dml` | 1 | Simple delimited |
| `customer_address.dml`, `account_balance.dml` | 2 | Include resolution / mixed delimiters |
| `order_items.dml` | 4 | Count-prefixed variable arrays |
| `packed_account.dml` | 4 | Packed/zoned decimal, fixed-width, EBCDIC |
| `transaction_detail.dml` | 5 | Nested + repeating + conditional records, null sentinels |
| KSH orchestration (2 scripts + setenv) | 2 | Linear task chains; weak error handling to fix |
| Monitoring/deployment integrations | 3 | AutoSys/Slack/ServiceNow/UCD replatform |

**Pipeline totals:** Daily Orders ≈ **High**; Customer CDC ≈ **Medium-High**; standalone schemas (transaction/account) = schema-only migration but highest parsing complexity.

---

## 6. Risk Areas

1. **Missing `.mp` graph sources** — all 8 graphs are absent; transform logic is inferred from Python simulations. Must export from EME/GDE before any rewrite is signed off. *(Highest risk.)*
2. **6 of 9 PSETs uncommitted** — prod/UAT values (paths, connections, partition counts, rollover behavior) unknown.
3. **Schema mismatches** — `orders.dat` (7 pipe-delim cols) vs `order_items.dml` (5 comma-delim cols with arrays); customer `status` in `HASH_COLUMNS` but absent from all customer DMLs.
4. **CDC hash fidelity** — MD5 over `'||'`-joined stringified values: NULL rendering, column order, float formatting, and encoding must be replicated exactly in Spark or the first migrated run will misclassify every row as UPDATE. Plan a parallel-run reconciliation.
5. **Complex DML parsing** — conditional records, count-prefixed arrays, mixed delimiters, packed/zoned decimals; existing `DMLParser` covers almost none of it.
6. **Weak shell error handling** — phases 2–4 / all customer steps rely on `set -e` with `tee` pipelines (exit codes masked); recreate with explicit task-level failure semantics in Databricks Workflows.
7. **Hard deletes in CDC apply** — Delta MERGE `WHEN NOT MATCHED BY SOURCE THEN DELETE` vs soft-delete policy decision needed.
8. **External dependencies to replatform** — AutoSys scheduling → Databricks Workflows; Oracle/Teradata connections → JDBC/Federation + secrets; `/data/*` NFS → cloud storage/UC volumes; ServiceNow/UCD deployment → CI/CD (keep SNOW gating, replace UCD).
9. **State carry-over** — previous/current snapshot files and `/tmp` checkpoint dirs are implicit state; replace with Delta versions and managed checkpoints (note `/tmp` checkpoints are lost on host restart today — an existing defect).
10. **Audit schema undefined** — `AUDIT.CUSTOMER_CHANGES` has no DDL/DML; must be reverse-engineered from Teradata.

---

## 7. Recommended Migration Sequence

**Phase 0 — Source recovery & foundations (prereq)**
1. Export all 8 `.mp` graphs and 6 missing PSETs (incl. uat/prod overlays) from EME; reverse-engineer `AUDIT.CUSTOMER_CHANGES` DDL and the orders extract DML from Teradata/Oracle.
2. Stand up Unity Catalog (dev/uat/prod catalogs), external locations replacing `/data/*`, secrets for Oracle/Teradata, and CI/CD with ServiceNow gating (port `change_validator.py` checks).
3. Extend/replace `utils/dml_parser.py` into a full DML→StructType converter (delimited, nested, arrays, conditionals, packed decimals) — it is the backbone for all schema work.

**Phase 1 — Simple schemas & Customer CDC pipeline (lowest risk, high learning value)**
4. Migrate simple DMLs (`customer`, `customer_address` + include, `account_status`, `account_balance`) to UC tables; resolve the `status` gap.
5. Rebuild Customer CDC as a Databricks Workflow: snapshot → CDC (`md5(concat_ws())` reproducing legacy hashing) → `MERGE INTO` → audit table. Parallel-run against legacy for ≥2 weeks, reconciling I/U/D counts per run.

**Phase 2 — Daily Orders pipeline**
6. Recover extract DML; migrate `order_items.dml` (arrays → `ARRAY<>` or exploded child table).
7. Rebuild the 4-phase orders workflow (extract → CDC → MERGE staging with quarantine/`badRecordsPath` → prod promotion); confirm rollover semantics from `prod_rollover_orders.mp` before implementing.

**Phase 3 — Complex standalone schemas**
8. `transaction_detail.dml`: custom parser for nested/repeating/conditional layout → normalized Delta model (header + line_items + refund_details); define sentinel→NULL policy.
9. `packed_account.dml`: binary fixed-width ingestion (e.g. Cobrix), byte-level validation against mainframe extracts.

**Phase 4 — Operations cutover & decommission**
10. Move scheduling from AutoSys to Databricks Workflows (keep `job_monitor.py`-style Slack alerting via webhooks; SLA tracking via job metrics); dual-run window, then cut over and archive the Ab Initio sandbox.

Rationale: Customer CDC first because its parameters are fully specified (keys, hash columns) and it exercises the riskiest shared pattern (hash CDC + MERGE) on the simplest schema; orders next (adds arrays, rejects, rollover); the complex standalone schemas last since they have no committed orchestration and the highest parsing cost.
