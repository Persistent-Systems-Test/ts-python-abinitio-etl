# Graph-Level Lineage

## Overview

This document maps the high-level data flows across the two Ab Initio pipelines in this repository:

1. **Daily Orders Pipeline** -- batch extraction, CDC, staging load, and production rollover for order data.
2. **Customer CDC Pipeline** -- periodic snapshot-based change-data-capture for customer master data.

Additional DML schemas (`account_balance`, `account_status`, `packed_account`, `transaction_detail`) define record layouts referenced by other graphs not present in this repository; they are documented in the schema inventory below but have no traced pipeline.

---

## Pipeline 1: Daily Orders Pipeline

**Trigger:** AutoSys job `JOB_DAILY_ORDERS_LOAD` (daily)
**Orchestration script:** `scripts/run_daily_orders.ksh`
**Execution engine:** `graphs/parallel_loader.py` (partition-based parallel runner)

### Data Flow

```
Oracle (ORDER_SYSTEM)
  │
  ▼
Phase 1 — extract_orders.mp
  │  PSET: orders_extract.pset
  │  Read from SOURCE_PATH /data/dev/raw/orders
  │
  ▼
Phase 2 — cdc_orders.mp  (4 partitions)
  │  PSET: orders_cdc.pset
  │  Hash-based CDC: compare current extract vs previous snapshot
  │  Produces INSERT / UPDATE / DELETE deltas
  │
  ▼
Phase 3 — load_staging_orders.mp
  │  PSET: orders_staging.pset
  │  LOAD_MODE = MERGE into STAGING.ORDERS
  │  DML_FILE = order_items.dml
  │  Rejects → /data/rejects/orders
  │
  ▼
Phase 4 — prod_rollover_orders.mp
  │  PSET: orders_prod.pset
  │  Final load into production (Teradata DW)
```

| Stage | Source | Target | Cardinality | Notes |
|---|---|---|---|---|
| Extract | Oracle `ORDER_SYSTEM` | `/data/dev/raw/orders` (flat file) | 1:1 | Full snapshot extraction |
| CDC | `/data/dev/raw/orders` (current) vs previous snapshot | `/data/cdc/orders/delta` | N:1 | Partitioned (4), produces delta rows |
| Staging Load | `/data/cdc/orders/delta` | `STAGING.ORDERS` (Teradata) | 1:1 | MERGE mode; rejects written to `/data/rejects/orders` |
| Prod Rollover | `STAGING.ORDERS` | Production table (Teradata DW) | 1:1 | Swap/promote staging to production |

### Key Parameters (orders_pipeline.pset / orders_staging.pset)

| Parameter | Value | Purpose |
|---|---|---|
| `PARTITION_COUNT` | 4 | Parallel execution degree |
| `BATCH_SIZE` | 50000 | Records per batch |
| `LOAD_MODE` | MERGE | Upsert into target |
| `MAX_ERRORS` | 100 | Error threshold before abort |
| `RECORD_SOURCE` | `ORDER_SYSTEM` / `ORDER_SYSTEM_DEV` | Audit lineage tag |
| `SLA_MINUTES` | 30 | Processing SLA |
| `DML_FILE` | `order_items.dml` | Record layout for staging load |

---

## Pipeline 2: Customer CDC Pipeline

**Trigger:** AutoSys job `JOB_CUSTOMER_CDC` (every 4 hours)
**Orchestration script:** `scripts/run_customer_cdc.ksh`
**Execution engine:** `graphs/cdc_processor.py` (hash-based CDC comparator)

### Data Flow

```
Oracle (Customer Source)
  │
  ▼
Step 1 — snapshot_customer.mp
  │  PSET: customer_snapshot.pset
  │  Snapshot current state → /data/snapshots/customer/current
  │
  ▼
Step 2 — cdc_detect_customer.mp  (8 partitions)
  │  PSET: customer_cdc.pset
  │  Compare /data/snapshots/customer/current vs /data/snapshots/customer/previous
  │  KEY_COLUMNS = customer_id
  │  HASH_COLUMNS = customer_id, name, address, phone, email, status
  │  Produces INSERT / UPDATE / DELETE DataFrames
  │  Output → /data/cdc/customer
  │
  ▼
Step 3 — apply_customer_changes.mp
  │  PSET: customer_apply.pset
  │  Applies deltas to STAGING.CUSTOMER_MASTER
  │
  ▼
Step 4 — audit_customer_changes.mp
  │  PSET: customer_audit.pset
  │  Writes audit trail → AUDIT.CUSTOMER_CHANGES
```

| Stage | Source | Target | Cardinality | Notes |
|---|---|---|---|---|
| Snapshot | Oracle (customer tables) | `/data/snapshots/customer/current` | 1:1 | Full snapshot of current source state |
| CDC Detect | Current snapshot vs previous snapshot | `/data/cdc/customer` (delta files) | N:1 | Partitioned (8); row-hash comparison via MD5 |
| Apply | `/data/cdc/customer` | `STAGING.CUSTOMER_MASTER` (Teradata) | 1:1 | INSERT/UPDATE/DELETE applied |
| Audit | Change log | `AUDIT.CUSTOMER_CHANGES` (Teradata) | 1:N | One audit row per changed column or row |

### Key Parameters (customer_cdc.pset)

| Parameter | Value | Purpose |
|---|---|---|
| `SOURCE_PATH` | `/data/raw/customer` | Raw customer files |
| `TARGET_TABLE` | `STAGING.CUSTOMER_MASTER` | Target master table |
| `PARTITION_COUNT` | 8 | Parallel CDC partitions |
| `KEY_COLUMNS` | `customer_id` | CDC comparison key |
| `HASH_COLUMNS` | `customer_id,name,address,phone,email,status` | Columns hashed for change detection |
| `BATCH_SIZE` | 100000 | Records per batch |
| `MAX_ERRORS` | 50 | Error threshold |
| `AUDIT_TABLE` | `AUDIT.CUSTOMER_CHANGES` | Change audit log |
| `RETENTION_DAYS` | 90 | Snapshot retention |

---

## DML Schema Inventory

All DML files define record layouts used by graph components. Schemas with an explicit pipeline are marked; others are infrastructure schemas referenced by graphs not in this repo.

| DML File | Record Name | Pipeline | Delimiter | Key Fields |
|---|---|---|---|---|
| `customer.dml` | customer | Customer CDC | `,` | customer_id |
| `customer_address.dml` | customer_address | Customer CDC | `,` | customer_id |
| `common_address.dml` | address_t (type) | Customer CDC (included) | `,` | -- |
| `order_items.dml` | order_items | Daily Orders | `,` | order_id |
| `transaction_detail.dml` | transaction_detail | *(no explicit pipeline)* | `,` | txn_id |
| `account_balance.dml` | account_balance | *(no explicit pipeline)* | `\|` | account_id |
| `account_status.dml` | account_status | *(no explicit pipeline)* | `,` | id |
| `packed_account.dml` | packed_account | *(no explicit pipeline)* | fixed-length | account_num |

---

## Environment Configuration

Defined in `scripts/setenv.ksh`:

| Variable | Value | Purpose |
|---|---|---|
| `AI_SOURCE_DB` | `ORACLE_PROD` | Source database connection |
| `AI_TARGET_DB` | `TERADATA_DW` | Target data warehouse |
| `AI_STAGING_DB` | `ORACLE_STG` | Staging database |
| `AI_DEFAULT_PARTITIONS` | 4 | Default partition count |
| `AI_MAX_PARTITIONS` | 16 | Maximum partitions |
| `AI_ERROR_ACTION` | `ABORT` | Default error handling |
| `AI_CHECKPOINT_ENABLED` | `true` | Checkpoint/restart support |
