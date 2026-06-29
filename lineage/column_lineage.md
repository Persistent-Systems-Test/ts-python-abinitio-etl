# Column-Level Lineage

Traces every target column back to its source column(s) and the transformations applied.

---

## Pipeline 1: Daily Orders Pipeline

### Target: `STAGING.ORDERS`

Record layout defined by `dml/order_items.dml`.

| Target Table | Target Column | Source Table | Source Column | Transformation |
|---|---|---|---|---|
| STAGING.ORDERS | order_id | Oracle ORDER_SYSTEM | order_id | Passthrough (decimal). CDC key column -- used by `cdc_orders.mp` to match current vs previous snapshot. |
| STAGING.ORDERS | item_count | Oracle ORDER_SYSTEM | item_count | Passthrough (decimal). Drives the variable-length arrays `item_names` and `item_quantities`. |
| STAGING.ORDERS | item_names[] | Oracle ORDER_SYSTEM | item_names[] | Passthrough (string array). Variable-length: array size = `item_count`. |
| STAGING.ORDERS | item_quantities[] | Oracle ORDER_SYSTEM | item_quantities[] | Passthrough (decimal array). Variable-length: array size = `item_count`. |
| STAGING.ORDERS | order_status | Oracle ORDER_SYSTEM | order_status | Passthrough (string). Terminal delimiter `\n`. |

**CDC transformation (Phase 2 -- `cdc_orders.mp`):**
- All non-key columns are hashed via MD5 (`CDCProcessor._row_hash`) to detect changes.
- Rows are classified as INSERT (new key), UPDATE (key exists, hash differs), or DELETE (key removed from source).
- Only delta rows (changed records) flow to staging; unchanged records are filtered out.

**Staging load (Phase 3 -- `load_staging_orders.mp`):**
- `LOAD_MODE = MERGE`: target rows are upserted by `order_id`.
- Rows failing validation are written to `REJECT_PATH = /data/rejects/orders`.

### Observed Data Columns (from `data/sample/orders.dat`)

The sample data file contains pipe-delimited columns that extend beyond `order_items.dml`:

| Position | Observed Column | In DML? | Notes |
|---|---|---|---|
| 1 | order_id (e.g. `ORD-2024-0001`) | Yes | String format in data vs decimal in DML -- possible type coercion or separate extract DML |
| 2 | customer_id | No | Foreign key to customer; not in `order_items.dml` |
| 3 | order_date | No | Date field; not in `order_items.dml` |
| 4 | status | Partial | Maps to `order_status` |
| 5 | item_count | Yes | Matches DML |
| 6 | total_amount | No | Aggregated field; not in `order_items.dml` |
| 7 | currency | No | Not in `order_items.dml` |

> **Note:** The sample data schema is wider than `order_items.dml`. This suggests either (a) a separate extract DML exists that is not checked into this repo, or (b) the sample data represents a pre-transform layout and `order_items.dml` is the post-transform target schema. See ANALYSIS_NOTES.md.

---

## Pipeline 2: Customer CDC Pipeline

### Target: `STAGING.CUSTOMER_MASTER`

Record layouts defined by `dml/customer.dml` and `dml/customer_address.dml` (which includes `dml/common_address.dml`).

#### From `customer.dml`

| Target Table | Target Column | Source Table | Source Column | Transformation |
|---|---|---|---|---|
| STAGING.CUSTOMER_MASTER | customer_id | Oracle (customer source) | customer_id | Passthrough (decimal). CDC key (`KEY_COLUMNS`). |
| STAGING.CUSTOMER_MASTER | first_name | Oracle (customer source) | first_name | Passthrough (string). |
| STAGING.CUSTOMER_MASTER | last_name | Oracle (customer source) | last_name | Passthrough (string). |
| STAGING.CUSTOMER_MASTER | email | Oracle (customer source) | email | Passthrough (string). Included in `HASH_COLUMNS` for CDC. |

#### From `customer_address.dml` (includes `common_address.dml`)

| Target Table | Target Column | Source Table | Source Column | Transformation |
|---|---|---|---|---|
| STAGING.CUSTOMER_MASTER | customer_id | Oracle (customer source) | customer_id | Passthrough (decimal). Join/CDC key. |
| STAGING.CUSTOMER_MASTER | name | Oracle (customer source) | name | Passthrough (string). Included in `HASH_COLUMNS`. |
| STAGING.CUSTOMER_MASTER | address.street | Oracle (customer source) | street | Nested record field via `address_t` type. Part of composite `address` hash column. |
| STAGING.CUSTOMER_MASTER | address.city | Oracle (customer source) | city | Nested record field via `address_t` type. |
| STAGING.CUSTOMER_MASTER | address.state | Oracle (customer source) | state | Nested record field via `address_t` type. |
| STAGING.CUSTOMER_MASTER | address.zip | Oracle (customer source) | zip | Nested record field via `address_t` type. |
| STAGING.CUSTOMER_MASTER | phone | Oracle (customer source) | phone | Passthrough (string). Included in `HASH_COLUMNS`. |

**CDC transformation (Step 2 -- `cdc_detect_customer.mp`):**
- Key: `customer_id`
- Hash columns: `customer_id, name, address, phone, email, status`
- MD5 hash of `HASH_COLUMNS` is computed for each row (`CDCProcessor._row_hash`).
- Comparison: current snapshot (`/data/snapshots/customer/current`) vs previous (`/data/snapshots/customer/previous`).
- Result: three DataFrames -- `inserts`, `updates`, `deletes`.

**Apply (Step 3 -- `apply_customer_changes.mp`):**
- INSERTs: new rows added to `STAGING.CUSTOMER_MASTER`.
- UPDATEs: existing rows overwritten (full-row replace by key).
- DELETEs: rows removed or soft-deleted from target.

### Target: `AUDIT.CUSTOMER_CHANGES`

| Target Table | Target Column | Source Table | Source Column | Transformation |
|---|---|---|---|---|
| AUDIT.CUSTOMER_CHANGES | *(audit fields)* | CDC delta output | inserts/updates/deletes | Generated by `audit_customer_changes.mp`. Logs each change event with timestamp (`RUN_TIMESTAMP` parameter), change type, affected key, before/after values. Retained for `RETENTION_DAYS = 90`. |

> **Note:** The exact audit table schema is not defined in a DML in this repo. The audit record structure is inferred from the pipeline behavior and PSET parameters.

---

## Schema-Only DMLs (No Explicit Pipeline in Repo)

These DML files define record layouts but have no orchestration script or graph reference in this repository. Column lineage is documented at the schema level.

### `transaction_detail.dml`

| Column | Type | Nesting | Notes |
|---|---|---|---|
| txn_id | decimal | top-level | Primary key |
| txn_timestamp | datetime(`YYYY-MM-DD HH24:MI:SS`) | top-level | Transaction time |
| customer_id | decimal | top-level | FK to customer |
| txn_type | decimal | top-level | 1 = purchase, 2 = refund (controls conditional record) |
| merchant_info.merchant_name | string (nullable) | nested record | `null("")` -- empty string = null |
| merchant_info.merchant_category | string | nested record | |
| merchant_info.amount | decimal(10,2) | nested record | Transaction amount |
| item_count | decimal | top-level | Drives `line_items` array length |
| line_items[].sku | string | nested array | Variable-length, size = `item_count` |
| line_items[].quantity | decimal | nested array | |
| line_items[].line_total | decimal(8,2) | nested array | |
| refund_details.original_txn_id | decimal | conditional nested | Only present when `txn_type == 2` |
| refund_details.refund_reason | string | conditional nested | Only present when `txn_type == 2` |
| channel | string (default `UNKNOWN`) | top-level | `null("UNKNOWN")` -- missing = `UNKNOWN` |

### `account_balance.dml`

| Column | Type | Notes |
|---|---|---|
| account_id | decimal | Primary key; pipe-delimited |
| account_holder | string | Account owner name |
| balance | decimal(8,2) | Current balance |
| opened_date | date(`YYYY-MM-DD`) | Account opening date; semicolon-delimited |
| branch | string | Branch name |

### `account_status.dml`

| Column | Type | Notes |
|---|---|---|
| id | decimal | Primary key |
| padding1 | void | Filler field (skipped in processing) |
| name | string | Account name |
| padding2 | void | Filler field (skipped in processing) |
| status | string | Account status code |

### `packed_account.dml`

| Column | Type | Notes |
|---|---|---|
| account_num | packed_decimal(5) | Mainframe packed decimal format; fixed-length |
| balance | packed_decimal(7,2) | Packed decimal with 2 decimal places |
| status_code | zoned_decimal(4) | Mainframe zoned decimal |
| account_name | string(20) | Fixed-length 20 characters |
