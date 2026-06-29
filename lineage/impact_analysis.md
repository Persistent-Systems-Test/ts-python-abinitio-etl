# Impact Analysis

What breaks if a source column changes — removal, rename, or type change.

---

## How to Read This Table

| Column | Meaning |
|---|---|
| **Source Column** | The source-system column being assessed |
| **DML File** | Where the column is defined |
| **Downstream Targets** | Target columns / tables that depend on this source column |
| **Impact if Changed** | What would break or degrade |
| **Criticality** | High / Medium / Low based on downstream dependency count and pipeline importance |

**Criticality criteria:**
- **High** — Column is a join key, CDC key, or feeds multiple downstream targets. Breakage causes pipeline failure or data corruption.
- **Medium** — Column feeds one target or is used in hash/comparison logic. Breakage causes partial data loss or silent drift.
- **Low** — Column is terminal (no downstream joins), informational only, or has a default/null fallback.

---

## Orders Pipeline Source Columns

| Source Column | DML File | Downstream Targets | Impact if Changed | Criticality |
|---|---|---|---|---|
| `order_id` | `order_items.dml` | `STAGING.ORDERS.order_id` (CDC key, MERGE key) | **Pipeline failure.** CDC cannot match records; MERGE has no join key; all rows treated as INSERTs causing duplicates. | **High** |
| `item_count` | `order_items.dml` | `STAGING.ORDERS.item_count`, array sizing for `item_names[]` and `item_quantities[]` | **Data corruption.** Incorrect `item_count` causes variable-length array parsing to read wrong number of elements, corrupting all subsequent fields in the record. | **High** |
| `item_names[]` | `order_items.dml` | `STAGING.ORDERS.item_names[]` | **Partial data loss.** Missing or renamed column causes NULL array in target. Does not break pipeline but loses item detail. | **Medium** |
| `item_quantities[]` | `order_items.dml` | `STAGING.ORDERS.item_quantities[]` | **Partial data loss.** Same as `item_names[]` -- target array becomes NULL/empty. | **Medium** |
| `order_status` | `order_items.dml` | `STAGING.ORDERS.order_status` | **Informational loss.** Column is passthrough terminal field. Pipeline continues; target shows NULL or empty string. Hash change detection still triggers UPDATE for affected rows. | **Low** |

---

## Customer CDC Pipeline Source Columns

| Source Column | DML File | Downstream Targets | Impact if Changed | Criticality |
|---|---|---|---|---|
| `customer_id` | `customer.dml`, `customer_address.dml` | `STAGING.CUSTOMER_MASTER.customer_id` (CDC key, join key), `AUDIT.CUSTOMER_CHANGES` | **Pipeline failure.** CDC key (`KEY_COLUMNS`) cannot be resolved; snapshot comparison fails; all records appear as new INSERTs. Audit trail loses traceability. | **High** |
| `name` | `customer_address.dml` | `STAGING.CUSTOMER_MASTER.name`, CDC hash column | **Silent data drift.** If renamed, hash computation changes (column missing from hash input), causing false UPDATEs on every row in next CDC cycle. Target column goes NULL. | **High** |
| `email` | `customer.dml` | `STAGING.CUSTOMER_MASTER.email`, CDC hash column | **False CDC triggers.** Removal breaks hash; all rows flagged as changed. Target column goes NULL. | **Medium** |
| `phone` | `customer_address.dml` | `STAGING.CUSTOMER_MASTER.phone`, CDC hash column | **False CDC triggers.** Same as `email` -- hash column list references `phone`; missing value changes hash for every row. | **Medium** |
| `first_name` | `customer.dml` | `STAGING.CUSTOMER_MASTER.first_name` | **Data loss.** Target column goes NULL. Not part of CDC hash so no false triggers. | **Low** |
| `last_name` | `customer.dml` | `STAGING.CUSTOMER_MASTER.last_name` | **Data loss.** Same as `first_name`. | **Low** |
| `address.street` | `common_address.dml` via `customer_address.dml` | `STAGING.CUSTOMER_MASTER.address.street`, CDC hash (composite `address`) | **False CDC triggers.** Part of composite `address` hash column. Removal causes hash mismatch on every row. | **Medium** |
| `address.city` | `common_address.dml` via `customer_address.dml` | `STAGING.CUSTOMER_MASTER.address.city`, CDC hash (composite `address`) | **False CDC triggers.** Same as `address.street`. | **Medium** |
| `address.state` | `common_address.dml` via `customer_address.dml` | `STAGING.CUSTOMER_MASTER.address.state`, CDC hash (composite `address`) | **False CDC triggers.** Same as `address.street`. | **Medium** |
| `address.zip` | `common_address.dml` via `customer_address.dml` | `STAGING.CUSTOMER_MASTER.address.zip`, CDC hash (composite `address`) | **False CDC triggers.** Same as `address.street`. | **Medium** |
| `status` | *(referenced in PSET HASH_COLUMNS but not in committed DMLs)* | CDC hash column, possibly `STAGING.CUSTOMER_MASTER.status` | **False CDC triggers + unresolved dependency.** Column appears in PSET `HASH_COLUMNS` but no DML defines it. Removal or rename affects hash. | **Medium** |

---

## Transaction Detail Source Columns (Schema Only -- No Explicit Pipeline)

These columns are defined in `transaction_detail.dml`. No orchestration script references this DML directly, but impacts are assessed based on the schema's structural dependencies.

| Source Column | Downstream Targets | Impact if Changed | Criticality |
|---|---|---|---|
| `txn_id` | *(primary key for any consuming pipeline)* | Loss of join/dedup key; duplicates in target. | **High** |
| `txn_type` | Conditional record `refund_details` (present only when `txn_type == 2`) | Type change or removal breaks conditional parsing; `refund_details` block never emitted or always emitted. | **High** |
| `item_count` | `line_items[]` array sizing | Incorrect count corrupts variable-length array parsing (same risk as `order_items.item_count`). | **High** |
| `customer_id` | FK to customer tables | Broken joins to customer dimension. | **Medium** |
| `merchant_info.amount` | Financial calculations | Incorrect type (e.g., string→decimal) causes calculation failures. | **Medium** |
| `merchant_info.merchant_name` | Informational | Has `null("")` fallback; low breakage risk. | **Low** |
| `channel` | Informational | Has `null("UNKNOWN")` default; low breakage risk. | **Low** |
| `line_items[].sku` | Product dimension joins | Loss of product traceability. | **Medium** |
| `line_items[].line_total` | Financial aggregations | Incorrect totals in reports. | **Medium** |
| `refund_details.original_txn_id` | Refund linkage | Only present for `txn_type == 2`; loss breaks refund-to-original mapping. | **Medium** |

---

## Account Schemas (Schema Only)

| Source Column | DML File | Impact if Changed | Criticality |
|---|---|---|---|
| `account_id` / `account_num` | `account_balance.dml` / `packed_account.dml` | Primary key; any consuming pipeline loses join capability. | **High** |
| `balance` | `account_balance.dml`, `packed_account.dml` | Financial field; type change (packed_decimal → string) breaks aggregation. | **High** |
| `opened_date` | `account_balance.dml` | Date-based filtering/partitioning breaks. | **Medium** |
| `status` / `status_code` | `account_status.dml`, `packed_account.dml` | Business logic filtering affected. | **Medium** |
| `account_holder` / `account_name` | `account_balance.dml`, `packed_account.dml` | Informational; low structural risk. | **Low** |
| `branch` | `account_balance.dml` | Informational/grouping; low risk. | **Low** |
| `padding1`, `padding2` (void) | `account_status.dml` | Void fields are skipped; removal requires DML update but no data impact. | **Low** |

---

## Summary: Critical Source Columns

Columns whose change would cause **pipeline failure or widespread data corruption**:

| Column | Pipeline | Reason |
|---|---|---|
| `order_id` | Orders | CDC key + MERGE key |
| `item_count` | Orders, Transactions | Variable-length array control field |
| `customer_id` | Customer CDC | CDC key + FK across pipelines |
| `name` | Customer CDC | CDC hash column -- false triggers on all rows |
| `txn_type` | Transactions | Controls conditional record structure |
| `account_id` / `account_num` | Accounts | Primary key for downstream joins |
| `balance` | Accounts | Financial field with packed/zoned encoding |
