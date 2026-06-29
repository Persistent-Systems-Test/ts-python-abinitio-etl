# Lineage Diagrams

Mermaid flowcharts showing data flow from source to target across all pipelines.

---

## Pipeline 1: Daily Orders Pipeline

```mermaid
flowchart LR
    %% Source
    ORA_ORDERS[(Oracle\nORDER_SYSTEM)]

    %% Processing stages
    EXTRACT[/"Phase 1:\nextract_orders.mp"\]
    CDC["Phase 2:\ncdc_orders.mp\n(4 partitions)"]
    STAGING_LOAD["Phase 3:\nload_staging_orders.mp\n(MERGE)"]
    PROD_ROLL["Phase 4:\nprod_rollover_orders.mp"]

    %% Intermediate stores
    RAW_FILE[("/data/dev/raw/orders")]
    DELTA_FILE[("/data/cdc/orders/delta")]
    REJECTS[("/data/rejects/orders")]

    %% Targets
    STG_ORDERS[(Teradata\nSTAGING.ORDERS)]
    PROD_ORDERS[(Teradata DW\nProduction Orders)]

    %% Flow
    ORA_ORDERS -->|"order_id, item_count,\nitem_names[], item_quantities[],\norder_status"| EXTRACT
    EXTRACT --> RAW_FILE
    RAW_FILE --> CDC
    CDC -->|"INSERT/UPDATE/DELETE\ndelta rows"| DELTA_FILE
    DELTA_FILE --> STAGING_LOAD
    STAGING_LOAD -->|"MERGE by order_id"| STG_ORDERS
    STAGING_LOAD -.->|"rejected rows"| REJECTS
    STG_ORDERS --> PROD_ROLL
    PROD_ROLL --> PROD_ORDERS
```

---

## Pipeline 2: Customer CDC Pipeline

```mermaid
flowchart LR
    %% Source
    ORA_CUST[(Oracle\nCustomer Source)]

    %% Processing stages
    SNAPSHOT["Step 1:\nsnapshot_customer.mp"]
    CDC_DETECT["Step 2:\ncdc_detect_customer.mp\n(8 partitions)"]
    APPLY["Step 3:\napply_customer_changes.mp"]
    AUDIT["Step 4:\naudit_customer_changes.mp"]

    %% Intermediate stores
    CURR_SNAP[("/data/snapshots/\ncustomer/current")]
    PREV_SNAP[("/data/snapshots/\ncustomer/previous")]
    CDC_OUT[("/data/cdc/customer")]

    %% Targets
    STG_CUST[(Teradata\nSTAGING.CUSTOMER_MASTER)]
    AUDIT_TBL[(Teradata\nAUDIT.CUSTOMER_CHANGES)]

    %% Flow
    ORA_CUST -->|"customer_id, name,\naddress, phone, email"| SNAPSHOT
    SNAPSHOT --> CURR_SNAP
    CURR_SNAP --> CDC_DETECT
    PREV_SNAP -->|"previous state"| CDC_DETECT
    CDC_DETECT -->|"INSERTs, UPDATEs,\nDELETEs"| CDC_OUT
    CDC_OUT --> APPLY
    APPLY -->|"MERGE by customer_id"| STG_CUST
    CDC_OUT --> AUDIT
    AUDIT -->|"change log + timestamp"| AUDIT_TBL
```

---

## Combined Enterprise Data Flow (High-Level)

```mermaid
flowchart TD
    %% Sources
    subgraph Sources
        ORA_ORD[(Oracle\nORDER_SYSTEM)]
        ORA_CUST[(Oracle\nCustomer Tables)]
        ORA_TXN[(Oracle\nTransactions)]
        ORA_ACCT[(Oracle\nAccounts)]
    end

    %% Processing
    subgraph "Ab Initio Processing Layer"
        ORD_PIPE["Orders Pipeline\n(daily, 4 partitions)"]
        CUST_PIPE["Customer CDC\n(4-hourly, 8 partitions)"]
        TXN_PIPE["Transaction Processing\n(schema defined)"]
        ACCT_PIPE["Account Processing\n(schema defined)"]
    end

    %% Targets
    subgraph "Teradata Data Warehouse"
        STG_ORD[(STAGING.ORDERS)]
        STG_CUST[(STAGING.CUSTOMER_MASTER)]
        AUDIT[(AUDIT.CUSTOMER_CHANGES)]
        PROD_ORD[(Production\nOrders)]
    end

    %% Edges
    ORA_ORD -->|"order_id, items"| ORD_PIPE
    ORA_CUST -->|"customer_id, name,\naddress, phone, email"| CUST_PIPE
    ORA_TXN -.->|"txn_id, customer_id,\nmerchant_info, line_items"| TXN_PIPE
    ORA_ACCT -.->|"account_id, balance,\nstatus_code"| ACCT_PIPE

    ORD_PIPE --> STG_ORD
    STG_ORD --> PROD_ORD
    CUST_PIPE --> STG_CUST
    CUST_PIPE --> AUDIT
    TXN_PIPE -.-> STG_ORD
    ACCT_PIPE -.-> STG_CUST

    %% Styling
    style Sources fill:#e3f2fd,stroke:#1565c0
    style PROD_ORD fill:#c8e6c9,stroke:#2e7d32
    style STG_ORD fill:#fff9c4,stroke:#f9a825
    style STG_CUST fill:#fff9c4,stroke:#f9a825
    style AUDIT fill:#f3e5f5,stroke:#7b1fa2
```

---

## Column-Level Flow: Orders CDC

```mermaid
flowchart LR
    subgraph "Source (Oracle)"
        S_OID[order_id]
        S_IC[item_count]
        S_IN["item_names[]"]
        S_IQ["item_quantities[]"]
        S_OS[order_status]
    end

    subgraph "CDC (cdc_orders.mp)"
        HASH["MD5 hash\n(all non-key cols)"]
        COMPARE["Compare\ncurrent vs previous"]
        CLASSIFY["Classify:\nINSERT/UPDATE/DELETE"]
    end

    subgraph "Target (STAGING.ORDERS)"
        T_OID[order_id]
        T_IC[item_count]
        T_IN["item_names[]"]
        T_IQ["item_quantities[]"]
        T_OS[order_status]
    end

    S_OID -->|"key"| COMPARE
    S_IC --> HASH
    S_IN --> HASH
    S_IQ --> HASH
    S_OS --> HASH
    HASH --> COMPARE
    COMPARE --> CLASSIFY
    CLASSIFY -->|"delta rows"| T_OID
    CLASSIFY --> T_IC
    CLASSIFY --> T_IN
    CLASSIFY --> T_IQ
    CLASSIFY --> T_OS
```

---

## Column-Level Flow: Customer CDC

```mermaid
flowchart LR
    subgraph "Source (Oracle)"
        S_CID[customer_id]
        S_NAME[name]
        S_ADDR["address\n(street,city,state,zip)"]
        S_PHONE[phone]
        S_EMAIL[email]
        S_STATUS[status]
    end

    subgraph "CDC (cdc_detect_customer.mp)"
        KEY["Key match\n(customer_id)"]
        HASH["MD5 hash\n(name,address,phone,\nemail,status)"]
        DELTA["Produce\nINSERT/UPDATE/DELETE"]
    end

    subgraph "Targets"
        T_MASTER["STAGING.CUSTOMER_MASTER\n(customer_id, name, address,\nphone, email)"]
        T_AUDIT["AUDIT.CUSTOMER_CHANGES\n(change_type, timestamp,\nbefore/after values)"]
    end

    S_CID -->|"KEY_COLUMNS"| KEY
    S_NAME --> HASH
    S_ADDR --> HASH
    S_PHONE --> HASH
    S_EMAIL --> HASH
    S_STATUS --> HASH
    KEY --> DELTA
    HASH --> DELTA
    DELTA -->|"apply changes"| T_MASTER
    DELTA -->|"audit trail"| T_AUDIT
```

---

## Transaction Detail Record Structure

```mermaid
flowchart TD
    subgraph "transaction_detail.dml"
        TXN[txn_id]
        TS[txn_timestamp]
        CID[customer_id]
        TTYPE[txn_type]

        subgraph "merchant_info (nested)"
            MN[merchant_name]
            MC[merchant_category]
            AMT[amount]
        end

        IC[item_count]

        subgraph "line_items[] (array, size=item_count)"
            SKU[sku]
            QTY[quantity]
            LT[line_total]
        end

        subgraph "refund_details (conditional: txn_type==2)"
            OTID[original_txn_id]
            RR[refund_reason]
        end

        CH[channel]
    end

    TTYPE -->|"controls presence"| OTID
    TTYPE -->|"controls presence"| RR
    IC -->|"controls array size"| SKU
    IC -->|"controls array size"| QTY
    IC -->|"controls array size"| LT
```
