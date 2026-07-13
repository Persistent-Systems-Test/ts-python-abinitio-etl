#!/usr/bin/env python3
"""Build a machine-readable lineage graph for the Ab Initio pipelines.

Emits ``lineage/lineage_graph.json`` describing the end-to-end data lineage
for the Daily Orders Pipeline and the Customer CDC Pipeline. The content is
derived from the documented artifacts in this directory:

  * graph_lineage.md   -- table/dataset-level stage tables
  * column_lineage.md  -- target column mappings (STAGING.ORDERS etc.)
  * lineage_diagram.md -- mermaid data-flow diagrams
  * impact_analysis.md -- source-column criticality
  * ANALYSIS_NOTES.md  -- assumptions / caveats

Standard library only. Run with:

    python3 lineage/build_lineage_viz.py

then open ``lineage/lineage_viz.html`` (e.g. via ``python3 -m http.server``).
"""

from __future__ import annotations

import json
import os
from typing import Any, Dict, List


# Node type -> display grouping used by the HTML renderer for colour/shape.
NODE_TYPES = {
    "source_table": "Source table (Oracle)",
    "graph": "Ab Initio graph / phase (.mp)",
    "dataset": "Intermediate dataset (flat file)",
    "target_table": "Target table (Teradata)",
    "reject": "Reject path",
    "prod_table": "Production table (Teradata DW)",
    "audit_table": "Audit table (Teradata)",
}


def _node(
    node_id: str,
    label: str,
    node_type: str,
    pipeline: str,
    metadata: Dict[str, Any],
) -> Dict[str, Any]:
    return {
        "id": node_id,
        "label": label,
        "type": node_type,
        "pipeline": pipeline,
        "metadata": metadata,
    }


def _edge(
    source: str,
    target: str,
    pipeline: str,
    cardinality: str,
    transformation: str,
    kind: str = "flow",
) -> Dict[str, Any]:
    return {
        "source": source,
        "target": target,
        "pipeline": pipeline,
        "cardinality": cardinality,
        "transformation": transformation,
        "kind": kind,
    }


# ---------------------------------------------------------------------------
# Column-level lineage for STAGING.ORDERS (from column_lineage.md).
# ---------------------------------------------------------------------------
ORDERS_COLUMN_LINEAGE: List[Dict[str, str]] = [
    {
        "target_column": "order_id",
        "source_table": "Oracle ORDER_SYSTEM",
        "source_column": "order_id",
        "type": "decimal",
        "transformation": (
            "Passthrough. CDC key column -- used by cdc_orders.mp to match "
            "current vs previous snapshot; also the MERGE join key."
        ),
        "criticality": "High",
    },
    {
        "target_column": "item_count",
        "source_table": "Oracle ORDER_SYSTEM",
        "source_column": "item_count",
        "type": "decimal",
        "transformation": (
            "Passthrough. Drives the variable-length arrays item_names[] and "
            "item_quantities[] (array size = item_count)."
        ),
        "criticality": "High",
    },
    {
        "target_column": "item_names[]",
        "source_table": "Oracle ORDER_SYSTEM",
        "source_column": "item_names[]",
        "type": "string array",
        "transformation": "Passthrough. Variable-length: array size = item_count.",
        "criticality": "Medium",
    },
    {
        "target_column": "item_quantities[]",
        "source_table": "Oracle ORDER_SYSTEM",
        "source_column": "item_quantities[]",
        "type": "decimal array",
        "transformation": "Passthrough. Variable-length: array size = item_count.",
        "criticality": "Medium",
    },
    {
        "target_column": "order_status",
        "source_table": "Oracle ORDER_SYSTEM",
        "source_column": "order_status",
        "type": "string",
        "transformation": "Passthrough (terminal field, delimiter \\n).",
        "criticality": "Low",
    },
]


# Column-level lineage for STAGING.CUSTOMER_MASTER (from column_lineage.md).
CUSTOMER_COLUMN_LINEAGE: List[Dict[str, str]] = [
    {
        "target_column": "customer_id",
        "source_table": "Oracle (customer source)",
        "source_column": "customer_id",
        "type": "decimal",
        "transformation": "Passthrough. CDC key (KEY_COLUMNS); join key.",
        "criticality": "High",
    },
    {
        "target_column": "first_name",
        "source_table": "Oracle (customer source)",
        "source_column": "first_name",
        "type": "string",
        "transformation": "Passthrough.",
        "criticality": "Low",
    },
    {
        "target_column": "last_name",
        "source_table": "Oracle (customer source)",
        "source_column": "last_name",
        "type": "string",
        "transformation": "Passthrough.",
        "criticality": "Low",
    },
    {
        "target_column": "name",
        "source_table": "Oracle (customer source)",
        "source_column": "name",
        "type": "string",
        "transformation": "Passthrough. Included in HASH_COLUMNS for CDC.",
        "criticality": "High",
    },
    {
        "target_column": "email",
        "source_table": "Oracle (customer source)",
        "source_column": "email",
        "type": "string",
        "transformation": "Passthrough. Included in HASH_COLUMNS for CDC.",
        "criticality": "Medium",
    },
    {
        "target_column": "phone",
        "source_table": "Oracle (customer source)",
        "source_column": "phone",
        "type": "string",
        "transformation": "Passthrough. Included in HASH_COLUMNS for CDC.",
        "criticality": "Medium",
    },
    {
        "target_column": "address.street",
        "source_table": "Oracle (customer source)",
        "source_column": "street",
        "type": "string (nested address_t)",
        "transformation": "Nested record field. Part of composite address hash column.",
        "criticality": "Medium",
    },
    {
        "target_column": "address.city",
        "source_table": "Oracle (customer source)",
        "source_column": "city",
        "type": "string (nested address_t)",
        "transformation": "Nested record field via address_t type.",
        "criticality": "Medium",
    },
    {
        "target_column": "address.state",
        "source_table": "Oracle (customer source)",
        "source_column": "state",
        "type": "string (nested address_t)",
        "transformation": "Nested record field via address_t type.",
        "criticality": "Medium",
    },
    {
        "target_column": "address.zip",
        "source_table": "Oracle (customer source)",
        "source_column": "zip",
        "type": "string (nested address_t)",
        "transformation": "Nested record field via address_t type.",
        "criticality": "Medium",
    },
]


def build_orders_pipeline() -> Dict[str, List[Dict[str, Any]]]:
    """Daily Orders Pipeline (JOB_DAILY_ORDERS_LOAD)."""
    pipeline = "daily_orders"
    nodes = [
        _node(
            "ora_orders",
            "Oracle\nORDER_SYSTEM",
            "source_table",
            pipeline,
            {
                "system": "Oracle (ORACLE_PROD)",
                "role": "Source system",
                "columns": [
                    "order_id",
                    "item_count",
                    "item_names[]",
                    "item_quantities[]",
                    "order_status",
                ],
                "record_source_tag": "ORDER_SYSTEM / ORDER_SYSTEM_DEV",
            },
        ),
        _node(
            "extract_orders",
            "Phase 1\nextract_orders.mp",
            "graph",
            pipeline,
            {
                "phase": 1,
                "pset": "orders_extract.pset",
                "description": "Full snapshot extraction from Oracle ORDER_SYSTEM.",
                "reads": "SOURCE_PATH /data/dev/raw/orders",
                "engine": "graphs/parallel_loader.py",
            },
        ),
        _node(
            "raw_orders",
            "/data/dev/raw/orders",
            "dataset",
            pipeline,
            {
                "kind": "Flat file (extract snapshot)",
                "description": "Raw full snapshot written by the extract phase.",
            },
        ),
        _node(
            "cdc_orders",
            "Phase 2\ncdc_orders.mp\n(4 partitions)",
            "graph",
            pipeline,
            {
                "phase": 2,
                "pset": "orders_cdc.pset",
                "partitions": 4,
                "description": (
                    "Hash-based CDC: MD5 of non-key columns; compares current "
                    "extract vs previous snapshot; classifies INSERT/UPDATE/DELETE."
                ),
                "key_columns": ["order_id"],
                "engine": "graphs/cdc_processor.py (CDCProcessor)",
            },
        ),
        _node(
            "delta_orders",
            "/data/cdc/orders/delta",
            "dataset",
            pipeline,
            {
                "kind": "Flat file (delta rows)",
                "description": "INSERT/UPDATE/DELETE delta rows; unchanged rows filtered out.",
            },
        ),
        _node(
            "load_staging_orders",
            "Phase 3\nload_staging_orders.mp\n(MERGE)",
            "graph",
            pipeline,
            {
                "phase": 3,
                "pset": "orders_staging.pset",
                "description": "MERGE deltas into STAGING.ORDERS by order_id.",
                "load_mode": "MERGE",
                "dml_file": "dml/order_items.dml",
                "reject_path": "/data/rejects/orders",
                "batch_size": 50000,
                "max_errors": 100,
                "sla_minutes": 30,
            },
        ),
        _node(
            "stg_orders",
            "Teradata\nSTAGING.ORDERS",
            "target_table",
            pipeline,
            {
                "system": "Teradata (staging)",
                "dml_file": "dml/order_items.dml",
                "merge_key": "order_id",
                "column_lineage": ORDERS_COLUMN_LINEAGE,
            },
        ),
        _node(
            "rejects_orders",
            "/data/rejects/orders",
            "reject",
            pipeline,
            {
                "kind": "Reject path",
                "description": "Rows failing validation during the MERGE (REJECT_PATH).",
            },
        ),
        _node(
            "prod_rollover_orders",
            "Phase 4\nprod_rollover_orders.mp",
            "graph",
            pipeline,
            {
                "phase": 4,
                "pset": "orders_prod.pset",
                "description": "Swap/promote staging into production (Teradata DW).",
            },
        ),
        _node(
            "prod_orders",
            "Teradata DW\nProduction Orders",
            "prod_table",
            pipeline,
            {
                "system": "Teradata DW (production)",
                "description": "Final production orders table.",
            },
        ),
    ]

    edges = [
        _edge(
            "ora_orders",
            "extract_orders",
            pipeline,
            "1:1",
            "Full snapshot extraction of order_id, item_count, item_names[], "
            "item_quantities[], order_status.",
        ),
        _edge("extract_orders", "raw_orders", pipeline, "1:1", "Write raw snapshot."),
        _edge("raw_orders", "cdc_orders", pipeline, "1:1", "Read current snapshot for CDC."),
        _edge(
            "cdc_orders",
            "delta_orders",
            pipeline,
            "N:1",
            "Partitioned (4). Emit INSERT/UPDATE/DELETE delta rows.",
        ),
        _edge("delta_orders", "load_staging_orders", pipeline, "1:1", "Read delta rows."),
        _edge(
            "load_staging_orders",
            "stg_orders",
            pipeline,
            "1:1",
            "MERGE by order_id (upsert).",
        ),
        _edge(
            "load_staging_orders",
            "rejects_orders",
            pipeline,
            "1:N",
            "Rows failing validation written to reject path.",
            kind="reject",
        ),
        _edge("stg_orders", "prod_rollover_orders", pipeline, "1:1", "Read staging for rollover."),
        _edge(
            "prod_rollover_orders",
            "prod_orders",
            pipeline,
            "1:1",
            "Swap/promote staging to production.",
        ),
    ]
    return {"nodes": nodes, "edges": edges}


def build_customer_pipeline() -> Dict[str, List[Dict[str, Any]]]:
    """Customer CDC Pipeline (JOB_CUSTOMER_CDC)."""
    pipeline = "customer_cdc"
    nodes = [
        _node(
            "ora_customer",
            "Oracle\nCustomer Source",
            "source_table",
            pipeline,
            {
                "system": "Oracle (ORACLE_PROD)",
                "role": "Source system",
                "columns": ["customer_id", "name", "address", "phone", "email", "status"],
            },
        ),
        _node(
            "snapshot_customer",
            "Step 1\nsnapshot_customer.mp",
            "graph",
            pipeline,
            {
                "step": 1,
                "pset": "customer_snapshot.pset",
                "description": "Snapshot current source state.",
                "engine": "graphs/cdc_processor.py",
            },
        ),
        _node(
            "curr_snap",
            "/data/snapshots/\ncustomer/current",
            "dataset",
            pipeline,
            {"kind": "Snapshot (current)", "description": "Full snapshot of current source state."},
        ),
        _node(
            "prev_snap",
            "/data/snapshots/\ncustomer/previous",
            "dataset",
            pipeline,
            {"kind": "Snapshot (previous)", "description": "Prior cycle snapshot for comparison."},
        ),
        _node(
            "cdc_detect_customer",
            "Step 2\ncdc_detect_customer.mp\n(8 partitions)",
            "graph",
            pipeline,
            {
                "step": 2,
                "pset": "customer_cdc.pset",
                "partitions": 8,
                "description": "Row-hash (MD5) comparison of current vs previous snapshot.",
                "key_columns": ["customer_id"],
                "hash_columns": ["customer_id", "name", "address", "phone", "email", "status"],
                "engine": "graphs/cdc_processor.py (CDCProcessor)",
            },
        ),
        _node(
            "cdc_out_customer",
            "/data/cdc/customer",
            "dataset",
            pipeline,
            {"kind": "Flat file (delta)", "description": "INSERT/UPDATE/DELETE delta files."},
        ),
        _node(
            "apply_customer",
            "Step 3\napply_customer_changes.mp",
            "graph",
            pipeline,
            {
                "step": 3,
                "pset": "customer_apply.pset",
                "description": "Apply INSERT/UPDATE/DELETE deltas to STAGING.CUSTOMER_MASTER.",
            },
        ),
        _node(
            "audit_customer",
            "Step 4\naudit_customer_changes.mp",
            "graph",
            pipeline,
            {
                "step": 4,
                "pset": "customer_audit.pset",
                "description": "Write change audit trail with RUN_TIMESTAMP; retained 90 days.",
                "retention_days": 90,
            },
        ),
        _node(
            "stg_customer",
            "Teradata\nSTAGING.CUSTOMER_MASTER",
            "target_table",
            pipeline,
            {
                "system": "Teradata (staging)",
                "dml_file": "dml/customer.dml, dml/customer_address.dml",
                "merge_key": "customer_id",
                "column_lineage": CUSTOMER_COLUMN_LINEAGE,
            },
        ),
        _node(
            "audit_tbl",
            "Teradata\nAUDIT.CUSTOMER_CHANGES",
            "audit_table",
            pipeline,
            {
                "system": "Teradata (audit)",
                "description": (
                    "Change log: change_type, timestamp, affected key, before/after "
                    "values. Schema inferred (no committed DML)."
                ),
            },
        ),
    ]

    edges = [
        _edge(
            "ora_customer",
            "snapshot_customer",
            pipeline,
            "1:1",
            "Snapshot of customer_id, name, address, phone, email, status.",
        ),
        _edge("snapshot_customer", "curr_snap", pipeline, "1:1", "Write current snapshot."),
        _edge("curr_snap", "cdc_detect_customer", pipeline, "1:1", "Read current snapshot."),
        _edge(
            "prev_snap",
            "cdc_detect_customer",
            pipeline,
            "1:1",
            "Read previous snapshot for comparison.",
        ),
        _edge(
            "cdc_detect_customer",
            "cdc_out_customer",
            pipeline,
            "N:1",
            "Partitioned (8). MD5 row-hash comparison -> INSERT/UPDATE/DELETE.",
        ),
        _edge("cdc_out_customer", "apply_customer", pipeline, "1:1", "Read deltas."),
        _edge("cdc_out_customer", "audit_customer", pipeline, "1:1", "Read deltas for audit."),
        _edge(
            "apply_customer",
            "stg_customer",
            pipeline,
            "1:1",
            "Apply deltas (MERGE by customer_id).",
        ),
        _edge(
            "audit_customer",
            "audit_tbl",
            pipeline,
            "1:N",
            "One audit row per changed column/row (change log + timestamp).",
        ),
    ]
    return {"nodes": nodes, "edges": edges}


def build_graph() -> Dict[str, Any]:
    orders = build_orders_pipeline()
    customer = build_customer_pipeline()

    nodes = orders["nodes"] + customer["nodes"]
    edges = orders["edges"] + customer["edges"]

    return {
        "schema_version": "1.0",
        "title": "Ab Initio ETL -- End-to-End Data Lineage",
        "description": (
            "Node/edge lineage for the Daily Orders Pipeline and the Customer CDC "
            "Pipeline, derived from the markdown artifacts in lineage/."
        ),
        "sources": [
            "lineage/graph_lineage.md",
            "lineage/column_lineage.md",
            "lineage/lineage_diagram.md",
            "lineage/impact_analysis.md",
            "lineage/ANALYSIS_NOTES.md",
            "dml/order_items.dml",
        ],
        "node_types": NODE_TYPES,
        "pipelines": {
            "daily_orders": {
                "name": "Daily Orders Pipeline",
                "trigger": "AutoSys job JOB_DAILY_ORDERS_LOAD (daily)",
                "orchestration": "scripts/run_daily_orders.ksh",
                "engine": "graphs/parallel_loader.py",
            },
            "customer_cdc": {
                "name": "Customer CDC Pipeline",
                "trigger": "AutoSys job JOB_CUSTOMER_CDC (every 4 hours)",
                "orchestration": "scripts/run_customer_cdc.ksh",
                "engine": "graphs/cdc_processor.py",
            },
        },
        "nodes": nodes,
        "edges": edges,
    }


def main() -> None:
    here = os.path.dirname(os.path.abspath(__file__))
    out_path = os.path.join(here, "lineage_graph.json")
    graph = build_graph()
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(graph, fh, indent=2)
        fh.write("\n")
    print(
        "Wrote {path}: {n} nodes, {e} edges across {p} pipelines.".format(
            path=out_path,
            n=len(graph["nodes"]),
            e=len(graph["edges"]),
            p=len(graph["pipelines"]),
        )
    )


if __name__ == "__main__":
    main()
