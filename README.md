# Contoso Modern Data Platform : Metadata-Driven Ingestion Framework

A proof-of-concept metadata-driven ingestion framework built on **Databricks** and **Delta Lake**, demonstrating how a single reusable pipeline can automatically ingest hundreds of data sources without any code changes per source.

---

## Overview

Contoso is a traditional enterprise with data spread across ERP systems, transactional databases, and OLAP cubes. This PoC shows how a modern data platform can unify these sources using a metadata-driven approach : where adding a new data source is as simple as inserting one row into a configuration table.

### Architecture

```
Source Systems (ERP / Transactions / OLAP Cube)
        │
        ▼
Metadata-Driven Ingestion Framework (Databricks / PySpark)
        │
        ├──► RAW Zone : contoso_raw    (Bronze | Delta | Append-only)
        │
        └──► DataHub Zone : contoso_hub (Silver | Delta | MERGE / Upsert)
```

### Key Capabilities

- **Metadata-driven** : all source configuration lives in a control table; zero pipeline code changes to onboard a new source
- **Incremental ingestion** : watermark-based extraction loads only new/changed records
- **Idempotent** : Delta MERGE ensures re-running the pipeline never creates duplicates
- **Observable** : every pipeline run is logged with source name, timestamp, and record count
- **Fault-tolerant** : watermark is updated only after a successful write; failed runs safely re-process on the next execution

---

## Repository Structure

```
├── 01_setup.ipynb               # Initialize databases and zones
├── 02_create_sources.ipynb      # Simulate enterprise source systems
├── 03_metadata_system.ipynb     # Build metadata control tables
├── 04_ingestion_framework.ipynb # Core ingestion engine (run this to execute the pipeline)
└── README.md
```

---

## Notebooks

### 01 : Setup
Creates the three logical database zones in Databricks:

| Database | Zone | Purpose |
|---|---|---|
| `contoso` | Control | Source systems and metadata tables |
| `contoso_raw` | Bronze | Raw data as received : append-only, immutable |
| `contoso_hub` | Silver | Curated Delta tables : upserted and trusted |

### 02 : Source Systems
Simulates three enterprise source types:

| Source | Type | Watermark Column |
|---|---|---|
| `src_customers` | ERP system | `customer_id` |
| `src_orders` | Transactional system | `order_id` |
| `src_sales_cube` | OLAP cube (aggregated) | `country` |

> In production, these would be replaced with real JDBC connections to SAP, Oracle, or Azure Analysis Services (XMLA endpoint for the OLAP cube). The ingestion logic remains identical.

### 03 : Metadata System
Builds the three control tables that drive the framework:

**`metadata_sources`** : one row per registered source
| Column | Description |
|---|---|
| `source_table` | Table name in the `contoso` database |
| `primary_key` | Used for Delta MERGE (upsert key) |
| `watermark_column` | Column used to filter new records |

**`metadata_watermarks`** : tracks the last processed value per source
| Column | Description |
|---|---|
| `source_table` | Source identifier |
| `last_value` | Highest watermark value from the previous run |

**`pipeline_ingestion_history`** : operational log of every pipeline execution
| Column | Description |
|---|---|
| `pipeline_name` | Name of the pipeline |
| `source_table` | Source that was processed |
| `load_timestamp` | When the run executed |
| `records_loaded` | How many records were ingested |

### 04 : Ingestion Framework (Core Engine)
The heart of the PoC. A single Python loop reads all rows from `metadata_sources` and for each source executes the full pipeline:

1. **Read metadata** : fetch all registered sources
2. **Get watermark** : look up `last_value` for this source
3. **Incremental extract** : `SELECT * FROM source WHERE watermark_col > last_value`
4. **Write to RAW** : append new records to `contoso_raw` (Bronze)
5. **Update watermark** : MERGE new max value back into `metadata_watermarks`
6. **MERGE into DataHub** : upsert into `contoso_hub` (Silver) using Delta MERGE
7. **Log history** : insert execution record into `pipeline_ingestion_history`

---

## How to Run

### Prerequisites
- Databricks workspace (Free Edition or higher)
- Databricks SQL Warehouse or cluster with DBR 11.x+
- No external dependencies : all data is simulated within Databricks

### Execution Order
Run the notebooks **sequentially** in a Databricks workspace:

```
01_setup  →  02_create_sources  →  03_metadata_system  →  04_ingestion_framework
```

### Adding a New Source (Zero Code Change Demo)
To demonstrate the metadata-driven design, register a new source by running:

```sql
-- Register in metadata_sources
INSERT INTO contoso.metadata_sources VALUES ('src_products', 'product_id', 'product_id');

-- Initialise watermark
INSERT INTO contoso.metadata_watermarks VALUES ('src_products', '0');
```

Re-run `04_ingestion_framework` : the new source is automatically picked up and ingested.

---

## Design Decisions

**Why append mode for RAW (Bronze)?**
The RAW zone is an immutable historical record. Every record that ever arrived is preserved. This enables reprocessing and full auditability.

**Why Delta MERGE for DataHub (Silver)?**
MERGE (upsert) means the pipeline is idempotent : safe to re-run without creating duplicates. It also handles source record updates correctly: if a customer's data changes in the ERP, the hub reflects the latest version.

**Why STRING for `last_value` in the watermark table?**
It allows a single column to hold integer IDs, timestamps, or string keys across different source types. In production this would be extended with a `watermark_type` column (INTEGER / TIMESTAMP / STRING) for explicit casting.

**Why not Structured Streaming?**
The source systems (ERP, OLAP cube) are batch-oriented, not event-driven. Watermark-based micro-batch ingestion is the appropriate pattern here. For real-time sources (e.g. Kafka, Event Hub), Structured Streaming with Auto Loader would be used : the metadata design would remain the same.

---

## Production Roadmap

| Enhancement | Description |
|---|---|
| Real source connections | Add `connection_string` and `source_type` columns to `metadata_sources` for JDBC/API connectivity |
| ADF orchestration | Wrap notebooks in Azure Data Factory pipeline activities for scheduling, retry logic, and alerting |
| Load type control | Add `load_type` column (FULL / INCREMENTAL) per source |
| Late-arriving data | Add configurable lookback window to the watermark filter |
| Schema evolution | Leverage Delta's `mergeSchema` option to handle source schema changes automatically |
| Data quality | Add Great Expectations or Databricks expectations between Bronze and Silver |
| Gold layer | Aggregate Silver tables into business-level Gold tables for reporting |

---

## Tech Stack

| Component | Technology |
|---|---|
| Compute | Databricks (PySpark + SQL) |
| Storage format | Delta Lake |
| Bronze layer | Delta : append mode |
| Silver layer | Delta : MERGE / upsert |
| Orchestration (PoC) | Databricks notebooks (sequential) |
| Orchestration (production) | Azure Data Factory |
| Metadata store | Delta tables in `contoso` database |
