# CEX Data Lakehouse Architecture

## Executive Summary

This document describes the architecture of the **CEX Analytics Data Lakehouse**, a modern data platform for a cryptocurrency exchange. The platform processes transaction data, enriches it with real-time market rates from Binance, and provides analytics-ready datasets for business intelligence.

**Key Architectural Decisions:**

| Decision                | Choice                                                     | Rationale                                                      |
| ----------------------- | ---------------------------------------------------------- | -------------------------------------------------------------- |
| **Schema Design**       | Star Schema                                                | Simple, optimized for BI queries, sufficient for current scope |
| **Table Format**        | Apache Iceberg                                             | WAP pattern, ACID transactions, multi-engine support           |
| **Orchestration**       | Dagster                                                    | Asset-first, native partitioning, excellent dbt integration    |
| **SCD Strategy**        | Functional DE (Datestamping)                               | Simple joins, parallel backfills, idempotent                   |
| **dbt Materialization** | Staging: View, Intermediate: Ephemeral, Marts: Incremental | Cost-effective, query-optimized                                |

---

## Table of Contents

1. [Business Requirements](#business-requirements)
2. [Data Model Design](#data-model-design)
3. [dbt Project Structure](#dbt-project-structure)
4. [Production Platform: Apache Iceberg](#production-platform-apache-iceberg)
5. [Orchestration: Dagster](#orchestration-dagster)
6. [Directory Structure](#directory-structure)

---

## Business Requirements

### Core Analytics Use Cases

1. **📊 Transaction Volume Analysis**

   - Calculate total trading volume (in USD) by day, month, and quarter
   - Track trends and period-over-period comparisons
   - Segment by transaction type (buy/sell/crypto-to-crypto)

2. **👤 KYC-based Transaction Analysis**

   - Query all completed transactions grouped by user KYC level
   - Support compliance and risk analysis

3. **⏳ Historical KYC Tracking (Critical)**
   - When analyzing past transactions, show the user's KYC level **at the time of the transaction**
   - Not the current KYC level — this is essential for compliance audits

### Data Sources

| Source         | Description                    | Ingestion Pattern  | Format        |
| -------------- | ------------------------------ | ------------------ | ------------- |
| `transactions` | Trade history                  | T-1 daily batch    | CSV → Parquet |
| `users`        | User profiles with KYC         | T-1 daily snapshot | CSV → Parquet |
| `kline_rates`  | Hourly USDT rates from Binance | H-1 hourly via API | Parquet       |

---

## Data Model Design

### Star Schema vs. Snowflake Schema

For a CEX data lakehouse, we evaluated two schema designs:

| Aspect                | Star Schema                     | Snowflake Schema                   |
| --------------------- | ------------------------------- | ---------------------------------- |
| **Complexity**        | Simple, denormalized dimensions | Normalized dimensions, more tables |
| **Query Performance** | Fewer joins, faster             | More joins, slower                 |
| **Storage**           | Higher (denormalized)           | Lower (normalized)                 |
| **Maintenance**       | Easier                          | More complex                       |
| **Best For**          | BI dashboards, simple analytics | Complex hierarchies, audit trails  |

### Our Choice: Star Schema

For this CEX analytics platform, **Star Schema** is the right choice because:

1. **Simple Entity Relationships**: Our dimensions (`dim_users`, `dim_calendar`) don't have deep hierarchies
2. **BI-Optimized**: Dashboards and reports benefit from fewer joins
3. **Scalability**: Modern columnar storage (Iceberg/Parquet) handles denormalization efficiently
4. **KYC Tracking**: Our Functional DE approach handles historical state without complex SCD structures

> **Note on Snowflake Schema**: If we expanded to track user address hierarchies (country → state → city), exchange fee tiers, or complex product catalogs, we might consider snowflake. For now, star schema provides the simplicity we need.

### Model Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           STAR SCHEMA                                       │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│                        ┌─────────────────┐                                  │
│                        │  dim_calendar   │                                  │
│                        │  (date spine)   │                                  │
│                        └────────┬────────┘                                  │
│                                 │                                           │
│     ┌─────────────────┐        │         ┌─────────────────┐                │
│     │   dim_users     │        │         │  agg_volume_*   │                │
│     │ (daily snapshot)│        │         │  (aggregates)   │                │
│     └────────┬────────┘        │         └─────────────────┘                │
│              │                 │                   ▲                        │
│              │       ┌─────────┴─────────┐         │                        │
│              └──────►│ fct_transactions  │─────────┘                        │
│                      │  (fact table)     │                                  │
│                      └───────────────────┘                                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Tables Overview

| Table                       | Type            | Materialization | Description                             |
| --------------------------- | --------------- | --------------- | --------------------------------------- |
| `dim_calendar`              | Dimension       | Table           | Date spine with time attributes         |
| `dim_users`                 | Dimension (SCD) | Incremental     | Daily user snapshots for historical KYC |
| `fct_transactions`          | Fact            | Incremental     | Core transaction data with USD values   |
| `fct_transactions_with_kyc` | View            | View            | Denormalized view with historical KYC   |
| `agg_volume_daily`          | Aggregate       | Table           | Daily volume metrics                    |
| `agg_volume_monthly`        | Aggregate       | Table           | Monthly volume with MoM                 |
| `agg_volume_quarterly`      | Aggregate       | Table           | Quarterly volume with QoQ               |
| `agg_user_volume_monthly`   | Aggregate       | Table           | Per-user monthly volume                 |

---

## dbt Project Structure

### Three-Layer Architecture

```
dbt/models/
├── staging/           # Bronze: Raw data cleaning
│   ├── stg_transactions.sql   (view)
│   ├── stg_users.sql          (view)
│   └── stg_rates.sql          (view)
│
├── intermediate/      # Silver: Business logic
│   ├── int_users_snapshot.sql       (ephemeral)
│   └── int_transactions_enriched.sql (ephemeral)
│
└── marts/             # Gold: Analytics-ready
    ├── dim_calendar.sql              (table)
    ├── dim_users.sql                 (incremental)
    ├── fct_transactions.sql          (incremental)
    ├── fct_transactions_with_kyc.sql (view)
    ├── agg_volume_daily.sql          (table)
    ├── agg_volume_monthly.sql        (table)
    ├── agg_volume_quarterly.sql      (table)
    └── agg_user_volume_monthly.sql   (table)
```

### Materialization Strategy

| Layer                  | Materialization | Why                                                            |
| ---------------------- | --------------- | -------------------------------------------------------------- |
| **Staging**            | `view`          | No storage cost; type casting is cheap; always reflects source |
| **Intermediate**       | `ephemeral`     | Compiled as CTEs; no storage; pure transformation logic        |
| **Marts (dims/facts)** | `incremental`   | Partitioned by `report_date`; efficient daily updates          |
| **Marts (aggregates)** | `table`         | Snapshot tables; fully rebuilt each run for consistency        |

### Key dbt Variables

```yaml
# dbt_project.yml
vars:
  # Passed from Dagster orchestrator
  end_date: "{{ modules.datetime.date.today().isoformat() }}"
```

The `end_date` variable serves as the `report_date` for:

- Daily user snapshots (`dim_users.report_date`)
- Transaction partitioning (`fct_transactions.report_date`)
- Incremental filtering

---

## Production Platform: Apache Iceberg

### Why Apache Iceberg?

For a production CEX data lakehouse, we recommend **Apache Iceberg** as the table format:

| Feature                       | Benefit for CEX                                             |
| ----------------------------- | ----------------------------------------------------------- |
| **ACID Transactions**         | Consistent reads during writes; critical for financial data |
| **Write-Audit-Publish (WAP)** | Stage changes in branches; validate before promoting        |
| **Time Travel**               | Query data as of any point; compliance and debugging        |
| **Schema Evolution**          | Add columns without rewriting data                          |
| **Partition Evolution**       | Change partitioning strategy without rewrites               |
| **Multi-Engine Support**      | Query from Spark, Trino, DuckDB, Flink                      |

### WAP Pattern for Data Quality

The Write-Audit-Publish pattern is particularly valuable for CEX:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    WRITE-AUDIT-PUBLISH WORKFLOW                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  1. WRITE (Branch)                                                          │
│     ┌─────────────────────────────────────────────────────────────────┐    │
│     │  CREATE BRANCH audit_2025_05_10 IN iceberg.fct_transactions     │    │
│     │  INSERT INTO fct_transactions (BRANCH audit_2025_05_10) ...     │    │
│     └─────────────────────────────────────────────────────────────────┘    │
│                               │                                             │
│                               ▼                                             │
│  2. AUDIT (Validate)                                                        │
│     ┌─────────────────────────────────────────────────────────────────┐    │
│     │  Run data quality checks against the branch:                    │    │
│     │  - Row count validation                                         │    │
│     │  - Null checks on critical columns                             │    │
│     │  - USD value sanity checks (no negative values)                │    │
│     │  - Referential integrity with dim_users                        │    │
│     └─────────────────────────────────────────────────────────────────┘    │
│                               │                                             │
│                               ▼                                             │
│  3. PUBLISH (Promote)                                                       │
│     ┌─────────────────────────────────────────────────────────────────┐    │
│     │  If all checks pass:                                            │    │
│     │  ALTER TABLE fct_transactions EXECUTE fast_forward('main',      │    │
│     │                                      'audit_2025_05_10')        │    │
│     │  If checks fail:                                                │    │
│     │  DROP BRANCH audit_2025_05_10 → Alert on-call                  │    │
│     └─────────────────────────────────────────────────────────────────┘    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Deployment Options

#### Option A: AWS (Recommended for most teams)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         AWS DEPLOYMENT                                       │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────────────────────┐     │
│  │   Dagster   │───►│   AWS EMR   │───►│  S3 + AWS Glue Catalog     │     │
│  │   Cloud     │    │ (Spark/dbt) │    │  (Iceberg Tables)          │     │
│  └─────────────┘    └─────────────┘    └─────────────────────────────┘     │
│                                                │                            │
│                                                ▼                            │
│                                        ┌─────────────┐                      │
│                                        │   Athena    │                      │
│                                        │ (Analytics) │                      │
│                                        └─────────────┘                      │
│                                                                             │
│  Components:                                                                │
│  - Dagster Cloud: Orchestration (or self-hosted on ECS/EKS)               │
│  - AWS EMR: dbt-spark or dbt-athena execution                             │
│  - AWS Glue: Iceberg catalog (metastore)                                  │
│  - Amazon S3: Data storage (Iceberg data files)                           │
│  - Amazon Athena: Serverless queries for BI tools                         │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

#### Option B: Databricks (Enterprise teams)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       DATABRICKS DEPLOYMENT                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────┐    ┌─────────────────────────────────────────────────┐    │
│  │   Dagster   │───►│              Databricks                         │    │
│  │   Cloud     │    │  ┌─────────────┐    ┌─────────────────────────┐ │    │
│  └─────────────┘    │  │   Unity     │    │   Databricks SQL       │ │    │
│                     │  │   Catalog   │    │   Warehouse            │ │    │
│                     │  │  (Iceberg)  │    │  (dbt execution)       │ │    │
│                     │  └─────────────┘    └─────────────────────────┘ │    │
│                     └─────────────────────────────────────────────────┘    │
│                                                                             │
│  Components:                                                                │
│  - Dagster Cloud: Orchestration with dagster-databricks integration       │
│  - Unity Catalog: Native Iceberg support with governance                  │
│  - Databricks SQL: dbt-databricks execution + BI queries                  │
│  - Delta Lake: Alternative to Iceberg (Unity Catalog supports both)       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### dbt Configuration for Iceberg

```yaml
# profiles.yml (production)
cex_analytics:
  target: prod
  outputs:
    prod:
      type: athena # or databricks, spark
      s3_staging_dir: s3://cex-lakehouse-staging/
      region_name: ap-southeast-1
      database: cex_analytics
      work_group: primary

      # Iceberg-specific settings
      table_type: iceberg
      s3_data_dir: s3://cex-lakehouse-data/
      s3_data_naming: schema_table_unique
```

```sql
-- Iceberg materialization in dbt (marts layer)
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',  -- or 'insert_overwrite' for partitions
        unique_key=['txn_id', 'report_date'],
        table_type='iceberg',
        partitioned_by=['report_date'],
        format='parquet'
    )
}}
```

---

## Orchestration: Dagster

### Why Dagster?

| Feature               | Benefit                                                        |
| --------------------- | -------------------------------------------------------------- |
| **Asset-First**       | Models data lineage naturally; matches dbt's ref() paradigm    |
| **Native Partitions** | `DailyPartitionsDefinition` aligns with our datestamp approach |
| **dbt Integration**   | `DbtProjectComponent` auto-creates assets from dbt manifest    |
| **Local Development** | `dagster dev` for rapid iteration                              |
| **Backfill UI**       | One-click parallel backfills by partition                      |

### Current Setup

```
src/etl_cex/
├── definitions.py           # Dagster entry point
├── defs/
│   ├── dbt_ingest/
│   │   ├── defs.yaml        # DbtProjectComponent config
│   │   └── template_vars.py # Partition definitions
│   └── schedules.py         # Daily 2AM schedule
├── components/
│   └── incremental_dbt_component.py
└── rates_ingestion/         # Binance API client
    ├── client.py
    ├── analyzer.py
    └── ingester.py
```

### Asset Graph

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        DAGSTER ASSET LINEAGE                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  SOURCES (External)                                                         │
│  ──────────────────                                                        │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────┐                    │
│  │transactions │  │    users    │  │   kline_rates   │                    │
│  │   (csv)     │  │   (csv)     │  │   (parquet)     │                    │
│  └──────┬──────┘  └──────┬──────┘  └────────┬────────┘                    │
│         │                │                   │                             │
│  STAGING (dbt views)                                                       │
│  ───────────────────                                                       │
│         │                │                   │                             │
│         ▼                ▼                   ▼                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────┐                    │
│  │    stg_     │  │    stg_     │  │    stg_rates    │                    │
│  │transactions │  │   users     │  │                 │                    │
│  └──────┬──────┘  └──────┬──────┘  └────────┬────────┘                    │
│         │                │                   │                             │
│  INTERMEDIATE (ephemeral CTEs)                                             │
│  ─────────────────────────────                                            │
│         │                │                   │                             │
│         ▼                ▼                   │                             │
│  ┌─────────────────────────────────────────────────────────────────┐      │
│  │              int_transactions_enriched                          │      │
│  │              (joins rates, calculates USD value)                │      │
│  └────────────────────────────┬────────────────────────────────────┘      │
│                               │                                            │
│  MARTS (incremental tables)                                               │
│  ──────────────────────────                                              │
│                               │                                            │
│         ┌─────────────────────┼─────────────────────┐                     │
│         │                     │                     │                     │
│         ▼                     ▼                     ▼                     │
│  ┌─────────────┐       ┌───────────────┐    ┌─────────────┐              │
│  │ dim_calendar│       │fct_transactions│    │  dim_users  │              │
│  └─────────────┘       └───────┬───────┘    └─────────────┘              │
│                                │                                          │
│  AGGREGATES (snapshot tables)                                             │
│  ────────────────────────────                                            │
│         ┌──────────────────────┼──────────────────────┐                   │
│         │                      │                      │                   │
│         ▼                      ▼                      ▼                   │
│  ┌─────────────┐        ┌─────────────┐       ┌─────────────┐            │
│  │ agg_volume_ │        │ agg_volume_ │       │ agg_user_   │            │
│  │   daily     │        │   monthly   │       │volume_monthly│           │
│  └─────────────┘        └─────────────┘       └─────────────┘            │
│                                                                           │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Daily Schedule Configuration

```python
# src/etl_cex/defs/schedules.py

@dg.schedule(
    cron_schedule="0 2 * * *",     # Daily at 2:00 AM UTC
    target=dg.AssetSelection.groups("dbt_models"),
    execution_timezone="UTC",
)
def daily_dbt_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    """
    T-1 Pattern: Process yesterday's data

    Timeline:
    - 02:00 UTC May 11 → Process partition 2025-05-10
    - dbt receives: --vars '{"end_date": "2025-05-10"}'
    """
    partition_date = (context.scheduled_execution_time - timedelta(days=1)).strftime("%Y-%m-%d")

    return dg.RunRequest(
        partition_key=partition_date,
        tags={"partition_date": partition_date},
    )
```

### Task Dependencies

```yaml
# src/etl_cex/defs/dbt_ingest/defs.yaml

type: etl_cex.components.incremental_dbt_component.IncrementalDbtProjectComponent

attributes:
  project: "{{ context.project_root }}/dbt"
  cli_args:
    - build
    - --vars:
      end_date: "{{ partition_time_window.end.strftime('%Y-%m-%d') }}"

post_processing:
  assets:
    - target: "*"
      attributes:
        partitions_def: "{{ daily_partitions_def }}"
```

---

## Solving the Historical KYC at Transaction Time

**Solution**: Functional Data Engineering with daily user snapshots

```sql
-- The magic: Simple equality join on report_date
-- NOT a complex SCD Type 2 range join!

SELECT
    t.txn_id,
    t.user_id,
    t.created_at as transaction_time,
    t.usd_value,
    u.kyc_level as kyc_level_at_transaction  -- Historical KYC!
FROM fct_transactions t
JOIN dim_users u
    ON t.user_id = u.user_id
    AND t.report_date = u.report_date  -- Date equality join
WHERE t.user_id = 117973;
```

**Why This Works:**

1. `dim_users` stores a snapshot of every user every day
2. Each snapshot is tagged with `report_date`
3. Transactions join on `report_date`, getting the user state **as of that day**
4. If a user was KYC Level 1 in May and Level 3 in August:
   - May transactions show `kyc_level_at_transaction = 1`
   - August transactions show `kyc_level_at_transaction = 3`

**Compared to SCD Type 2:**

| Aspect           | SCD Type 2               | Functional DE (Ours)     |
| ---------------- | ------------------------ | ------------------------ |
| Query Complexity | Range joins with BETWEEN | Simple equality join     |
| Performance      | Slow (range scans)       | Fast (partition pruning) |
| Backfill         | Sequential, error-prone  | Parallel, idempotent     |
| Storage          | Lower                    | Higher (daily snapshots) |
| Correctness      | Easy to get wrong        | Hard to get wrong        |

## Directory Structure

```
etl-cex/
├── src/etl_cex/
│   ├── __init__.py
│   ├── definitions.py              # Dagster entry point
│   ├── components/
│   │   └── incremental_dbt_component.py
│   ├── defs/
│   │   ├── dbt_ingest/
│   │   │   ├── defs.yaml           # DbtProjectComponent config
│   │   │   └── template_vars.py    # Partition definitions
│   │   └── schedules.py            # Daily 2AM schedule
│   └── rates_ingestion/            # Binance API client
│       ├── __init__.py
│       ├── config.py
│       ├── client.py
│       ├── analyzer.py
│       ├── ingester.py
│       └── models.py
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/                # Bronze: views
│   │   │   ├── stg_transactions.sql
│   │   │   ├── stg_users.sql
│   │   │   └── stg_rates.sql
│   │   ├── intermediate/           # Silver: ephemeral
│   │   │   ├── int_users_snapshot.sql
│   │   │   └── int_transactions_enriched.sql
│   │   └── marts/                  # Gold: incremental/table
│   │       ├── dim_calendar.sql
│   │       ├── dim_users.sql
│   │       ├── fct_transactions.sql
│   │       ├── fct_transactions_with_kyc.sql
│   │       ├── agg_volume_daily.sql
│   │       ├── agg_volume_monthly.sql
│   │       ├── agg_volume_quarterly.sql
│   │       └── agg_user_volume_monthly.sql
│   ├── macros/
│   │   └── str_to_date.sql
│   └── etc/
│       └── dbdiagram_definition.txt
│
├── data/                           # Source data (development)
│   ├── transactions.csv
│   └── users.csv
│
├── output/                         # Ingested data
│   └── raw_rates/
│       └── klines_latest.parquet
│
├── scripts/
│   └── raw_rates.py                # CLI for manual ingestion
│
├── pyproject.toml
├── README.md
└── ARCHITECTURE.md                 # This document
```

---

## Summary

This architecture provides a production-ready data lakehouse for CEX analytics:

1. **Star Schema** optimized for BI queries and simple enough for current requirements
2. **Apache Iceberg** for ACID transactions, WAP pattern, and multi-engine support
3. **Dagster** for asset-first orchestration with native partitioning
4. **Functional Data Engineering** for simple, correct historical KYC tracking
5. **dbt** with appropriate materializations for each layer

The design prioritizes **simplicity** and **correctness** over premature optimization, while providing a clear upgrade path to more complex schemas (snowflake) or additional data quality workflows (WAP) as the platform matures.
