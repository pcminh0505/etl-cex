# dbt Project Design

## Analytical use-cases

### 1. Aggregated trading volume by time period

Original (vague) requirement: "Analyze total transaction volume (in USD) by day/month/quarter"

Practical use cases: with possible unique `entity`:

- kyc_level
- user_id
- trading_pair
- symbol
- ...

### 2. Transactions with user's kyc level

Original (vague) requirement: "Query `completed` transactions completed by users at each/which `kyc_level`

Analysis:

- Transaction `status` (completed, cancelled,...) is already included in the source transaction table
- Need to join with user's `kyc_level`

### 3. Point-in-time `kyc_level`

Time-travel query is a hard requirement for this analytical purpose. When quering/seeing a transaction in the past, analyst should be able to query the correct `kyc_level` at the time the transaction was made.

## Assumption

Data freshness of all tables are T-1 (since we run it daily). Assuming that we're pulling the data from the OLTP database (Postgres or similar for application runtime).

- `transactions` data is newly generated everyday with new `txn_id`. Every row is a transaction and immutable. Every time we read the source, it can have existing and new data, including late-arrival data.
- `users` source is the snapshot of all current user. Every row is a user and **mutable**, changes will be captured by the `updated_at` column.

USD-rate simplified calculation: Since we're getting the 1h Klines from external source, the estimated quote of a transaction will be trunc to `open_time` hour, using the `close_price` as rate.

## Solution Design

### Minimal acceptable deliverables

3 tables for the final data mart

- `fct_transactions`: the enriched transactions data (1 row is 1 transaction) with these key columns and relationship:
  - `txn_id`: unique id
  - `status`: inherit from the source to address #2 use case
  - `usd_value`: the size of transaction in USD value (enriched with the prepared `raw_rates` by upstream ingestion task)
  - `user_id`: foreign key to hold relationship with user's table
  - `report_date`: the date we run the pipeline
  - and other original transaction metadata
- `dim_users`: the daily snapshot of user's attributes state (currently only `kyc_level`). 1 row is 1 user:
  - `user_id`: unique id, link to `fct_transactions`
  - `kyc_level`: observed at the time we run the pipeline
  - `report_date`: the date we run the pipeline
  - and other original users metadata
- `dim_calendar`: Common calendar dimension with date-key to perform aggregation (solve #1 use case)

ERD
![erd](./etc/erd.png)

Based on the 3 tables, analyst can sufficiently get the information they want. The logic for user's kyc_level can be created in a wrapper view `fct_transactions_with_kyc`

### Aggregated fact tables

If the use case is for visualization (e.g. PowerBI) that required the computed-ready result if aggregated queries are extremely huge in volume -> Can support output aggregated fact tables

Suggested naming convention for output tables: `agg_<leveL>_volume_<period>`. Examples:

- agg_volume_daily
- agg_volume_monthly
- agg_user_volume_monthly
- agg_volume_quarterly

### Time-travel `kyc_level`

_Reference: [Functional Data Engineering](https://maximebeauchemin.medium.com/functional-data-engineering-a-modern-paradigm-for-batch-data-processing-2327ec32c42a)_

**SCD Type 2 is Painful**

```sql
-- SCD Type 2 Query: Get user's KYC level at transaction time
-- COMPLEX, ERROR-PRONE, SLOW
SELECT t.*, u.kyc_level
FROM fct_transactions t
JOIN dim_users u
  ON t.user_id = u.user_id
  AND t.created_at >= u.valid_from
  AND t.created_at < COALESCE(u.valid_to, '9999-12-31')  -- NULL handling
```

**Problems**:

- BETWEEN/range joins are slow
- Easy to get wrong (off-by-one, NULL handling)
- Backfills require careful date management
  - Each day is blocked until the previous day completes.
  - SCD Type-2 requires you to:
    - Close out existing rows (set their valid_to date)
    - Insert new rows (with new valid_from dates)
    - Update is_current flags
    - Handle the case where a row changed multiple times during your backfill period
- Each day depends on previous day's state

**Solution**: Datestamp Everything (`report_date`)

```sql
-- Functional DE Query: Simple equality join
-- SIMPLE, FAST, CORRECT
SELECT t.*, u.kyc_level as kyc_level_at_transaction
FROM fct_transactions t
JOIN dim_users u
  ON t.user_id = u.user_id
  AND t.transaction_date = u.report_date  -- Simple date equality!
```

Philosophy:

> Storage and compute are dirt cheap compared to engineering time. Your time is expensive. Getting your data wrong is extra expensive.

**Benefits**:

- Simple joins (equality, not ranges)
- Each day is independent (parallel backfills)
- Idempotent pipelines
- Built-in time travel

**Drawbacks**:

- Initialization to maintain historical state might require many efforts
- Source must be always available and reproducible the historical state
  - Ideally, it's already an SCD2 tables, or we can recreate the data from other fact tables (e.g fct_kyc_attempts)

## dbt Layers + Materialization

Followed by [dbt standard](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview) without modification

**Staging layer**:

- Materialize: `view`
- Reason: simply read and type-casting from source

**Intermediate layer**:

- Materialize: `ephemeral`
- Reason: at this layer, still focused on transformation + preparation logic (technical heavy) with little or zero business value to persist. If there is a special case of reusable model that should be persist, then overwrite the strategy explicitly as `table` or `incremental`

**Marts layer**:

- Materialize: `incremental`
- Strategy: `insert_overwrite` (preferred - for open-table format) or `delete+insert` (for Duckdb)

## How to test point-in-time kyc_level

In the given sample, there's a `user_id = 117973` with 2 transactions

```csv
txn_id,user_id,status,source_currency,destination_currency,created_at,source_amount,destination_amount
19174,117973,completed,VND,XTZ,2025-05-10T04:39:19.197Z,600000.00000000,35.42223474
273448,117973,completed,VND,XLM,2025-07-12T07:26:33.114Z,300000.00000000,29.80959491
```

In the `users` seed data, the user_id=117973 is having kyc_level=3

1. dbt build with report_date at 2025-05-10

```sh
uv run dbt build --select +cex_analytics --vars '{end_date: 2025-05-10}' --full-refresh
```

2. Modify the kyc_level of user_id=117973 to 2
3. dbt build with report_date at 2025-07-12

```sh
uv run dbt build --select +cex_analytics --vars '{end_date: 2025-07-12}'
```

4. Query the data (with duckdb cli)

```sh
D SELECT * FROM main_marts.dim_users WHERE user_id = 117973;
┌─────────┬───────────┬───────────────────────────┬─────────────┬───────────────────────────────┐
│ user_id │ kyc_level │      user_created_at      │ report_date │         processed_ts          │
│  int64  │   int32   │ timestamp with time zone  │    date     │   timestamp with time zone    │
├─────────┼───────────┼───────────────────────────┼─────────────┼───────────────────────────────┤
│  117973 │         3 │ 2024-09-22 19:27:11.62+07 │ 2025-05-10  │ 2025-12-05 11:44:24.090089+07 │
│  117973 │         2 │ 2024-09-22 19:27:11.62+07 │ 2025-07-12  │ 2025-12-05 11:59:32.043469+07 │
└─────────┴───────────┴───────────────────────────┴─────────────┴───────────────────────────────┘


D SELECT txn_id, user_id, status, transaction_date, kyc_level_at_transaction  FROM main_marts.fct_transactions_with_kyc WHERE user_id=117973;
┌────────┬─────────┬───────────┬──────────────────────────┬──────────────────────────┐
│ txn_id │ user_id │  status   │     transaction_date     │ kyc_level_at_transaction │
│ int64  │  int64  │  varchar  │ timestamp with time zone │          int32           │
├────────┼─────────┼───────────┼──────────────────────────┼──────────────────────────┤
│ 273448 │  117973 │ completed │ 2025-07-12 00:00:00+07   │                        2 │
│  19174 │  117973 │ completed │ 2025-05-10 00:00:00+07   │                        3 │
└────────┴─────────┴───────────┴──────────────────────────┴──────────────────────────┘
```
