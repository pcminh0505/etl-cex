{{
    config(
        materialized='incremental',
        unique_key=['user_id', 'report_date'],
        incremental_strategy='delete+insert',
        on_schema_change='sync_all_columns'
    )
}}

/*
    DIMENSION: Users
    
    Stores user dimension with report_date for Functional Data Engineering pattern.
    The report_date allows tracking historical user state on each partition.
    
    MATERIALIZATION: INCREMENTAL
    ─────────────────────────────
    - unique_key=['user_id', 'report_date'] ensures one record per user per day
    - delete+insert strategy for idempotent backfills
    
    USAGE from Dagster:
    ───────────────────
    dbt build --select dim_users --vars '{"end_date": "2025-05-10"}'
*/

{% set report_date = str_to_date(var('end_date')) %}

with cte__users as (
    select * from {{ ref('int_users_snapshot') }}
),

cte__final as (
    select
        -- Primary identifiers
        user_id,
        
        -- User attributes (snapshot at report_date)
        kyc_level,
        user_created_at,
        
        -- Partition key for Functional DE
        {{ report_date }} as report_date,
        
        -- Metadata
        current_timestamp as processed_ts
        
    from cte__users
)

select * from cte__final
