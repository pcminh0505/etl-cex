{{
    config(
        materialized='table'
    )
}}

/*
    AGGREGATE: Monthly User Trading Volume
    
    Aggregates trading volume by user and month.
    Useful for:
    - User segmentation by trading activity
    - Identifying high-value users
    - Cohort analysis
    - User-level KPIs
    
    MATERIALIZATION: TABLE (Snapshot)
    ─────────────────────────────────
    - Fully rebuilt on each run
    - Aggregated from fct_transactions_with_kyc
    
    INCLUDES:
    - User's KYC level at transaction time
    - Trading volume by type
    - Activity metrics
*/

with fct_transactions_with_kyc as (
    select * 
    from {{ ref('fct_transactions_with_kyc') }}
    where usd_value is not null
),

dim_calendar as (
    select distinct
        date_day,
        year_month,
        year,
        month
    from {{ ref('dim_calendar') }}
),

user_monthly_aggregates as (
    select
        t.user_id,
        c.year_month,
        c.year,
        c.month,
        
        -- Volume metrics
        count(*) as transaction_count,
        sum(t.usd_value) as total_volume_usd,
        avg(t.usd_value) as avg_transaction_usd,
        min(t.usd_value) as min_transaction_usd,
        max(t.usd_value) as max_transaction_usd,
        
        -- Activity days
        count(distinct t.transaction_date) as active_days,
        
        -- Volume by type
        sum(case when t.is_crypto_to_stable then t.usd_value else 0 end) as sell_volume_usd,
        sum(case when t.is_stable_to_crypto then t.usd_value else 0 end) as buy_volume_usd,
        sum(case when t.is_crypto_to_crypto then t.usd_value else 0 end) as crypto_to_crypto_volume_usd,
        
        -- Counts by type
        count(case when t.is_crypto_to_stable then 1 end) as sell_count,
        count(case when t.is_stable_to_crypto then 1 end) as buy_count,
        count(case when t.is_crypto_to_crypto then 1 end) as crypto_to_crypto_count,
        
        -- First and last transaction in month
        min(t.transaction_date) as first_transaction_date,
        max(t.transaction_date) as last_transaction_date
        
    from fct_transactions_with_kyc t
    left join dim_calendar c
        on t.transaction_date = c.date_day
    group by t.user_id, c.year_month, c.year, c.month
),

final as (
    select
        -- User and time keys
        user_id,
        year_month,
        year,
        month,
        
        -- Volume metrics
        transaction_count,
        total_volume_usd,
        avg_transaction_usd,
        min_transaction_usd,
        max_transaction_usd,
        active_days,
        
        -- Volume by type
        sell_volume_usd,
        buy_volume_usd,
        crypto_to_crypto_volume_usd,
        
        -- Counts by type
        sell_count,
        buy_count,
        crypto_to_crypto_count,
        
        -- Activity window
        first_transaction_date,
        last_transaction_date,
        
       -- Metadata
        current_timestamp as processed_ts
        
    from user_monthly_aggregates
)

select * from final
