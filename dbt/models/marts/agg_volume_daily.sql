{{
    config(
        materialized='table'
    )
}}

/*
    AGGREGATE: Daily Trading Volume
    
    Aggregates transaction volume by day with breakdowns by:
    - Total USD volume
    - Volume by transaction type (crypto-to-crypto, buy, sell)
    - Transaction counts and unique user counts
    
    MATERIALIZATION: TABLE (Snapshot)
    ─────────────────────────────────
    - Fully rebuilt on each run
    - Aggregated from fct_transactions
    
    JOINS: Uses dim_calendar for rich date attributes
*/

with fct_transactions as (
    select * 
    from {{ ref('fct_transactions') }}
    where usd_value is not null  -- Only transactions with valid USD values
),

dim_calendar as (
    select * from {{ ref('dim_calendar') }}
),

daily_aggregates as (
    select
        t.date_key,
        
        -- Volume metrics
        count(*) as transaction_count,
        sum(t.usd_value) as total_volume_usd,
        avg(t.usd_value) as avg_transaction_usd,
        min(t.usd_value) as min_transaction_usd,
        max(t.usd_value) as max_transaction_usd,
        
        -- Unique users
        count(distinct t.user_id) as unique_users,
        
        -- Volume by transaction type
        sum(case when t.is_crypto_to_stable then t.usd_value else 0 end) as sell_volume_usd,
        sum(case when t.is_stable_to_crypto then t.usd_value else 0 end) as buy_volume_usd,
        sum(case when t.is_crypto_to_crypto then t.usd_value else 0 end) as crypto_to_crypto_volume_usd,
        
        -- Transaction counts by type
        count(case when t.is_crypto_to_stable then 1 end) as sell_count,
        count(case when t.is_stable_to_crypto then 1 end) as buy_count,
        count(case when t.is_crypto_to_crypto then 1 end) as crypto_to_crypto_count
        
    from fct_transactions t
    group by t.date_key
),

final as (
    select
        -- Date keys
        a.date_key,
        c.year,
        c.quarter,
        c.month,
        c.year_month,
        c.year_quarter,
        c.day_name,
        c.is_weekend,
        
        -- Volume metrics
        a.transaction_count,
        a.total_volume_usd,
        a.avg_transaction_usd,
        a.min_transaction_usd,
        a.max_transaction_usd,
        a.unique_users,
        
        -- Volume by type
        a.sell_volume_usd,
        a.buy_volume_usd,
        a.crypto_to_crypto_volume_usd,
        
        -- Counts by type
        a.sell_count,
        a.buy_count,
        a.crypto_to_crypto_count,
        
        -- Metadata
        current_timestamp as processed_ts
        
    from daily_aggregates a
    left join dim_calendar c
        on a.date_key = c.date_day
)

select * from final
