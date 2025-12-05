{{
    config(
        materialized='table'
    )
}}

/*
    AGGREGATE: Monthly Trading Volume
    
    Aggregates transaction volume by month for trend analysis.
    Includes month-over-month comparisons and activity metrics.
    
    MATERIALIZATION: TABLE (Snapshot)
    ─────────────────────────────────
    - Fully rebuilt on each run
    - Aggregated from daily volume for efficiency
*/

with agg_daily as (
    select * from {{ ref('agg_volume_daily') }}
),

monthly_aggregates as (
    select
        year_month,
        year,
        month,
        
        -- Volume metrics (sum of daily)
        sum(transaction_count) as transaction_count,
        sum(total_volume_usd) as total_volume_usd,
        avg(total_volume_usd) as avg_daily_volume_usd,
        
        -- Unique users (approximation - sum of daily unique)
        sum(unique_users) as total_user_transactions,
        
        -- Active days in month
        count(distinct date_key) as active_days,
        
        -- Volume by type
        sum(sell_volume_usd) as sell_volume_usd,
        sum(buy_volume_usd) as buy_volume_usd,
        sum(crypto_to_crypto_volume_usd) as crypto_to_crypto_volume_usd,
        
        -- Counts by type
        sum(sell_count) as sell_count,
        sum(buy_count) as buy_count,
        sum(crypto_to_crypto_count) as crypto_to_crypto_count
        
    from agg_daily
    group by year_month, year, month
),

with_mom as (
    select
        *,
        
        -- Month-over-month metrics
        lag(total_volume_usd) over (order by year_month) as prev_month_volume_usd,
        total_volume_usd - lag(total_volume_usd) over (order by year_month) as volume_change_usd,
        round(
            (total_volume_usd - lag(total_volume_usd) over (order by year_month)) 
            / nullif(lag(total_volume_usd) over (order by year_month), 0) * 100, 
            2
        ) as volume_change_pct,
        
        lag(transaction_count) over (order by year_month) as prev_month_txn_count,
        round(
            (transaction_count - lag(transaction_count) over (order by year_month)::double) 
            / nullif(lag(transaction_count) over (order by year_month), 0) * 100, 
            2
        ) as txn_count_change_pct
        
    from monthly_aggregates
),

final as (
    select
        -- Time keys
        year_month,
        year,
        month,
        
        -- Volume metrics
        transaction_count,
        total_volume_usd,
        avg_daily_volume_usd,
        total_user_transactions,
        active_days,
        
        -- Volume by type
        sell_volume_usd,
        buy_volume_usd,
        crypto_to_crypto_volume_usd,
        
        -- Counts by type
        sell_count,
        buy_count,
        crypto_to_crypto_count,
        
        -- Month-over-month
        prev_month_volume_usd,
        volume_change_usd,
        volume_change_pct,
        prev_month_txn_count,
        txn_count_change_pct,
        
        -- Metadata
        current_timestamp as processed_ts
        
    from with_mom
)

select * from final
