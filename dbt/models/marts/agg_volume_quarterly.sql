{{
    config(
        materialized='table'
    )
}}

/*
    AGGREGATE: Quarterly Trading Volume
    
    Aggregates transaction volume by quarter for executive reporting.
    Includes quarter-over-quarter comparisons.
    
    MATERIALIZATION: TABLE (Snapshot)
    ─────────────────────────────────
    - Fully rebuilt on each run
    - Aggregated from monthly volume for efficiency
*/

with agg_monthly as (
    select * from {{ ref('agg_volume_monthly') }}
),

quarterly_aggregates as (
    select
        -- Extract quarter info from year_month (format: YYYY-MM)
        cast(substr(year_month, 1, 4) as integer) as year,
        case 
            when cast(substr(year_month, 6, 2) as integer) between 1 and 3 then 1
            when cast(substr(year_month, 6, 2) as integer) between 4 and 6 then 2
            when cast(substr(year_month, 6, 2) as integer) between 7 and 9 then 3
            else 4
        end as quarter,
        substr(year_month, 1, 4) || '-Q' || 
        case 
            when cast(substr(year_month, 6, 2) as integer) between 1 and 3 then '1'
            when cast(substr(year_month, 6, 2) as integer) between 4 and 6 then '2'
            when cast(substr(year_month, 6, 2) as integer) between 7 and 9 then '3'
            else '4'
        end as year_quarter,
        
        -- Volume metrics (sum of monthly)
        sum(transaction_count) as transaction_count,
        sum(total_volume_usd) as total_volume_usd,
        avg(total_volume_usd) as avg_monthly_volume_usd,
        
        -- User activity
        sum(total_user_transactions) as total_user_transactions,
        sum(active_days) as active_days,
        
        -- Volume by type
        sum(sell_volume_usd) as sell_volume_usd,
        sum(buy_volume_usd) as buy_volume_usd,
        sum(crypto_to_crypto_volume_usd) as crypto_to_crypto_volume_usd,
        
        -- Counts by type
        sum(sell_count) as sell_count,
        sum(buy_count) as buy_count,
        sum(crypto_to_crypto_count) as crypto_to_crypto_count
        
    from agg_monthly
    group by 1, 2, 3
),

with_qoq as (
    select
        *,
        
        -- Quarter-over-quarter metrics
        lag(total_volume_usd) over (order by year_quarter) as prev_quarter_volume_usd,
        total_volume_usd - lag(total_volume_usd) over (order by year_quarter) as volume_change_usd,
        round(
            (total_volume_usd - lag(total_volume_usd) over (order by year_quarter)) 
            / nullif(lag(total_volume_usd) over (order by year_quarter), 0) * 100, 
            2
        ) as volume_change_pct,
        
        lag(transaction_count) over (order by year_quarter) as prev_quarter_txn_count,
        round(
            (transaction_count - lag(transaction_count) over (order by year_quarter)::double) 
            / nullif(lag(transaction_count) over (order by year_quarter), 0) * 100, 
            2
        ) as txn_count_change_pct
        
    from quarterly_aggregates
),

final as (
    select
        -- Time keys
        year_quarter,
        year,
        quarter,
        
        -- Volume metrics
        transaction_count,
        total_volume_usd,
        avg_monthly_volume_usd,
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
        
        -- Quarter-over-quarter
        prev_quarter_volume_usd,
        volume_change_usd,
        volume_change_pct,
        prev_quarter_txn_count,
        txn_count_change_pct,
        
        -- Metadata
        current_timestamp as processed_ts
        
    from with_qoq
)

select * from final
