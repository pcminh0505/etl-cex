/*
    INTERMEDIATE: Transactions Enriched with USD Value
    
    Joins transactions with hourly market rates to calculate USD value.
    Adds boolean flags for transaction type classification.
    
    MATERIALIZATION: EPHEMERAL
    ─────────────────────────────
    - Compiles as CTE in downstream models
    - No storage cost
    
    RATE MATCHING LOGIC:
    ────────────────────
    1. Find the hourly rate that covers the transaction time
    2. Use the CLOSE price of that hour as the rate
    3. Priority: source_currency rate, then destination_currency rate
    
    OUTPUT FLAGS:
    ─────────────
    - is_crypto_to_crypto: Both currencies are crypto (not stablecoin)
    - is_crypto_to_stable: Selling crypto for USDT (sell order)
    - is_stable_to_crypto: Buying crypto with USDT (buy order)
*/

-- Define stablecoins
{% set stablecoins = ['USDT', 'USDC', 'BUSD', 'DAI', 'TUSD'] %}
-- Define fiat currencies (no Binance rates)
{% set fiat_currencies = ['VND', 'NGN', 'USD', 'EUR', 'GBP'] %}

with cte__transactions as (
    select * 
    from {{ ref('stg_transactions') }}
    where status = 'completed'  -- Only completed transactions have valid amounts
),

cte__hourly_rates as (
    select distinct
        base_currency,
        open_time,
        close_price as usdt_rate
    from {{ ref('stg_rates') }}
),

cte__with_rates as (
    select
        t.*,
        
        -- Source currency rate
        case 
            when t.source_currency in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }} then 1.0
            when t.source_currency in {{ fiat_currencies | replace('[', '(') | replace(']', ')') | replace("'", "'") }} then null
            else sr.usdt_rate
        end as source_usdt_rate,
        
        -- Destination currency rate
        case 
            when t.destination_currency in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }} then 1.0
            when t.destination_currency in {{ fiat_currencies | replace('[', '(') | replace(']', ')') | replace("'", "'") }} then null
            else dr.usdt_rate
        end as destination_usdt_rate
        
    from cte__transactions t
    left join cte__hourly_rates sr
        on t.source_currency = sr.base_currency
        and date_trunc('hour', t.created_at) = sr.open_time
    left join cte__hourly_rates dr
        on t.destination_currency = dr.base_currency
        and date_trunc('hour', t.created_at) = dr.open_time
),

cte__final as (
    select
        -- Transaction identifiers
        txn_id,
        user_id,
        status,
        created_at,
        date_key,
        
        -- Original amounts
        source_currency,
        source_amount,
        destination_currency,
        destination_amount,
        
        -- USD Value (priority: source, then destination)
        coalesce(
            source_amount * source_usdt_rate,
            destination_amount * destination_usdt_rate
        ) as usd_value,
        
        -- Transaction type flags
        case 
            when source_currency not in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
             and destination_currency not in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
             and source_currency not in {{ fiat_currencies | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
             and destination_currency not in {{ fiat_currencies | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
            then true
            else false
        end as is_crypto_to_crypto,
        
        case 
            when source_currency not in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
             and destination_currency in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
            then true
            else false
        end as is_crypto_to_stable,
        
        case 
            when source_currency in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
             and destination_currency not in {{ stablecoins | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
             and destination_currency not in {{ fiat_currencies | replace('[', '(') | replace(']', ')') | replace("'", "'") }}
            then true
            else false
        end as is_stable_to_crypto,
        
        -- Data quality
        case 
            when coalesce(source_usdt_rate, destination_usdt_rate) is null then true
            else false
        end as has_missing_rate
        
    from cte__with_rates
)

select * from cte__final

