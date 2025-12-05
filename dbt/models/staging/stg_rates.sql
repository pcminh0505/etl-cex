{{
    config(
        materialized='view'
    )
}}

/*
    Staging model for market rates
    
    Loads hourly USDT rates from the Binance data ingestion pipeline.
*/

with cte__source as (
    select * from {{ source('raw', 'kline_rates') }}
),

cte__final as (
    select
        -- Symbol info
        symbol,
        base_currency,
        quote_currency,
        
        epoch_ms(open_time) as open_time,
        cast(close as double) as close_price,
    from cte__source
)

select * from cte__final
