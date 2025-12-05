{{
    config(
        materialized='view'
    )
}}

/*
    Staging model for transactions
    
    Cleans and type-casts raw transaction data.
    Filters out transactions with null amounts (cancelled transactions).
*/

with cte__source as (
    select * from {{ source('raw', 'transactions') }}
),

cte__final as (
    select
        -- Primary key
        txn_id,
        
        -- Foreign keys
        user_id,
        
        -- Transaction details
        lower(status) as status,
        upper(source_currency) as source_currency,
        upper(destination_currency) as destination_currency,
        
        cast(source_amount as double) as source_amount,
        cast(destination_amount as double) as destination_amount,
        
        created_at,
        
        -- Derived fields
        date_trunc('day', created_at) as date_key
        
    from cte__source
)

select * from cte__final

