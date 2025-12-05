{{
    config(
        materialized='incremental',
        unique_key=['txn_id', 'report_date'],
        incremental_strategy='delete+insert',
        on_schema_change='sync_all_columns'
    )
}}

/*
    FACT TABLE: Transactions
    
    Core fact table containing all completed transactions with:
    - USD value calculated from market rates
    - Transaction type flags (crypto-to-crypto, buy, sell)
    - Historical KYC level at time of transaction
    
    MATERIALIZATION: INCREMENTAL
    ─────────────────────────────
    - unique_key=['txn_id', 'report_date'] ensures idempotent backfills
    - delete+insert strategy for clean overwrites
    
    KEY DESIGN (Functional DE):
    ───────────────────────────
    The join `t.transaction_date = u.report_date` ensures we get the user's KYC level
    as it was on the day of the transaction, NOT their current level.
*/

with cte__transactions as (
    select * from {{ ref('int_transactions_enriched') }}
),

cte__final as (
    select
        -- Transaction identifiers
        txn_id,
        user_id,
        
        -- Transaction details
        status,
        created_at,
        date_key,
        
        -- Currency info
        source_currency,
        destination_currency,
        
        -- Amounts
        source_amount,
        destination_amount,
        usd_value,
        
        -- Transaction type flags
        is_crypto_to_crypto,
        is_crypto_to_stable,
        is_stable_to_crypto,
        
        -- Data quality
        has_missing_rate,
        
        -- Report date for partitioning
        date_key as report_date,
        
        -- Metadata
        current_timestamp as processed_ts
        
    from cte__transactions
)

select * from cte__final
