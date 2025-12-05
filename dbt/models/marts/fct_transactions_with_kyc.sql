{{
    config(
        materialized='view'
    )
}}

/*
    FACT VIEW: Transactions with User KYC at Transaction Time
    
    This view joins fact transactions with user dimension to provide
    the user's KYC level AT THE TIME of the transaction.
    
    KEY DESIGN (Functional Data Engineering):
    ─────────────────────────────────────────
    The join `fct.report_date = dim.report_date` ensures we match the user's
    KYC level snapshot from the same day as the transaction.
    
    This gives historical accuracy:
    - User was KYC Level 1 in May 2025
    - User upgraded to KYC Level 3 in August 2025
    - May transactions show kyc_level_at_transaction = 1 (correct!)
    
    MATERIALIZATION: VIEW
    ─────────────────────
    - No storage overhead
    - Always reflects latest data from underlying tables
    - Suitable for ad-hoc analysis and reporting
    
    USAGE:
    ──────
    SELECT * FROM fct_transactions_with_kyc
    WHERE report_date = '2025-05-10'
      AND kyc_level_at_transaction >= 2
*/

with fct_transactions as (
    select * from {{ ref('fct_transactions') }}
),

dim_users as (
    select * from {{ ref('dim_users') }}
),

joined as (
    select
        -- Transaction identifiers
        t.txn_id,
        t.user_id,
        
        -- Transaction details
        t.status,
        t.created_at as transaction_timestamp,
        t.date_key as transaction_date,
        
        -- Currency info
        t.source_currency,
        t.destination_currency,
        
        -- Amounts
        t.source_amount,
        t.destination_amount,
        t.usd_value,
        
        -- Transaction type classification
        t.is_crypto_to_crypto,
        t.is_crypto_to_stable,
        t.is_stable_to_crypto,
        
        -- User KYC at time of transaction (from daily snapshot)
        u.kyc_level as kyc_level_at_transaction,
        u.user_created_at,
        
        -- Data quality
        t.has_missing_rate,
        case when u.user_id is null then true else false end as user_not_found,
        
        -- Partition key
        t.report_date
        
    from fct_transactions t
    left join dim_users u
        on t.user_id = u.user_id
        and t.report_date = u.report_date  -- Functional DE: date-based join
)

select * from joined

