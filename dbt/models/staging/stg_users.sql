{{
    config(
        materialized='view'
    )
}}

/*
    Staging model for users
    
    Cleans and type-casts raw user data.
    The updated_at field is critical for reconstructing historical KYC states.
*/

with cte__source as (
    select * from {{ source('raw', 'users') }}
),

cte__final as (
    select
        -- Primary key
        user_id,
        
        -- User attributes
        cast(kyc_level as integer) as kyc_level,
        
        -- Timestamps
        created_at,
        updated_at
    from cte__source
)

select * from cte__final

