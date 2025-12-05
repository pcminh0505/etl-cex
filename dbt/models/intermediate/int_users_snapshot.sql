/*
    INTERMEDIATE: Users with Report Date
    
    Simple ephemeral model that adds a report_date column to user data.
    The report_date is passed from the orchestrator (Dagster) via dbt vars.
    
    MATERIALIZATION: EPHEMERAL
    ─────────────────────────────
    - Compiles as CTE in downstream models
    - No storage cost
    - Fresh on every run
*/

with cte__users as (
    select * from {{ ref('stg_users') }}
),

cte__final as (
    select
        -- User identifiers
        user_id,
        
        -- User attributes
        kyc_level,
        created_at as user_created_at,
        
    from cte__users
)

select * from cte__final

