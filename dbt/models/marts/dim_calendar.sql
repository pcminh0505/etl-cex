{{ config(
    materialized='table'
) }}

with date_spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="'2020-01-01'::date",
        end_date="'2030-12-31'::date"
    ) }}
),

calendar as (
    select
        date_day,
        
        -- Date components
        extract(year from date_day) as year,
        extract(quarter from date_day) as quarter,
        extract(month from date_day) as month,
        extract(day from date_day) as day,
        extract(dayofweek from date_day) as day_of_week,  -- 0=Sunday, 6=Saturday
        extract(dayofyear from date_day) as day_of_year,
        extract(week from date_day) as week_of_year,
        extract(isodow from date_day) as iso_day_of_week,  -- 1=Monday, 7=Sunday
        
        -- Formatted strings
        strftime(date_day, '%B') as month_name,           -- Full month name
        strftime(date_day, '%b') as month_name_short,     -- Abbreviated month
        strftime(date_day, '%A') as day_name,             -- Full day name
        strftime(date_day, '%a') as day_name_short,       -- Abbreviated day
        
        -- Quarter formatting
        'Q' || extract(quarter from date_day) as quarter_name,
        extract(year from date_day) || '-Q' || extract(quarter from date_day) as year_quarter,
        
        -- Year-Month
        strftime(date_day, '%Y-%m') as year_month,
        
        -- First and last days
        date_trunc('month', date_day)::date as first_day_of_month,
        last_day(date_day)::date as last_day_of_month,
        date_trunc('quarter', date_day)::date as first_day_of_quarter,
        date_trunc('year', date_day)::date as first_day_of_year,
        
        -- Business day indicators (dayofweek: 0=Sunday, 6=Saturday)
        case 
            when extract(dayofweek from date_day) in (0, 6) then false 
            else true 
        end as is_weekday,
        case 
            when extract(dayofweek from date_day) in (0, 6) then true 
            else false 
        end as is_weekend,
        
        -- Additional useful fields
        case 
            when extract(day from date_day) = 1 then true 
            else false 
        end as is_first_day_of_month,
        case 
            when date_day = last_day(date_day) then true 
            else false 
        end as is_last_day_of_month
        
    from date_spine
)

select * from calendar