{{
    config(
        materialized='table',
        tags=['gold', 'dimension'],
        unique_key='date_key'
    )
}}

-- Inline date spine (equivalent to dbt_utils.date_spine with datepart="day"):
-- kept inline so the model is plain SQL that static linters can parse without
-- the dbt templater.
with date_spine as (
    select generate_series(
        date '2022-01-01',
        date '2026-12-31',
        interval '1 day'
    )::date as date_day
),

final as (
    select
        -- Primary key (YYYYMMDD format)
        to_char(date_day, 'YYYYMMDD')::int as date_key,
        date_day as date_actual,

        -- Year attributes
        extract(year from date_day)::int as year_actual,
        extract(quarter from date_day)::int as quarter_actual,
        concat('Q', extract(quarter from date_day)) as quarter_name,
        concat(extract(year from date_day), '-Q', extract(quarter from date_day)) as year_quarter,

        -- Month attributes
        extract(month from date_day)::int as month_actual,
        to_char(date_day, 'Month') as month_name,
        to_char(date_day, 'Mon') as month_name_short,
        concat(extract(year from date_day), '-', lpad(extract(month from date_day)::text, 2, '0')) as year_month,

        -- Week attributes
        extract(week from date_day)::int as week_of_year,
        concat(extract(year from date_day), '-W', lpad(extract(week from date_day)::text, 2, '0')) as year_week,
        date_trunc('week', date_day)::date as week_start_date,
        (date_trunc('week', date_day) + interval '6 days')::date as week_end_date,

        -- Day attributes
        extract(day from date_day)::int as day_of_month,
        extract(doy from date_day)::int as day_of_year,
        extract(dow from date_day)::int as day_of_week,  -- 0=Sunday
        to_char(date_day, 'Day') as day_name,
        to_char(date_day, 'Dy') as day_name_short,
        case when extract(dow from date_day) in (0, 6) then true else false end as is_weekend,

        -- Fiscal attributes (assuming fiscal year starts in February)
        case
            when extract(month from date_day) >= 2 then extract(year from date_day)::int
            else extract(year from date_day)::int - 1
        end as fiscal_year,
        case
            when extract(month from date_day) >= 2 then extract(month from date_day) - 1
            else extract(month from date_day) + 11
        end as fiscal_month,
        case
            when extract(month from date_day) in (2, 3, 4) then 'Q1'
            when extract(month from date_day) in (5, 6, 7) then 'Q2'
            when extract(month from date_day) in (8, 9, 10) then 'Q3'
            else 'Q4'
        end as fiscal_quarter,

        -- Holidays (US major holidays - simplified)
        case
            when (extract(month from date_day) = 1 and extract(day from date_day) = 1) then 'New Year Day'
            when (extract(month from date_day) = 7 and extract(day from date_day) = 4) then 'Independence Day'
            when (extract(month from date_day) = 12 and extract(day from date_day) = 25) then 'Christmas Day'
            when
                (
                    extract(month from date_day) = 11
                    and extract(day from date_day) between 22 and 28
                    and extract(dow from date_day) = 4
                )
                then 'Thanksgiving'
            else null
        end as holiday_name,

        -- Metadata
        current_timestamp as dbt_loaded_at
    from date_spine
)

select * from final