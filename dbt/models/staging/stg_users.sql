{{
    config(
        materialized='view',
        tags=['silver', 'staging']
    )
}}

with source as (
    select * from {{ source('bronze', 'users') }}
),

cleaned as (
    select
        -- Primary key
        user_id,

        -- User attributes
        lower(trim(email)) as email,
        trim(first_name) as first_name,
        trim(last_name) as last_name,
        concat(trim(first_name), ' ', trim(last_name)) as full_name,
        regexp_replace(phone, '[^0-9+]', '', 'g') as phone_clean,

        -- Demographics
        date_of_birth::date as date_of_birth,
        case
            when upper(gender) in ('M', 'MALE') then 'M'
            when upper(gender) in ('F', 'FEMALE') then 'F'
            when upper(gender) in ('O', 'OTHER') then 'O'
            else 'N'
        end as gender,

        -- Address (flattened from JSON)
        address ->> 'street' as street,
        address ->> 'city' as city,
        address ->> 'state' as state,
        address ->> 'zip_code' as zip_code,
        address ->> 'country' as country,

        -- Timestamps
        created_at::timestamp as created_at,
        updated_at::timestamp as updated_at,

        -- Status flags
        is_active::boolean as is_active,
        lower(loyalty_tier) as loyalty_tier,
        marketing_opt_in::boolean as marketing_opt_in,
        lower(source) as acquisition_source,

        -- Derived fields
        date_trunc('month', created_at::timestamp) as cohort_month,
        floor(extract(year from age(created_at::timestamp, date_of_birth::date))) as age_at_signup,
        case
            when floor(extract(year from age(current_date, date_of_birth::date))) < 25 then 'Gen Z'
            when floor(extract(year from age(current_date, date_of_birth::date))) < 40 then 'Millennial'
            when floor(extract(year from age(current_date, date_of_birth::date))) < 55 then 'Gen X'
            when floor(extract(year from age(current_date, date_of_birth::date))) < 75 then 'Boomer'
            else 'Silent'
        end as generation,

        -- Metadata
        current_timestamp as dbt_loaded_at,
        'stg_users' as dbt_model
    from source
    where user_id is not null
),

deduplicated as (
    select *
    from (
        select
            *,
            row_number() over (partition by user_id order by updated_at desc) as rn
        from cleaned
    ) t
    where rn = 1
)

select * from deduplicated