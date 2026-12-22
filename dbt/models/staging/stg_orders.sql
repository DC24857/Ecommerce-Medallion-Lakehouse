{{
    config(
        materialized='view',
        tags=['silver', 'staging']
    )
}}

with source as (
    select * from {{ source('bronze', 'orders') }}
),

cleaned as (
    select
        -- Primary key
        order_id,

        -- Foreign keys
        user_id,

        -- Dates
        order_date::timestamp as order_date,
        date_trunc('day', order_date::timestamp) as order_date_day,
        date_trunc('week', order_date::timestamp) as order_week,
        date_trunc('month', order_date::timestamp) as order_month,
        date_trunc('quarter', order_date::timestamp) as order_quarter,
        extract(dow from order_date::timestamp) as order_day_of_week,
        extract(hour from order_date::timestamp) as order_hour,
        case
            when extract(dow from order_date::timestamp) in (0, 6) then 'Weekend'
            else 'Weekday'
        end as day_type,

        -- Status
        lower(status) as order_status,
        lower(payment_status) as payment_status,
        lower(payment_method) as payment_method,

        -- Financials
        subtotal::numeric(12, 2) as subtotal,
        tax::numeric(12, 2) as tax,
        shipping::numeric(12, 2) as shipping,
        total::numeric(12, 2) as total,
        upper(currency) as currency,

        -- Addresses (flattened)
        shipping_address ->> 'street' as ship_street,
        shipping_address ->> 'city' as ship_city,
        shipping_address ->> 'state' as ship_state,
        shipping_address ->> 'zip_code' as ship_zip_code,
        shipping_address ->> 'country' as ship_country,

        billing_address ->> 'street' as bill_street,
        billing_address ->> 'city' as bill_city,
        billing_address ->> 'state' as bill_state,
        billing_address ->> 'zip_code' as bill_zip_code,
        billing_address ->> 'country' as bill_country,

        -- Notes
        notes,

        -- Timestamps
        created_at::timestamp as created_at,
        updated_at::timestamp as updated_at,

        -- Derived fields
        case
            when total < 50 then 'Small'
            when total < 200 then 'Medium'
            when total < 500 then 'Large'
            else 'Enterprise'
        end as order_size_tier,

        case
            when lower(status) in ('delivered', 'shipped') then true
            else false
        end as is_fulfilled,

        case
            when lower(status) in ('cancelled', 'returned') then true
            else false
        end as is_returned,

        current_timestamp as dbt_loaded_at,
        'stg_orders' as dbt_model
    from source
    where order_id is not null
),

deduplicated as (
    select *
    from (
        select
            *,
            row_number() over (partition by order_id order by updated_at desc) as rn
        from cleaned
    ) t
    where rn = 1
)

select * from deduplicated