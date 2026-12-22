{{
    config(
        materialized='view',
        tags=['silver', 'staging']
    )
}}

with source as (
    select * from {{ source('bronze', 'order_items') }}
),

cleaned as (
    select
        -- Primary key
        order_item_id,

        -- Foreign keys
        order_id,
        product_id,

        -- Quantities and pricing
        quantity::int as quantity,
        unit_price::numeric(12, 2) as unit_price,
        discount::numeric(12, 2) as discount,
        line_total::numeric(12, 2) as line_total,

        -- Derived fields
        round(discount / nullif(unit_price, 0) * 100, 2) as discount_pct,
        round(line_total / nullif(quantity, 0), 2) as effective_unit_price,

        current_timestamp as dbt_loaded_at,
        'stg_order_items' as dbt_model
    from source
    where order_item_id is not null
),

deduplicated as (
    select *
    from (
        select
            *,
            row_number() over (partition by order_item_id order by order_item_id) as rn
        from cleaned
    ) t
    where rn = 1
)

select * from deduplicated