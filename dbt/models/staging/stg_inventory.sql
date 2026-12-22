{{
    config(
        materialized='view',
        tags=['silver', 'staging']
    )
}}

with source as (
    select * from {{ source('bronze', 'inventory') }}
),

cleaned as (
    select
        -- Primary key
        inventory_id,

        -- Foreign keys
        product_id,
        warehouse_id,

        -- Warehouse info
        warehouse_name,

        -- Quantities
        quantity_on_hand::int as quantity_on_hand,
        quantity_reserved::int as quantity_reserved,
        quantity_available::int as quantity_available,
        reorder_point::int as reorder_point,
        reorder_quantity::int as reorder_quantity,

        -- Location
        bin_location,

        -- Status
        lower(status) as inventory_status,

        -- Dates
        last_restocked::timestamp as last_restocked,
        last_counted::timestamp as last_counted,

        -- Timestamps
        created_at::timestamp as created_at,
        updated_at::timestamp as updated_at,

        -- Derived fields
        case
            when quantity_available <= 0 then 'Out of Stock'
            when quantity_available <= reorder_point then 'Reorder Needed'
            when quantity_available <= reorder_point * 1.5 then 'Low Stock'
            else 'Healthy'
        end as stock_health,

        round(
            nullif(quantity_available, 0)::numeric / nullif(reorder_point, 0) * 100, 1
        ) as stock_to_reorder_ratio_pct,

        days_between(last_restocked, current_date) as days_since_restock,
        days_between(last_counted, current_date) as days_since_count,

        current_timestamp as dbt_loaded_at,
        'stg_inventory' as dbt_model
    from source
    where inventory_id is not null
),

deduplicated as (
    select *
    from (
        select
            *,
            row_number() over (partition by inventory_id order by updated_at desc) as rn
        from cleaned
    ) t
    where rn = 1
)

select * from deduplicated