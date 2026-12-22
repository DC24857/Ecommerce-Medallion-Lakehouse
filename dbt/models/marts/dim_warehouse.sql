{{
    config(
        materialized='table',
        tags=['gold', 'dimension'],
        unique_key='warehouse_id'
    )
}}

with inventory as (
    select * from {{ ref('stg_inventory') }}
),

warehouse_agg as (
    select
        warehouse_id,
        max(warehouse_name) as warehouse_name,
        count(distinct product_id) as product_count,
        sum(quantity_on_hand) as total_quantity_on_hand,
        sum(quantity_available) as total_quantity_available,
        sum(quantity_reserved) as total_quantity_reserved,
        count(distinct case when inventory_status = 'out_of_stock' then product_id end) as products_out_of_stock,
        count(distinct case when inventory_status = 'low_stock' then product_id end) as products_low_stock,
        min(last_counted) as earliest_last_counted,
        max(last_counted) as latest_last_counted
    from inventory
    group by warehouse_id
),

final as (
    select
        -- Primary key
        warehouse_id,

        -- Attributes
        warehouse_name,

        -- Location parsing
        case
            when warehouse_name like '%East%' then 'US-East'
            when warehouse_name like '%West%' then 'US-West'
            when warehouse_name like '%Central%' then 'US-Central'
            when warehouse_name like '%European%' then 'EU-West'
            when warehouse_name like '%Asia%' then 'APAC-Southeast'
            else 'Unknown'
        end as region,

        case
            when warehouse_name like '%USA%' or warehouse_name like '%US%' then 'USA'
            when warehouse_name like '%EU%' or warehouse_name like '%Netherlands%' then 'Netherlands'
            when warehouse_name like '%Singapore%' then 'Singapore'
            else 'Unknown'
        end as country,

        -- Metrics
        product_count,
        total_quantity_on_hand,
        total_quantity_available,
        total_quantity_reserved,
        products_out_of_stock,
        products_low_stock,

        -- Health indicators
        round(
            total_quantity_available::numeric / nullif(total_quantity_on_hand, 0) * 100, 1
        ) as availability_pct,

        round(
            products_out_of_stock::numeric / nullif(product_count, 0) * 100, 1
        ) as stockout_rate_pct,

        round(
            products_low_stock::numeric / nullif(product_count, 0) * 100, 1
        ) as low_stock_rate_pct,

        -- Timestamps
        earliest_last_counted,
        latest_last_counted,
        days_between(latest_last_counted, current_date) as days_since_last_full_count,

        -- Metadata
        current_timestamp as dbt_loaded_at,
        current_timestamp as dbt_updated_at
    from warehouse_agg
)

select * from final