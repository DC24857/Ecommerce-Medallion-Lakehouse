{{
    config(
        materialized='table',
        tags=['gold', 'dimension'],
        unique_key='product_id'
    )
}}

with products as (
    select * from {{ ref('stg_products') }}
),

order_aggregates as (
    select
        product_id,
        count(distinct order_id) as total_orders,
        sum(quantity) as total_quantity_sold,
        sum(line_total) as total_revenue,
        avg(effective_unit_price) as avg_selling_price,
        min(order_date) as first_sale_date,
        max(order_date) as last_sale_date,
        count(distinct user_id) as unique_customers
    from {{ ref('int_order_items_enriched') }}
    group by product_id
),

inventory_aggregates as (
    select
        product_id,
        sum(quantity_on_hand) as total_inventory_on_hand,
        sum(quantity_available) as total_inventory_available,
        sum(quantity_reserved) as total_inventory_reserved,
        count(distinct warehouse_id) as warehouse_count,
        min(case when inventory_status = 'out_of_stock' then 1 else 0 end) as has_stockout
    from {{ ref('stg_inventory') }}
    group by product_id
),

final as (
    select
        -- Primary key
        p.product_id,

        -- Product identifiers
        p.sku,
        p.product_name,
        p.description,
        p.category,
        p.subcategory,
        p.brand,

        -- Pricing
        p.price as current_price,
        p.cost as current_cost,
        p.margin_pct,

        -- Physical attributes
        p.weight_kg,
        p.length_cm,
        p.width_cm,
        p.height_cm,
        p.volume_m3,
        p.color,
        p.size,
        p.tags,

        -- Status
        p.is_active,
        p.price_tier,

        -- Sales metrics
        coalesce(oa.total_orders, 0) as total_orders,
        coalesce(oa.total_quantity_sold, 0) as total_quantity_sold,
        coalesce(oa.total_revenue, 0) as total_revenue,
        oa.avg_selling_price,
        oa.first_sale_date,
        oa.last_sale_date,
        oa.unique_customers,

        -- Inventory metrics
        coalesce(ia.total_inventory_on_hand, 0) as total_inventory_on_hand,
        coalesce(ia.total_inventory_available, 0) as total_inventory_available,
        coalesce(ia.total_inventory_reserved, 0) as total_inventory_reserved,
        ia.warehouse_count,
        case when ia.has_stockout = 1 then true else false end as has_experienced_stockout,

        -- Derived metrics
        case
            when oa.total_revenue > 0 then round(oa.total_revenue / nullif(oa.total_quantity_sold, 0), 2)
            else null
        end as revenue_per_unit,

        round(
            coalesce(ia.total_inventory_available, 0)::numeric / nullif(oa.total_quantity_sold / 365.0, 0), 1
        ) as days_of_inventory_remaining,

        -- Timestamps
        p.created_at as product_created_at,
        p.updated_at as product_updated_at,

        -- Metadata
        p.dbt_loaded_at,
        current_timestamp as dbt_updated_at
    from products p
        left join order_aggregates oa on p.product_id = oa.product_id
        left join inventory_aggregates ia on p.product_id = ia.product_id
)

select * from final