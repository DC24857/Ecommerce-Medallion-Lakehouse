{{
    config(
        materialized='table',
        tags=['silver', 'intermediate']
    )
}}

with order_items as (
    select * from {{ ref('stg_order_items') }}
),

orders as (
    select
        order_id,
        user_id,
        order_date,
        order_status,
        payment_status
    from {{ ref('stg_orders') }}
),

products as (
    select
        product_id,
        product_name,
        category,
        subcategory,
        brand,
        price as product_price,
        cost as product_cost
    from {{ ref('stg_products') }}
),

enriched as (
    select
        oi.order_item_id,
        oi.order_id,
        o.user_id,
        o.order_date,
        o.order_status,
        o.payment_status,
        oi.product_id,
        p.product_name,
        p.category,
        p.subcategory,
        p.brand,
        oi.quantity,
        oi.unit_price,
        oi.discount,
        oi.line_total,
        oi.discount_pct,
        oi.effective_unit_price,
        p.product_cost,
        round(oi.line_total - (p.product_cost * oi.quantity), 2) as gross_profit,
        round((oi.line_total - (p.product_cost * oi.quantity)) / nullif(oi.line_total, 0) * 100, 2) as gross_margin_pct,
        oi.dbt_loaded_at
    from order_items oi
        inner join orders o on oi.order_id = o.order_id
        left join products p on oi.product_id = p.product_id
    where
        o.order_status not in ('cancelled', 'returned')
        and o.payment_status = 'completed'
)

select * from enriched