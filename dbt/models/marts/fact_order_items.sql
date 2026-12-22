{{
    config(
        materialized='table',
        tags=['gold', 'fact'],
        partition_by={
            "field": "order_date_key",
            "data_type": "int",
            "range": {
                "start": 20220101,
                "end": 20261231,
                "interval": 10000
            }
        },
        cluster_by=["user_key", "product_key", "order_status"]
    )
}}

with order_items as (
    select * from {{ ref('int_order_items_enriched') }}
),

users as (
    select
        user_id,
        user_id as user_key
    from {{ ref('dim_users') }}
),

products as (
    select
        product_id,
        product_id as product_key
    from {{ ref('dim_products') }}
),

date_dim as (
    select
        date_key,
        date_actual
    from {{ ref('dim_date') }}
),

final as (
    select
        -- Surrogate keys
        oi.order_item_id as order_item_key,
        oi.order_id as order_key,
        u.user_key,
        p.product_key,
        d.date_key as order_date_key,
        to_char(oi.order_date, 'YYYYMMDDHH24MISS')::bigint as order_timestamp_key,

        -- Order context
        oi.order_status,
        oi.payment_status,

        -- Product context
        oi.product_name,
        oi.category,
        oi.subcategory,
        oi.brand,

        -- Quantities and pricing
        oi.quantity,
        oi.unit_price,
        oi.discount,
        oi.discount_pct,
        oi.line_total as revenue,
        oi.product_cost as unit_cost,
        (oi.product_cost * oi.quantity) as total_cost,
        oi.gross_profit,
        oi.gross_margin_pct,
        oi.effective_unit_price,

        -- Metadata
        oi.dbt_loaded_at,
        current_timestamp as dbt_updated_at
    from order_items oi
        inner join users u on oi.user_id = u.user_id
        inner join products p on oi.product_id = p.product_id
        inner join date_dim d on oi.order_date::date = d.date_actual
)

select * from final