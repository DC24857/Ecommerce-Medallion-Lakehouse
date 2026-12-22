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
        cluster_by=["user_key", "order_status"]
    )
}}

with orders as (
    select * from {{ ref('stg_orders') }}
    where order_status not in ('cancelled', 'returned')
),

users as (
    select
        user_id,
        user_id as user_key
    from {{ ref('dim_users') }}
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
        o.order_id as order_key,
        u.user_key,
        d.date_key as order_date_key,
        to_char(o.order_date, 'YYYYMMDDHH24MISS')::bigint as order_timestamp_key,

        -- Order identifiers
        o.order_id,

        -- Dates
        o.order_date,
        o.order_date_day,
        o.order_week,
        o.order_month,
        o.order_quarter,
        o.order_day_of_week,
        o.order_hour,
        o.day_type,

        -- Status
        o.order_status,
        o.payment_status,
        o.payment_method,
        o.is_fulfilled,
        o.is_returned,

        -- Financials
        o.subtotal,
        o.tax,
        o.shipping,
        o.total as order_total,
        o.currency,
        o.order_size_tier,

        -- Shipping info
        o.ship_city,
        o.ship_state,
        o.ship_zip_code,
        o.ship_country,
        o.bill_city,
        o.bill_state,
        o.bill_zip_code,
        o.bill_country,

        -- Metadata
        o.created_at,
        o.updated_at,
        o.dbt_loaded_at,
        current_timestamp as dbt_updated_at
    from orders o
        inner join users u on o.user_id = u.user_id
        inner join date_dim d on o.order_date_day = d.date_actual
)

select * from final