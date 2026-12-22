{{
    config(
        materialized='table',
        tags=['silver', 'intermediate']
    )
}}

with orders as (
    select * from {{ ref('stg_orders') }}
    where
        order_status not in ('cancelled', 'returned')
        and payment_status = 'completed'
),

user_orders as (
    select
        user_id,
        count(distinct order_id) as total_orders,
        sum(total) as lifetime_value,
        min(order_date) as first_order_date,
        max(order_date) as last_order_date,
        avg(total) as avg_order_value,
        count(distinct date_trunc('month', order_date)) as active_months,
        sum(case when order_date >= current_date - interval '30 days' then total else 0 end) as revenue_last_30d,
        sum(case when order_date >= current_date - interval '90 days' then total else 0 end) as revenue_last_90d,
        sum(case when order_date >= current_date - interval '365 days' then total else 0 end) as revenue_last_365d,
        count(case when order_date >= current_date - interval '30 days' then order_id end) as orders_last_30d,
        count(case when order_date >= current_date - interval '90 days' then order_id end) as orders_last_90d
    from orders
    group by user_id
),

enriched as (
    select
        uo.*,
        (last_order_date::date - first_order_date::date) as customer_lifespan_days,
        case
            when total_orders = 1 then 'One-time'
            when total_orders <= 3 then 'Occasional'
            when total_orders <= 10 then 'Regular'
            else 'Loyal'
        end as customer_frequency_segment,
        case
            when lifetime_value < 100 then 'Low Value'
            when lifetime_value < 500 then 'Medium Value'
            when lifetime_value < 2000 then 'High Value'
            else 'VIP'
        end as customer_value_segment,
        case
            when last_order_date >= current_date - interval '30 days' then 'Active'
            when last_order_date >= current_date - interval '90 days' then 'At Risk'
            when last_order_date >= current_date - interval '180 days' then 'Churning'
            else 'Churned'
        end as customer_status,
        current_timestamp as dbt_loaded_at
    from user_orders uo
)

select * from enriched