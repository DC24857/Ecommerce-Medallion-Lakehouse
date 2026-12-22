{{
    config(
        materialized='table',
        tags=['gold', 'dimension'],
        unique_key='user_id'
    )
}}

with users as (
    select * from {{ ref('stg_users') }}
),

user_summary as (
    select * from {{ ref('int_user_order_summary') }}
),

final as (
    select
        -- Primary key
        u.user_id,

        -- User attributes
        u.email,
        u.first_name,
        u.last_name,
        u.full_name,
        u.phone_clean as phone,
        u.date_of_birth,
        u.gender,
        u.street,
        u.city,
        u.state,
        u.zip_code,
        u.country,

        -- Timestamps
        u.created_at as user_created_at,
        u.updated_at as user_updated_at,

        -- Status
        u.is_active,
        u.loyalty_tier,
        u.marketing_opt_in,
        u.acquisition_source,

        -- Demographics
        u.cohort_month,
        u.age_at_signup,
        u.generation,

        -- Behavioral metrics (from summary)
        coalesce(us.total_orders, 0) as total_orders,
        coalesce(us.lifetime_value, 0) as lifetime_value,
        us.first_order_date,
        us.last_order_date,
        us.avg_order_value,
        us.active_months,
        us.revenue_last_30d,
        us.revenue_last_90d,
        us.revenue_last_365d,
        us.orders_last_30d,
        us.orders_last_90d,
        us.customer_lifespan_days,
        us.customer_frequency_segment,
        us.customer_value_segment,
        us.customer_status,

        -- Metadata
        u.dbt_loaded_at,
        current_timestamp as dbt_updated_at
    from users u
        left join user_summary us on u.user_id = us.user_id
)

select * from final