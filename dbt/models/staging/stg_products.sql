{{
    config(
        materialized='view',
        tags=['silver', 'staging']
    )
}}

with source as (
    select * from {{ source('bronze', 'products') }}
),

cleaned as (
    select
        -- Primary key
        product_id,

        -- Product identifiers
        upper(trim(sku)) as sku,
        trim(name) as product_name,
        trim(description) as description,

        -- Categorization
        initcap(lower(category)) as category,
        initcap(lower(subcategory)) as subcategory,
        trim(brand) as brand,

        -- Pricing
        price::numeric(12, 2) as price,
        cost::numeric(12, 2) as cost,
        round((price - cost) / nullif(price, 0) * 100, 2) as margin_pct,

        -- Physical attributes
        weight_kg::numeric(8, 3) as weight_kg,
        dimensions_cm ->> 'length' as length_cm,
        dimensions_cm ->> 'width' as width_cm,
        dimensions_cm ->> 'height' as height_cm,
        round(
            (dimensions_cm ->> 'length')::numeric *
            (dimensions_cm ->> 'width')::numeric *
            (dimensions_cm ->> 'height')::numeric / 1000000, 3
        ) as volume_m3,

        -- Variants
        lower(trim(color)) as color,
        upper(trim(size)) as size,

        -- Tags array
        tags,

        -- Status
        is_active::boolean as is_active,

        -- Timestamps
        created_at::timestamp as created_at,
        updated_at::timestamp as updated_at,

        -- Derived fields
        case
            when price < 25 then 'Budget'
            when price < 100 then 'Mid-Range'
            when price < 500 then 'Premium'
            else 'Luxury'
        end as price_tier,

        current_timestamp as dbt_loaded_at,
        'stg_products' as dbt_model
    from source
    where product_id is not null
),

deduplicated as (
    select *
    from (
        select
            *,
            row_number() over (partition by product_id order by updated_at desc) as rn
        from cleaned
    ) t
    where rn = 1
)

select * from deduplicated