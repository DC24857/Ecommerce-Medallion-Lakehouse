{{
    config(
        materialized='table',
        tags=['gold', 'fact'],
        partition_by={
            "field": "snapshot_date_key",
            "data_type": "int",
            "range": {
                "start": 20220101,
                "end": 20261231,
                "interval": 10000
            }
        },
        cluster_by=["warehouse_key", "product_key"]
    )
}}

with inventory as (
    select * from {{ ref('stg_inventory') }}
),

products as (
    select
        product_id,
        product_id as product_key
    from {{ ref('dim_products') }}
),

warehouses as (
    select
        warehouse_id,
        warehouse_id as warehouse_key
    from {{ ref('dim_warehouse') }}
),

date_dim as (
    select
        date_key,
        date_actual
    from {{ ref('dim_date') }}
),

-- Create daily snapshots from inventory records
snapshots as (
    select
        i.inventory_id,
        i.product_id,
        i.warehouse_id,
        i.quantity_on_hand,
        i.quantity_reserved,
        i.quantity_available,
        i.reorder_point,
        i.reorder_quantity,
        i.bin_location,
        i.inventory_status,
        i.stock_health,
        i.stock_to_reorder_ratio_pct,
        i.last_restocked,
        i.last_counted,
        i.updated_at,
        -- Generate snapshot dates from last_restocked to today
        generate_series(
            date_trunc('day', i.last_restocked),
            current_date,
            interval '1 day'
        )::date as snapshot_date
    from inventory i
),

final as (
    select
        -- Surrogate keys
        s.product_id as product_key,
        s.warehouse_id as warehouse_key,
        dd.date_key as snapshot_date_key,

        -- Inventory measures
        s.quantity_on_hand,
        s.quantity_reserved,
        s.quantity_available,
        s.reorder_point,
        s.reorder_quantity,
        s.bin_location,
        s.inventory_status,
        s.stock_health,
        s.stock_to_reorder_ratio_pct,

        -- Derived measures
        case when s.quantity_available <= 0 then 1 else 0 end as is_stockout,
        case when s.quantity_available <= s.reorder_point then 1 else 0 end as is_below_reorder,
        greatest(s.reorder_point - s.quantity_available, 0) as units_to_reorder,

        -- Timestamps
        s.last_restocked,
        s.last_counted,
        s.updated_at as inventory_updated_at,

        -- Metadata
        current_timestamp as dbt_loaded_at,
        current_timestamp as dbt_updated_at
    from snapshots s
        inner join products p on s.product_id = p.product_id
        inner join warehouses w on s.warehouse_id = w.warehouse_id
        inner join date_dim dd on s.snapshot_date = dd.date_actual
)

select * from final