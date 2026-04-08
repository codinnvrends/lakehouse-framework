-- ============================================================
-- Gold model: fact_orders
-- ============================================================
-- Core fact table joining orders + customers + products.
-- Grain: one row per order_id.
-- Materialized as a full Delta table (replaced on each run).
-- ============================================================

{{
  config(
    materialized  = 'table',
    file_format   = 'delta',
    partition_by  = {'field': 'order_date', 'data_type': 'date'},
    tags          = ['gold', 'orders', 'fact'],
  )
}}

with orders as (

    select * from {{ ref('stg_orders') }}

),

customers as (

    select * from {{ ref('stg_customers') }}

),

order_items as (

    select
        order_id,
        count(*)                             as line_item_count,
        sum(cast(quantity as bigint))        as total_quantity,
        sum(cast(unit_price as decimal(18,2))
            * cast(quantity as bigint))      as gross_item_value
    from {{ source('silver', 'order_items') }}
    group by order_id

),

joined as (

    select
        -- Keys
        o.order_id,
        o.customer_id,

        -- Customer attributes (denormalised for analytics performance)
        c.full_name                          as customer_name,
        c.email                              as customer_email,
        c.city                              as customer_city,
        c.state                             as customer_state,
        c.country                           as customer_country,

        -- Order dates
        o.order_date,
        o.shipped_date,
        o.delivered_date,

        -- Derived date parts (for BI slicing without transforms)
        year(o.order_date)                   as order_year,
        month(o.order_date)                  as order_month,
        quarter(o.order_date)                as order_quarter,
        dayofweek(o.order_date)              as order_day_of_week,

        -- Fulfilment metrics
        case
            when o.shipped_date is not null
            then datediff(o.shipped_date, o.order_date)
        end                                  as days_to_ship,

        case
            when o.delivered_date is not null
            then datediff(o.delivered_date, o.order_date)
        end                                  as days_to_deliver,

        -- Financial
        o.total_amount,
        o.discount_amount,
        o.tax_amount,
        o.net_amount,

        -- Order items summary
        coalesce(oi.line_item_count, 0)      as line_item_count,
        coalesce(oi.total_quantity, 0)       as total_quantity,
        coalesce(oi.gross_item_value, 0)     as gross_item_value,

        -- Status flags
        o.status,
        o.is_cancelled,
        o.is_delivered,

        -- Audit
        o._ingestion_timestamp,
        current_timestamp()                  as _dbt_updated_at

    from orders o
    left join customers c
        on o.customer_id = c.customer_id
    left join order_items oi
        on o.order_id = oi.order_id

)

select * from joined
