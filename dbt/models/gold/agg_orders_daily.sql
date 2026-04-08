-- ============================================================
-- Gold model: agg_orders_daily
-- ============================================================
-- Pre-aggregated daily order metrics.
-- Grain: one row per (order_date, country).
-- Serves dashboards and reporting without hit on fact table.
-- ============================================================

{{
  config(
    materialized  = 'table',
    file_format   = 'delta',
    partition_by  = {'field': 'order_date', 'data_type': 'date'},
    tags          = ['gold', 'orders', 'aggregate'],
  )
}}

with fact as (

    select * from {{ ref('fact_orders') }}

),

daily as (

    select
        order_date,
        order_year,
        order_month,
        order_quarter,
        customer_country                        as country,

        -- Volume metrics
        count(order_id)                         as total_orders,
        count(distinct customer_id)             as unique_customers,
        sum(line_item_count)                    as total_line_items,
        sum(total_quantity)                     as total_units_sold,

        -- Financial metrics
        sum(total_amount)                       as gross_revenue,
        sum(discount_amount)                    as total_discounts,
        sum(tax_amount)                         as total_tax,
        sum(net_amount)                         as net_revenue,
        avg(net_amount)                         as avg_order_value,
        max(net_amount)                         as max_order_value,
        min(net_amount)                         as min_order_value,

        -- Fulfilment metrics
        countif(is_delivered)                   as delivered_orders,
        countif(is_cancelled)                   as cancelled_orders,
        round(
            countif(is_cancelled) * 100.0
            / nullif(count(order_id), 0), 2
        )                                       as cancellation_rate_pct,
        avg(days_to_ship)                       as avg_days_to_ship,
        avg(days_to_deliver)                    as avg_days_to_deliver,

        current_timestamp()                     as _dbt_updated_at

    from fact
    group by
        order_date,
        order_year,
        order_month,
        order_quarter,
        customer_country

)

select * from daily
