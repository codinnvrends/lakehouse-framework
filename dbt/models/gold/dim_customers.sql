-- ============================================================
-- Gold model: dim_customers
-- ============================================================
-- Customer dimension with enriched business attributes.
-- Grain: one row per customer_id.
-- ============================================================

{{
  config(
    materialized = 'table',
    file_format  = 'delta',
    tags         = ['gold', 'customers', 'dimension'],
  )
}}

with customers as (

    select * from {{ ref('stg_customers') }}

),

order_summary as (

    select
        customer_id,
        count(order_id)                     as lifetime_order_count,
        sum(net_amount)                     as lifetime_net_revenue,
        avg(net_amount)                     as avg_order_value,
        min(order_date)                     as first_order_date,
        max(order_date)                     as last_order_date,
        countif(is_cancelled)               as cancelled_order_count,
        datediff(current_date(), max(order_date))
                                            as days_since_last_order
    from {{ ref('fact_orders') }}
    group by customer_id

),

enriched as (

    select
        c.customer_id,
        c.full_name,
        c.email,
        c.phone,
        c.city,
        c.state,
        c.country,
        c.postal_code,
        c.created_date,
        c.updated_date,

        -- Order history
        coalesce(o.lifetime_order_count, 0) as lifetime_order_count,
        coalesce(o.lifetime_net_revenue, 0) as lifetime_net_revenue,
        coalesce(o.avg_order_value, 0)      as avg_order_value,
        o.first_order_date,
        o.last_order_date,
        coalesce(o.days_since_last_order, null)
                                            as days_since_last_order,
        coalesce(o.cancelled_order_count, 0) as cancelled_order_count,

        -- Customer segment (simple RFM-lite tier)
        case
            when o.lifetime_net_revenue >= 10000 then 'platinum'
            when o.lifetime_net_revenue >= 5000  then 'gold'
            when o.lifetime_net_revenue >= 1000  then 'silver'
            when o.lifetime_net_revenue > 0      then 'bronze'
            else 'prospect'
        end                                 as customer_tier,

        -- Activity status
        case
            when o.days_since_last_order <= 90  then 'active'
            when o.days_since_last_order <= 365 then 'at_risk'
            when o.days_since_last_order > 365  then 'churned'
            else 'new'
        end                                 as activity_status,

        current_timestamp()                 as _dbt_updated_at

    from customers c
    left join order_summary o
        on c.customer_id = o.customer_id

)

select * from enriched
