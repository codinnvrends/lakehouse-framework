-- ============================================================
-- Silver model: stg_orders
-- ============================================================
-- Thin standardisation layer on top of the DLT silver table.
-- Casts types, renames fields to business naming conventions,
-- and applies lightweight business rules (no joins here).
-- ============================================================

{{
  config(
    unique_key        = ['order_id'],
    partition_by      = {'field': 'order_date', 'data_type': 'date'},
    tags              = ['silver', 'orders'],
  )
}}

with source as (

    select * from {{ source('silver', 'orders') }}

),

standardised as (

    select
        -- Keys
        order_id,
        customer_id,

        -- Dates
        cast(order_date as date)                    as order_date,
        cast(shipped_date as date)                  as shipped_date,
        cast(delivered_date as date)                as delivered_date,

        -- Amounts
        cast(total_amount as decimal(18, 2))        as total_amount,
        cast(discount_amount as decimal(18, 2))     as discount_amount,
        cast(tax_amount as decimal(18, 2))          as tax_amount,
        total_amount - discount_amount + tax_amount as net_amount,

        -- Status normalisation
        lower(trim(status))                         as status,

        -- Flags
        case
            when lower(trim(status)) = 'cancelled' then true
            else false
        end                                         as is_cancelled,

        case
            when delivered_date is not null then true
            else false
        end                                         as is_delivered,

        -- Audit
        _ingestion_timestamp,
        _batch_id,
        current_timestamp()                         as _dbt_updated_at

    from source
    where order_id is not null

)

select * from standardised
