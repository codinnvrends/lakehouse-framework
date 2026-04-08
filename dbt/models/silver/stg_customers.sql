-- ============================================================
-- Silver model: stg_customers
-- ============================================================

{{
  config(
    unique_key = ['customer_id'],
    tags       = ['silver', 'customers'],
  )
}}

with source as (

    select * from {{ source('silver', 'customers') }}

),

standardised as (

    select
        customer_id,

        -- Name standardisation
        initcap(trim(first_name))           as first_name,
        initcap(trim(last_name))            as last_name,
        concat(
            initcap(trim(first_name)), ' ',
            initcap(trim(last_name))
        )                                   as full_name,

        -- Contact
        lower(trim(email))                  as email,
        trim(phone)                         as phone,

        -- Geography
        trim(city)                          as city,
        trim(state)                         as state,
        trim(country)                       as country,
        trim(postal_code)                   as postal_code,

        -- Dates
        cast(created_date as date)          as created_date,
        cast(updated_date as date)          as updated_date,

        -- Audit
        _ingestion_timestamp,
        current_timestamp()                 as _dbt_updated_at

    from source
    where customer_id is not null

)

select * from standardised
