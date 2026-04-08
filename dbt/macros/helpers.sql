-- ============================================================
-- dbt Macros — Reusable Jinja helpers for the lakehouse
-- ============================================================

-- ------------------------------------------------------------------
-- generate_schema_name
-- ------------------------------------------------------------------
-- Override dbt's default schema naming so that custom schema
-- declarations in dbt_project.yml are respected exactly, without
-- dbt prepending the profile target schema.
-- ------------------------------------------------------------------
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}


-- ------------------------------------------------------------------
-- generate_database_name
-- ------------------------------------------------------------------
-- Always use the 'catalog' var so all models land in the correct
-- Unity Catalog for the active environment.
-- ------------------------------------------------------------------
{% macro generate_database_name(custom_database_name, node) -%}
    {{ var('catalog') }}
{%- endmacro %}


-- ------------------------------------------------------------------
-- current_env
-- ------------------------------------------------------------------
-- Returns the current environment name from dbt vars.
-- Usage: {{ current_env() }}
-- ------------------------------------------------------------------
{% macro current_env() %}
    {{ var('env', 'dev') }}
{% endmacro %}


-- ------------------------------------------------------------------
-- audit_columns
-- ------------------------------------------------------------------
-- Append standard audit columns to any SELECT.
-- Usage: SELECT *, {{ audit_columns() }} FROM ...
-- ------------------------------------------------------------------
{% macro audit_columns() %}
    current_timestamp()  as _dbt_updated_at,
    '{{ invocation_id }}' as _dbt_run_id,
    '{{ var("env") }}'   as _env
{% endmacro %}


-- ------------------------------------------------------------------
-- safe_divide
-- ------------------------------------------------------------------
-- Null-safe division to avoid divide-by-zero errors.
-- Usage: {{ safe_divide('numerator_col', 'denominator_col') }}
-- ------------------------------------------------------------------
{% macro safe_divide(numerator, denominator) %}
    case
        when {{ denominator }} = 0 or {{ denominator }} is null
        then null
        else {{ numerator }} / {{ denominator }}
    end
{% endmacro %}


-- ------------------------------------------------------------------
-- date_spine_filter
-- ------------------------------------------------------------------
-- Standard date range filter for incremental models.
-- Uses lookback window to catch late-arriving data.
-- Usage: WHERE {{ date_spine_filter('order_date', lookback_days=3) }}
-- ------------------------------------------------------------------
{% macro date_spine_filter(date_col, lookback_days=3) %}
    {% if is_incremental() %}
        {{ date_col }} >= dateadd(day, -{{ lookback_days }}, (select max({{ date_col }}) from {{ this }}))
    {% else %}
        1 = 1
    {% endif %}
{% endmacro %}


-- ------------------------------------------------------------------
-- log_model_run
-- ------------------------------------------------------------------
-- Post-hook macro that logs model completion to pipeline_audit.
-- Auto-applied via dbt_project.yml post-hooks on gold models.
-- Usage in post-hook: {{ log_model_run() }}
-- ------------------------------------------------------------------
{% macro log_model_run() %}
    insert into {{ var('catalog') }}.observability.pipeline_audit (
        run_id, pipeline_name, env, layer, table_name,
        status, started_at, ended_at, duration_secs
    )
    values (
        '{{ invocation_id }}',
        '{{ model.name }}',
        '{{ var("env") }}',
        '{{ model.config.tags | join(",") }}',
        '{{ model.name }}',
        'SUCCESS',
        current_timestamp(),
        current_timestamp(),
        0
    )
{% endmacro %}
