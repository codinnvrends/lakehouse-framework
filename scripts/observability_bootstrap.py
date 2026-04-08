# Databricks notebook — Observability Bootstrap
# =============================================================
# Run once per environment to set up the observability schema,
# pipeline_audit table, and configure Databricks→Log Analytics
# diagnostic log forwarding.
#
# Run via: databricks bundle run observability_bootstrap --target dev
# =============================================================

import sys
sys.path.insert(0, "/Workspace/Repos/lakehouse-framework/libs")

from lakehouse_utils import KeyVaultUtils, PipelineLogger

catalog        = dbutils.widgets.get("catalog")
env            = dbutils.widgets.get("env")
keyvault_scope = dbutils.widgets.get("keyvault_scope")

kv = KeyVaultUtils(scope=keyvault_scope, dbutils=dbutils)

# ------------------------------------------------------------------
# 1. Create observability schema
# ------------------------------------------------------------------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.observability")
print(f"[OK] Schema {catalog}.observability ready")

# ------------------------------------------------------------------
# 2. Create pipeline_audit table (idempotent)
# ------------------------------------------------------------------
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.observability.pipeline_audit (
        run_id        STRING        NOT NULL,
        pipeline_name STRING        NOT NULL,
        env           STRING        NOT NULL,
        layer         STRING,
        table_name    STRING,
        status        STRING        NOT NULL,
        records_in    BIGINT,
        records_out   BIGINT,
        error_message STRING,
        started_at    TIMESTAMP,
        ended_at      TIMESTAMP,
        duration_secs BIGINT,
        extra         MAP<STRING, STRING>
    )
    USING DELTA
    PARTITIONED BY (env, layer)
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
    COMMENT 'Centralised pipeline run audit log — all environments'
""")
print(f"[OK] Table {catalog}.observability.pipeline_audit ready")

# ------------------------------------------------------------------
# 3. Create a data_quality_failures table for dbt test tracking
# ------------------------------------------------------------------
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.observability.dq_failures (
        run_id         STRING,
        env            STRING,
        model_name     STRING,
        test_name      STRING,
        column_name    STRING,
        failure_count  BIGINT,
        sample_values  STRING,
        recorded_at    TIMESTAMP
    )
    USING DELTA
    PARTITIONED BY (env)
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'dbt test failure log for audit and trending'
""")
print(f"[OK] Table {catalog}.observability.dq_failures ready")

# ------------------------------------------------------------------
# 4. Create a useful monitoring view — last 7 days pipeline health
# ------------------------------------------------------------------
spark.sql(f"""
    CREATE OR REPLACE VIEW {catalog}.observability.v_pipeline_health AS
    SELECT
        env,
        layer,
        pipeline_name,
        status,
        count(*)                        as run_count,
        avg(duration_secs)              as avg_duration_secs,
        max(duration_secs)              as max_duration_secs,
        sum(records_in)                 as total_records_in,
        sum(records_out)                as total_records_out,
        max(ended_at)                   as last_run_at,
        countif(status = 'FAILED')      as failure_count,
        countif(status = 'SUCCESS')     as success_count
    FROM {catalog}.observability.pipeline_audit
    WHERE ended_at >= dateadd(day, -7, current_timestamp())
    GROUP BY env, layer, pipeline_name, status
""")
print(f"[OK] View {catalog}.observability.v_pipeline_health ready")

print(f"\nObservability bootstrap complete for env={env}, catalog={catalog}")
