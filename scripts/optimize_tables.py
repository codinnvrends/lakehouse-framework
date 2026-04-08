# Databricks notebook — Optimize Gold Tables
# =============================================================
# Runs OPTIMIZE + VACUUM on all Delta tables in a given schema.
# Called as a workflow task after dbt gold runs complete.
# Parameters injected via workflow base_parameters.
# =============================================================

import sys
sys.path.insert(0, "/Workspace/Repos/lakehouse-framework/libs")

from lakehouse_utils import PipelineLogger, SparkUtils

# ------------------------------------------------------------------
# Widget parameters (injected from Databricks Workflow task)
# ------------------------------------------------------------------
catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")
env     = dbutils.widgets.get("env")

logger = PipelineLogger(
    pipeline_name="optimize_tables",
    env=env,
    catalog=catalog,
    layer=schema,
    spark=spark,
)

# ------------------------------------------------------------------
# Discover all Delta tables in the target schema
# ------------------------------------------------------------------
tables_df = spark.sql(f"SHOW TABLES IN {catalog}.{schema}")
tables = [row["tableName"] for row in tables_df.collect()]

logger.info(f"Found {len(tables)} tables to optimize", schema=f"{catalog}.{schema}")

# ------------------------------------------------------------------
# Optimize each table
# ------------------------------------------------------------------
results = []
for table_name in tables:
    try:
        logger.info(f"Optimizing {catalog}.{schema}.{table_name}")
        SparkUtils.optimize_table(spark, catalog, schema, table_name)
        results.append({"table": table_name, "status": "success"})
    except Exception as e:
        logger.error(f"Failed to optimize {table_name}", error=str(e))
        results.append({"table": table_name, "status": "failed", "error": str(e)})

# ------------------------------------------------------------------
# Summary
# ------------------------------------------------------------------
success_count = sum(1 for r in results if r["status"] == "success")
failed_count  = sum(1 for r in results if r["status"] == "failed")

logger.log_run_summary(
    status="SUCCESS" if failed_count == 0 else "PARTIAL_FAILURE",
    records_in=len(tables),
    records_out=success_count,
    error_message=f"{failed_count} tables failed" if failed_count else None,
)

if failed_count > 0:
    failed_tables = [r["table"] for r in results if r["status"] == "failed"]
    raise RuntimeError(f"Optimize failed for tables: {failed_tables}")

print(f"Optimize complete — {success_count}/{len(tables)} tables successful")
