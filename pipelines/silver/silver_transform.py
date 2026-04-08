# Databricks notebook — Silver Layer DLT Transform
# =============================================================
# This DLT notebook is the ONLY silver pipeline code file.
# All table definitions are driven by silver_config.yml.
# Adding a new silver table = adding a config entry, zero code.
#
# Pattern:
#   Bronze Delta table (source)
#     → DLT streaming read
#     → APPLY CHANGES INTO (SCD Type 1 merge)
#     → Silver Delta table (target, Unity Catalog)
# =============================================================

import dlt
import yaml
import sys
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

# Resolve library path (works in both DLT and interactive)
sys.path.insert(0, "/Workspace/Repos/lakehouse-framework/libs")
from lakehouse_utils import PipelineLogger, KeyVaultUtils, SchemaUtils

# ------------------------------------------------------------------
# Pipeline-level context (injected via DLT pipeline configuration)
# ------------------------------------------------------------------
catalog        = spark.conf.get("catalog")
env            = spark.conf.get("env")
keyvault_scope = spark.conf.get("keyvault_scope")

logger = PipelineLogger(
    pipeline_name="silver_transform",
    env=env,
    catalog=catalog,
    layer="silver",
    spark=spark,
)

# ------------------------------------------------------------------
# Load silver table configs from YAML
# ------------------------------------------------------------------
CONFIG_PATH = "/Workspace/Repos/lakehouse-framework/pipelines/silver/silver_config.yml"

with open(CONFIG_PATH, "r") as f:
    silver_config = yaml.safe_load(f)

tables = silver_config.get("tables", [])
logger.info(f"Loaded {len(tables)} silver table configs", config_path=CONFIG_PATH)


# ------------------------------------------------------------------
# Helper: build one DLT APPLY CHANGES pipeline per table config
# ------------------------------------------------------------------
def register_silver_table(table_cfg: dict) -> None:
    """
    Dynamically register a DLT streaming source + APPLY CHANGES target
    from a single table config dictionary.

    Config keys:
        name            : target silver table name
        source_table    : bronze table name (in {catalog}.bronze schema)
        primary_keys    : list of merge key columns
        sequence_by     : column used to order CDC events (e.g. _ingestion_timestamp)
        except_columns  : columns to exclude from the target (optional)
        partition_by    : target partition columns (optional)
        track_history   : bool, set True for full CDC history (default False = SCD1)
    """
    table_name     = table_cfg["name"]
    source_table   = table_cfg["source_table"]
    primary_keys   = table_cfg["primary_keys"]
    sequence_col   = table_cfg.get("sequence_by", "_ingestion_timestamp")
    except_cols    = table_cfg.get("except_columns", [])
    partition_cols = table_cfg.get("partition_by", [])

    source_full   = f"{catalog}.bronze.{source_table}"
    target_full   = f"{catalog}.silver.{table_name}"

    logger.info(f"Registering silver table: {target_full}", source=source_full)

    # ── Step 1: DLT streaming view from Bronze ──────────────────────
    @dlt.view(name=f"bronze_{table_name}_raw")
    def bronze_source():
        return (
            spark.readStream
            .format("delta")
            .table(source_full)
            .withColumn("_processed_at", F.current_timestamp())
        )

    # ── Step 2: APPLY CHANGES INTO → Silver (SCD Type 1) ────────────
    dlt.create_streaming_table(
        name=table_name,
        comment=f"Silver layer — {table_name}. SCD1 merge from {source_full}.",
        table_properties={
            "quality": "silver",
            "delta.autoOptimize.optimizeWrite": "true",
            "delta.autoOptimize.autoCompact":   "true",
            "pipelines.autoOptimize.zOrderCols": ",".join(primary_keys),
        },
        partition_cols=partition_cols or None,
    )

    dlt.apply_changes(
        target      = table_name,
        source      = f"bronze_{table_name}_raw",
        keys        = primary_keys,
        sequence_by = sequence_col,
        except_column_list = except_cols,
        stored_as_scd_type = 1,          # SCD Type 1 — overwrite
    )


# ------------------------------------------------------------------
# Register all tables from config
# ------------------------------------------------------------------
for table_cfg in tables:
    try:
        register_silver_table(table_cfg)
    except Exception as e:
        logger.error(
            f"Failed to register silver table: {table_cfg.get('name')}",
            error=str(e),
        )
        raise
