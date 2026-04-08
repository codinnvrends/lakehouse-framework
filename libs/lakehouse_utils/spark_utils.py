"""
spark_utils.py
--------------
Reusable Spark/Delta helper functions used across bronze, silver, and gold layers.
All methods are stateless and accept a SparkSession explicitly to remain testable.
"""

from __future__ import annotations

import re
from typing import Optional, List
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from delta.tables import DeltaTable


class SparkUtils:
    """Collection of reusable Spark and Delta Lake helpers."""

    # ------------------------------------------------------------------
    # Delta table operations
    # ------------------------------------------------------------------

    @staticmethod
    def table_exists(spark: SparkSession, catalog: str, schema: str, table: str) -> bool:
        """Return True if the Unity Catalog table exists."""
        try:
            spark.sql(f"DESCRIBE TABLE {catalog}.{schema}.{table}")
            return True
        except Exception:
            return False

    @staticmethod
    def create_schema_if_not_exists(
        spark: SparkSession, catalog: str, schema: str, location: Optional[str] = None
    ) -> None:
        """Idempotently create a Unity Catalog schema (database)."""
        location_clause = f"LOCATION '{location}'" if location else ""
        spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} {location_clause}"
        )

    @staticmethod
    def optimize_table(
        spark: SparkSession,
        catalog: str,
        schema: str,
        table: str,
        zorder_cols: Optional[List[str]] = None,
    ) -> None:
        """Run OPTIMIZE (and optional Z-ORDER) on a Delta table."""
        full_name = f"{catalog}.{schema}.{table}"
        zorder_clause = ""
        if zorder_cols:
            cols = ", ".join(zorder_cols)
            zorder_clause = f"ZORDER BY ({cols})"
        spark.sql(f"OPTIMIZE {full_name} {zorder_clause}")

    @staticmethod
    def vacuum_table(
        spark: SparkSession,
        catalog: str,
        schema: str,
        table: str,
        retention_hours: int = 168,
    ) -> None:
        """Vacuum a Delta table. Default retention = 7 days."""
        full_name = f"{catalog}.{schema}.{table}"
        spark.sql(f"VACUUM {full_name} RETAIN {retention_hours} HOURS")

    @staticmethod
    def get_delta_table(
        spark: SparkSession, catalog: str, schema: str, table: str
    ) -> DeltaTable:
        """Return a DeltaTable object for the given Unity Catalog table."""
        return DeltaTable.forName(spark, f"{catalog}.{schema}.{table}")

    # ------------------------------------------------------------------
    # DataFrame helpers
    # ------------------------------------------------------------------

    @staticmethod
    def add_audit_columns(df: DataFrame) -> DataFrame:
        """
        Append standard audit columns to any DataFrame.
        Columns added:
          _ingestion_timestamp  — current UTC timestamp
          _batch_id             — monotonically increasing batch identifier
          _source_file          — input_file_name() if available, else null
        """
        return (
            df.withColumn("_ingestion_timestamp", F.current_timestamp())
              .withColumn("_batch_id", F.monotonically_increasing_id())
              .withColumn(
                  "_source_file",
                  F.coalesce(F.input_file_name(), F.lit(None).cast("string")),
              )
        )

    @staticmethod
    def enforce_schema(df: DataFrame, expected_schema: StructType) -> DataFrame:
        """
        Cast DataFrame columns to match expected_schema.
        Missing columns are added as null; extra columns are dropped.
        """
        select_exprs = []
        for field in expected_schema.fields:
            if field.name in df.columns:
                select_exprs.append(
                    F.col(field.name).cast(field.dataType).alias(field.name)
                )
            else:
                select_exprs.append(
                    F.lit(None).cast(field.dataType).alias(field.name)
                )
        return df.select(select_exprs)

    @staticmethod
    def sanitize_column_names(df: DataFrame) -> DataFrame:
        """Replace spaces and special chars in column names with underscores."""
        new_cols = {
            c: re.sub(r"[^a-zA-Z0-9_]", "_", c.strip()) for c in df.columns
        }
        for old, new in new_cols.items():
            if old != new:
                df = df.withColumnRenamed(old, new)
        return df

    @staticmethod
    def deduplicate(df: DataFrame, key_cols: List[str], order_col: str = "_ingestion_timestamp") -> DataFrame:
        """
        Deduplicate a DataFrame keeping the latest row per key.
        Useful before SCD1 merge operations.
        """
        from pyspark.sql import Window
        window = Window.partitionBy(key_cols).orderBy(F.col(order_col).desc())
        return (
            df.withColumn("_row_num", F.row_number().over(window))
              .filter(F.col("_row_num") == 1)
              .drop("_row_num")
        )

    # ------------------------------------------------------------------
    # Merge (SCD Type 1)
    # ------------------------------------------------------------------

    @staticmethod
    def merge_scd1(
        spark: SparkSession,
        source_df: DataFrame,
        catalog: str,
        schema: str,
        table: str,
        key_cols: List[str],
        update_cols: Optional[List[str]] = None,
    ) -> None:
        """
        Perform a SCD Type 1 (overwrite) merge into a Delta table.

        Args:
            spark        : active SparkSession
            source_df    : incoming DataFrame (already deduplicated)
            catalog      : Unity Catalog name
            schema       : schema/database name
            table        : table name
            key_cols     : list of primary key column names
            update_cols  : columns to update on match (None = all non-key cols)
        """
        target = SparkUtils.get_delta_table(spark, catalog, schema, table)

        join_cond = " AND ".join(
            [f"target.{k} = source.{k}" for k in key_cols]
        )

        if update_cols:
            update_map = {c: F.col(f"source.{c}") for c in update_cols}
        else:
            update_map = {
                c: F.col(f"source.{c}")
                for c in source_df.columns
                if c not in key_cols
            }

        (
            target.alias("target")
            .merge(source_df.alias("source"), join_cond)
            .whenMatchedUpdate(set=update_map)
            .whenNotMatchedInsertAll()
            .execute()
        )
