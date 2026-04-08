"""
schema_utils.py
---------------
YAML-driven schema management for the lakehouse framework.
Loads table definitions from YAML config files and converts them into
PySpark StructTypes, Unity Catalog DDL, and dbt source definitions.

Usage:
    from lakehouse_utils import SchemaUtils
    schema = SchemaUtils.load_table_config("pipelines/silver/sources/orders.yml")
    spark_schema = SchemaUtils.to_spark_schema(schema)
"""

from __future__ import annotations

import yaml
from pathlib import Path
from typing import Any

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, DoubleType, FloatType,
    BooleanType, TimestampType, DateType, DecimalType, BinaryType,
)


# Mapping from YAML type strings → PySpark DataTypes
_TYPE_MAP = {
    "string":    StringType(),
    "integer":   IntegerType(),
    "int":       IntegerType(),
    "long":      LongType(),
    "bigint":    LongType(),
    "double":    DoubleType(),
    "float":     FloatType(),
    "boolean":   BooleanType(),
    "bool":      BooleanType(),
    "timestamp": TimestampType(),
    "date":      DateType(),
    "binary":    BinaryType(),
}


class SchemaUtils:
    """YAML schema config loader and converter."""

    # ------------------------------------------------------------------
    # Config loading
    # ------------------------------------------------------------------

    @staticmethod
    def load_table_config(config_path: str | Path) -> dict[str, Any]:
        """
        Load a table YAML config file and return as a dictionary.

        Expected YAML structure:
            table_name: orders
            primary_keys: [order_id]
            partition_by: [order_date]
            columns:
              - name: order_id
                type: string
                nullable: false
                description: "Unique order identifier"
              - name: amount
                type: double
                nullable: true
        """
        path = Path(config_path)
        if not path.exists():
            raise FileNotFoundError(f"Table config not found: {path}")
        with open(path, "r") as f:
            config = yaml.safe_load(f)
        SchemaUtils._validate_config(config)
        return config

    @staticmethod
    def load_all_configs(config_dir: str | Path) -> list[dict[str, Any]]:
        """Load all YAML table configs from a directory."""
        config_dir = Path(config_dir)
        return [
            SchemaUtils.load_table_config(p)
            for p in sorted(config_dir.glob("*.yml"))
        ]

    # ------------------------------------------------------------------
    # Converters
    # ------------------------------------------------------------------

    @staticmethod
    def to_spark_schema(config: dict[str, Any]) -> StructType:
        """Convert a table config dict into a PySpark StructType."""
        fields = []
        for col in config.get("columns", []):
            dtype_str = col.get("type", "string").lower()

            # Handle decimal(p,s) syntax
            if dtype_str.startswith("decimal"):
                import re
                match = re.match(r"decimal\((\d+),\s*(\d+)\)", dtype_str)
                if match:
                    dtype = DecimalType(int(match.group(1)), int(match.group(2)))
                else:
                    dtype = DecimalType(18, 2)
            else:
                dtype = _TYPE_MAP.get(dtype_str, StringType())

            fields.append(
                StructField(
                    name=col["name"],
                    dataType=dtype,
                    nullable=col.get("nullable", True),
                    metadata={"comment": col.get("description", "")},
                )
            )
        return StructType(fields)

    @staticmethod
    def to_create_table_ddl(
        config: dict[str, Any],
        catalog: str,
        schema: str,
        location_base: str,
    ) -> str:
        """
        Generate a Unity Catalog CREATE TABLE DDL statement from config.

        Args:
            config        : loaded table config dict
            catalog       : Unity Catalog name
            schema        : schema/database name
            location_base : ADLS base path (e.g. abfss://lakehouse@account.dfs.core.windows.net)
        """
        table_name = config["table_name"]
        full_name = f"{catalog}.{schema}.{table_name}"
        location = f"{location_base}/{schema}/{table_name}"

        col_defs = []
        for col in config.get("columns", []):
            nullable = "" if col.get("nullable", True) else " NOT NULL"
            comment = f" COMMENT '{col.get('description', '')}'" if col.get("description") else ""
            col_defs.append(f"  {col['name']} {col['type'].upper()}{nullable}{comment}")

        cols_sql = ",\n".join(col_defs)

        partition_clause = ""
        if config.get("partition_by"):
            cols = ", ".join(config["partition_by"])
            partition_clause = f"\nPARTITIONED BY ({cols})"

        tblproperties = (
            "\nTBLPROPERTIES (\n"
            "  'delta.autoOptimize.optimizeWrite' = 'true',\n"
            "  'delta.autoOptimize.autoCompact' = 'true'\n"
            ")"
        )

        return (
            f"CREATE TABLE IF NOT EXISTS {full_name} (\n{cols_sql}\n)"
            f"\nUSING DELTA"
            f"\nLOCATION '{location}'"
            f"{partition_clause}"
            f"{tblproperties}"
        )

    @staticmethod
    def to_dbt_source_yaml(
        configs: list[dict[str, Any]],
        source_name: str,
        schema: str,
    ) -> str:
        """
        Generate a dbt sources.yml block from a list of table configs.
        Output can be written directly into dbt/models/sources.yml.
        """
        tables = []
        for config in configs:
            columns = [
                {
                    "name": col["name"],
                    "description": col.get("description", ""),
                }
                for col in config.get("columns", [])
            ]
            tables.append({
                "name": config["table_name"],
                "description": config.get("description", ""),
                "columns": columns,
            })

        source_block = {
            "version": 2,
            "sources": [
                {
                    "name": source_name,
                    "schema": schema,
                    "tables": tables,
                }
            ],
        }
        return yaml.dump(source_block, default_flow_style=False, sort_keys=False)

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_config(config: dict[str, Any]) -> None:
        required = ["table_name", "columns", "primary_keys"]
        for field in required:
            if field not in config:
                raise ValueError(
                    f"Table config missing required field: '{field}'. "
                    f"Found keys: {list(config.keys())}"
                )
        if not config["columns"]:
            raise ValueError(f"Table '{config['table_name']}' has no columns defined.")
