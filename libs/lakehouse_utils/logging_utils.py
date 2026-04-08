"""
logging_utils.py
----------------
Structured JSON logging for the lakehouse framework.
Writes logs to both stdout (visible in Databricks job runs) and to the
pipeline_audit Delta table for queryable history via Azure Monitor.

Usage:
    from lakehouse_utils import PipelineLogger
    logger = PipelineLogger(
        pipeline_name="silver_orders",
        env="dev",
        catalog="lakehouse_dev",
        spark=spark,
    )
    logger.info("Starting silver transform", table="orders", records_in=50000)
    logger.log_run_summary(status="SUCCESS", records_in=50000, records_out=49950)
"""

from __future__ import annotations

import json
import uuid
import logging
from datetime import datetime, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, TimestampType, MapType,
)


# ------------------------------------------------------------------
# Audit table schema (written to Delta once per pipeline run)
# ------------------------------------------------------------------
AUDIT_SCHEMA = StructType([
    StructField("run_id",         StringType(),    nullable=False),
    StructField("pipeline_name",  StringType(),    nullable=False),
    StructField("env",            StringType(),    nullable=False),
    StructField("layer",          StringType(),    nullable=True),
    StructField("table_name",     StringType(),    nullable=True),
    StructField("status",         StringType(),    nullable=False),  # SUCCESS | FAILED | RUNNING
    StructField("records_in",     LongType(),      nullable=True),
    StructField("records_out",    LongType(),      nullable=True),
    StructField("error_message",  StringType(),    nullable=True),
    StructField("started_at",     TimestampType(), nullable=True),
    StructField("ended_at",       TimestampType(), nullable=True),
    StructField("duration_secs",  LongType(),      nullable=True),
    StructField("extra",          MapType(StringType(), StringType()), nullable=True),
])

AUDIT_TABLE = "pipeline_audit"
AUDIT_SCHEMA_NAME = "observability"


class PipelineLogger:
    """
    Structured logger that writes JSON to stdout and audit rows to Delta.
    Each instantiation represents one pipeline run (unique run_id).
    """

    def __init__(
        self,
        pipeline_name: str,
        env: str,
        catalog: str,
        spark: Optional[SparkSession] = None,
        layer: Optional[str] = None,
        table_name: Optional[str] = None,
    ):
        self.pipeline_name = pipeline_name
        self.env = env
        self.catalog = catalog
        self.layer = layer
        self.table_name = table_name
        self.spark = spark
        self.run_id = str(uuid.uuid4())
        self.started_at = datetime.now(timezone.utc)

        # Standard Python logger (writes to stdout → Databricks log stream)
        self._log = logging.getLogger(pipeline_name)
        if not self._log.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(message)s"))
            self._log.addHandler(handler)
        self._log.setLevel(logging.INFO)

        self._emit("INFO", "Pipeline run initialised")

    # ------------------------------------------------------------------
    # Public logging methods
    # ------------------------------------------------------------------

    def info(self, message: str, **kwargs: Any) -> None:
        self._emit("INFO", message, **kwargs)

    def warning(self, message: str, **kwargs: Any) -> None:
        self._emit("WARNING", message, **kwargs)

    def error(self, message: str, **kwargs: Any) -> None:
        self._emit("ERROR", message, **kwargs)

    def log_run_summary(
        self,
        status: str,
        records_in: Optional[int] = None,
        records_out: Optional[int] = None,
        error_message: Optional[str] = None,
        **extra: Any,
    ) -> None:
        """
        Write a final run summary row to the pipeline_audit Delta table.
        Call this at the end of every pipeline run (success or failure).
        """
        ended_at = datetime.now(timezone.utc)
        duration = int((ended_at - self.started_at).total_seconds())

        self._emit(
            status,
            "Pipeline run completed",
            records_in=records_in,
            records_out=records_out,
            duration_secs=duration,
            error=error_message,
        )

        if self.spark is None:
            self._emit("WARNING", "No SparkSession — audit table write skipped")
            return

        self._ensure_audit_table()

        row = {
            "run_id":        self.run_id,
            "pipeline_name": self.pipeline_name,
            "env":           self.env,
            "layer":         self.layer,
            "table_name":    self.table_name,
            "status":        status,
            "records_in":    records_in,
            "records_out":   records_out,
            "error_message": error_message,
            "started_at":    self.started_at,
            "ended_at":      ended_at,
            "duration_secs": duration,
            "extra":         {str(k): str(v) for k, v in extra.items()} or None,
        }

        audit_df = self.spark.createDataFrame([row], schema=AUDIT_SCHEMA)
        (
            audit_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(f"{self.catalog}.{AUDIT_SCHEMA_NAME}.{AUDIT_TABLE}")
        )

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _emit(self, level: str, message: str, **kwargs: Any) -> None:
        """Emit a structured JSON log line to stdout."""
        payload = {
            "timestamp":     datetime.now(timezone.utc).isoformat(),
            "level":         level,
            "run_id":        self.run_id,
            "pipeline":      self.pipeline_name,
            "env":           self.env,
            "layer":         self.layer,
            "table":         self.table_name,
            "message":       message,
            **{k: str(v) for k, v in kwargs.items() if v is not None},
        }
        self._log.info(json.dumps(payload))

    def _ensure_audit_table(self) -> None:
        """Create the observability schema and audit table if they don't exist."""
        self.spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{AUDIT_SCHEMA_NAME}"
        )
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS
                {self.catalog}.{AUDIT_SCHEMA_NAME}.{AUDIT_TABLE}
            (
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
            """
        )
